//! Generic preset-driven OAuth public (`anyone_with_link`) static-snapshot
//! artifact sharing provider (`[publicShares]` in preset TOML). Zero vendor
//! names or URLs are hard-coded here; every endpoint and pinned origin comes
//! from preset data.
//!
//! Server deployments gate activation behind `capabilitiesUrl` (`enabled = false`
//! by default) and keep `public_artifact_sharing.enabled = false` until two
//! consecutive public releases support SQLite store version 13 (`#38670`), while
//! `share_providers` additionally requires explicit client `publicSnapshots: true`
//! opt-in so older desktop windows never see an unsupported public provider.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{
    Method, StatusCode, Url,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use river_pilot_harness::{SessionAuth, SessionCredentials, tools::BoxFuture};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::warn;
use uuid::Uuid;

use crate::{
    app::Core,
    artifact_shares::{
        DynamicPublishPolicy, MAX_SHARE_BYTES, PUBLIC_LINK_BAD_TYPE, PUBLIC_LINK_EXISTS,
        PUBLIC_LINK_FIXED, PUBLIC_LINKS_OFF, PreUploadError, PublicShareQuotas, REVIEW_AGAIN,
        ShareAudienceKind, ShareCapabilities, ShareError, ShareModerationState, ShareProvider,
        ShareProviderStatus, SharePublishOutcome, ShareRemoteResult, ShareRemoteStatus,
        ShareRevoke, ShareTargetKind, ShareUpload, Shares, Stalled, mutate_provider_state,
        normalize_base_mime, too_large_to_share,
    },
    oauth::Session,
    provider::{Preset, valid_http_origin},
    providers::Account,
    share_byo::{read_response_body, scrub_reqwest, validate_url},
};

const PRODUCER: &str = "river_pilot";
const PUBLIC_LABEL: &str = "Anyone with the link";
const UNCERTAIN_STATUS: &str = "Couldn’t check this link. It may be live.";
const UNREACHABLE: &str =
    "Couldn’t reach the sharing service. Check your connection and try again.";
/// The core revokes whatever an upload may have left (see [`PreUploadError`]).
const UNCERTAIN_UPLOAD: &str =
    "Couldn’t confirm that the link was created. You can try again once it’s revoked.";
const SIGN_IN: Stalled = Stalled("Sign in to create or manage public links.");
const ACCOUNT_CHANGED: &str = "Your account changed. Try again.";
const OTHER_ACCOUNT: Stalled = Stalled("Sign in with the account that created this link.");
const REVOKED_EARLY: &str = "This link was revoked before the upload finished.";
const MISSING_LEDGER: Stalled = Stalled(
    "This computer has no record of who created this link, so it can’t check or revoke it.",
);
const NOT_FOR_ACCOUNT: Stalled = Stalled("Public links aren’t available for your account.");
const UNREADABLE_LEDGER: Stalled = Stalled(
    "This computer can’t read its record of public links, so it can’t create, check or revoke one.",
);

/// Generic configuration describing one preset's public artifact sharing service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicShareConfig {
    pub provider_id: String,
    pub label: String,
    pub account: String,
    pub account_label: String,
    pub capabilities_url: String,
    pub base_url: String,
    pub public_view_origin: String,
}

impl PublicShareConfig {
    pub fn from_preset(preset: &Preset) -> Option<Self> {
        let p = preset.public_shares.as_ref()?;
        Some(Self {
            provider_id: preset.public_share_provider_id()?,
            label: format!("{} \u{00b7} Public link", preset.name),
            account: preset.sign_in.clone(),
            account_label: preset.name.clone(),
            capabilities_url: p.capabilities_url.clone(),
            base_url: p.base_url.trim_end_matches('/').to_owned(),
            public_view_origin: p.public_view_origin.trim_end_matches('/').to_owned(),
        })
    }
}

pub(crate) fn preset_providers() -> Vec<Arc<dyn ShareProvider>> {
    crate::provider::presets()
        .iter()
        .filter_map(PublicShareConfig::from_preset)
        .filter_map(|c| PublicShareProvider::new(c).ok())
        .map(|p| Arc::new(p) as Arc<dyn ShareProvider>)
        .collect()
}

/// Generic OAuth public (`anyone_with_link`) static-snapshot [`ShareProvider`].
#[derive(Clone, Debug)]
pub struct PublicShareProvider {
    config: PublicShareConfig,
    api_base: Url,
    capabilities_url: Url,
    public_view_origin: Url,
    loopback: bool,
}

impl PublicShareProvider {
    pub fn new(mut cfg: PublicShareConfig) -> Result<Self> {
        cfg.base_url = cfg.base_url.trim().trim_end_matches('/').to_owned();
        cfg.capabilities_url = cfg.capabilities_url.trim().to_owned();
        cfg.public_view_origin = cfg
            .public_view_origin
            .trim()
            .trim_end_matches('/')
            .to_owned();
        let api_base = pinned_url(&cfg.base_url, true)?;
        let loopback = api_base.scheme() == "http";
        let capabilities_url = pinned_url(&cfg.capabilities_url, loopback)?;
        let public_view_origin = pinned_url(&cfg.public_view_origin, loopback)?;
        ensure!(
            capabilities_url.origin() == api_base.origin()
                && valid_http_origin(&cfg.public_view_origin)
                && public_view_origin.origin() != api_base.origin(),
            "Invalid public share preset origins"
        );
        Ok(Self {
            config: cfg,
            api_base,
            capabilities_url,
            public_view_origin,
            loopback,
        })
    }

    fn validate_upload_url(&self, raw: &str) -> Result<Url> {
        let url = pinned_url(raw, self.loopback)?;
        let pfx = format!("{}/upload/", self.api_base.path().trim_end_matches('/'));
        let tok = url
            .path()
            .strip_prefix(&pfx)
            .context("uploadUrl outside pinned path")?;
        ensure!(
            url.origin() == self.api_base.origin() && valid_hex64(tok),
            "invalid uploadUrl"
        );
        Ok(url)
    }

    fn validate_public_url(&self, raw: &str, share_id: &str) -> Result<String> {
        let url = pinned_url(raw, self.loopback)?;
        ensure!(
            url.origin() == self.public_view_origin.origin()
                && url.path() == format!("/s/{share_id}"),
            "share URL outside pinned view origin or share ID"
        );
        Ok(url.to_string())
    }

    fn mutate_ledger<T>(
        &self,
        core: &Core,
        f: impl FnOnce(&mut Ledger) -> Result<(bool, T)>,
    ) -> Result<T> {
        mutate_provider_state(core, &self.config.provider_id, |slot| {
            let mut l = match slot.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(b) => serde_json::from_str::<Ledger>(b).context("Corrupted public ledger")?,
                None => Ledger {
                    version: 1,
                    ..Default::default()
                },
            };
            ensure!(l.version == 1, "Unsupported public share ledger version");
            let (dirty, out) = f(&mut l)?;
            if dirty {
                *slot = Some(serde_json::to_string(&l)?);
            }
            Ok(out)
        })
        .map_err(|error| in_words(error, UNREADABLE_LEDGER))
    }
}

impl ShareProvider for PublicShareProvider {
    fn id(&self) -> &str {
        &self.config.provider_id
    }
    fn label(&self) -> &str {
        &self.config.label
    }
    fn default_audience_kind(&self) -> ShareAudienceKind {
        ShareAudienceKind::AnyoneWithLink
    }
    fn supports_audience(&self, kind: ShareAudienceKind) -> bool {
        kind == ShareAudienceKind::AnyoneWithLink
    }
    fn audience_label(&self, kind: ShareAudienceKind, _: &[String]) -> String {
        if kind == ShareAudienceKind::AnyoneWithLink {
            PUBLIC_LABEL
        } else {
            "Unsupported"
        }
        .to_owned()
    }
    fn capabilities(&self) -> ShareCapabilities {
        ShareCapabilities {
            browser_url: true,
            auth_gated: false,
            live_updates: false,
            offline_durable: true,
            supports_email_acl: false,
        }
    }
    fn revoke_note(&self) -> Option<&str> {
        // The same words as before there is a link (`PublicLinkFacts` in the desktop app).
        Some(
            "Revoking turns the link off. The hosted copy is deleted too, unless it must be kept for \
             safety or legal reasons. Copies people saved aren’t affected.",
        )
    }
    fn status<'a>(&'a self, core: &'a Core) -> BoxFuture<'a, ShareProviderStatus> {
        Box::pin(async move {
            match core.state.sign_ins.get(&self.config.account) {
                Ok(s) if Account::ready(&s) => ShareProviderStatus::Ready,
                _ => ShareProviderStatus::SignInRequired {
                    account: self.config.account.clone(),
                    label: self.config.account_label.clone(),
                },
            }
        })
    }
    fn is_public_snapshot_provider(&self) -> bool {
        true
    }
    fn dynamic_publish_policy<'a>(
        &'a self,
        core: &'a Core,
    ) -> BoxFuture<'a, Option<Result<DynamicPublishPolicy>>> {
        Box::pin(async move {
            let policy = match bind_client(self, core, None).await {
                Ok(mut c) => fetch_policy_with(&mut c).await,
                Err(_) => DynamicPublishPolicy::disabled(),
            };
            Some(Ok(policy))
        })
    }
    fn confirmation_account_binding(&self, core: &Core) -> Option<String> {
        let s = core.state.sign_ins.get(&self.config.account).ok()?;
        Account::ready(&s).then(|| format!("{}:{}", self.config.account, s.epoch()))
    }
    fn publish<'a>(
        &'a self,
        core: &'a Core,
        req: ShareUpload,
    ) -> BoxFuture<'a, Result<ShareRemoteResult>> {
        Box::pin(async move {
            match publish_flow(self, core, req).await? {
                SharePublishOutcome::Published { result, .. } => Ok(result),
                SharePublishOutcome::PendingModeration { .. } => {
                    bail!("This link is still being checked.")
                }
            }
        })
    }
    fn publish_checked<'a>(
        &'a self,
        core: &'a Core,
        req: ShareUpload,
    ) -> BoxFuture<'a, Result<SharePublishOutcome>> {
        Box::pin(publish_flow(self, core, req))
    }
    fn update<'a>(
        &'a self,
        _: &'a Core,
        _: ShareUpload,
    ) -> BoxFuture<'a, Result<ShareRemoteResult>> {
        Box::pin(async { pre_upload(PUBLIC_LINK_FIXED) })
    }
    fn refresh_status<'a>(
        &'a self,
        core: &'a Core,
        sid: &'a str,
        rid: &'a str,
    ) -> BoxFuture<'a, Option<Result<ShareRemoteStatus>>> {
        Box::pin(async move { Some(refresh_flow(self, core, sid, rid).await) })
    }
    fn revoke<'a>(&'a self, core: &'a Core, req: ShareRevoke) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { revoke_flow(self, core, req).await.map_err(name_creator) })
    }
}

async fn bind_client<'a>(
    p: &'a PublicShareProvider,
    core: &Core,
    expected: Option<&str>,
) -> Result<AuthedClient<'a>> {
    let session = core
        .state
        .sign_ins
        .get(&p.config.account)
        .map_err(|error| in_words(error, SIGN_IN))?;
    ensure!(Account::ready(&session), SIGN_IN);
    let epoch = session.epoch();
    if let Some(exp) = expected {
        ensure!(format!("{}:{epoch}", p.config.account) == exp, REVIEW_AGAIN);
    }
    let creds = credentials(&session, None).await?;
    ensure!(
        session.epoch() == epoch && !creds.access_token.is_empty(),
        ACCOUNT_CHANGED
    );
    let owner = extract_jwt_owner(&creds.access_token).map_err(|error| in_words(error, SIGN_IN))?;
    Ok(AuthedClient {
        provider: p,
        session,
        epoch,
        creds,
        owner,
    })
}

/// For a link that exists, not any sign-in will do: only that of the account that created it.
fn name_creator(error: anyhow::Error) -> anyhow::Error {
    if error.downcast_ref() == Some(&SIGN_IN) {
        anyhow!(OTHER_ACCOUNT)
    } else {
        error
    }
}

async fn credentials(session: &Session, rejected: Option<&str>) -> Result<SessionCredentials> {
    let answer = SessionAuth::credentials(session, rejected).await;
    answer.map_err(|error| {
        if Account::ready(session) {
            in_words(error, UNREACHABLE)
        } else {
            in_words(error, SIGN_IN)
        }
    })
}

async fn fetch_policy_with(c: &mut AuthedClient<'_>) -> DynamicPublishPolicy {
    let Ok((StatusCode::OK, v)) = c
        .send_json(
            Method::GET,
            c.provider.capabilities_url.as_str(),
            None,
            5,
            true,
        )
        .await
    else {
        return DynamicPublishPolicy::disabled();
    };
    let ps = &v["publicSharing"];
    let has_aud = v["audiences"]
        .as_array()
        .is_some_and(|a| a.iter().any(|x| x == "anyone_with_link"));
    let mimes: Vec<String> = ps["allowedMimeTypes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| {
            m.as_str()
                .and_then(normalize_base_mime)
                .map(str::to_ascii_lowercase)
        })
        .collect();
    let max = ps["maxBytes"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(0)
        .min(MAX_SHARE_BYTES);
    if !has_aud
        || ps["enabled"] != true
        || ps["usRegionEligible"] != true
        || ps["accountEligible"] != true
        || max == 0
        || mimes.is_empty()
    {
        return DynamicPublishPolicy::disabled();
    }
    DynamicPublishPolicy {
        publish_enabled: true,
        max_bytes: max,
        sync_max_bytes: ps["syncMaxBytes"].as_u64().unwrap_or(0),
        allowed_mime_types: mimes,
        quotas: serde_json::from_value::<PublicShareQuotas>(ps["quotas"].clone()).ok(),
        public_view_origin: Some(c.provider.config.public_view_origin.clone()),
    }
}

async fn publish_flow(
    p: &PublicShareProvider,
    core: &Core,
    req: ShareUpload,
) -> Result<SharePublishOutcome> {
    if req.upload_started_at_ms <= 0
        || req.audience_kind != ShareAudienceKind::AnyoneWithLink
        || req.live_sync
        || req.remote_id.is_some()
    {
        return pre_upload(PUBLIC_LINK_FIXED);
    }
    p.mutate_ledger(core, |l| {
        l.pre_auth(&req.share_id, req.upload_started_at_ms)
    })
    .map_err(PreUploadError)??;
    let mut c = bind_client(p, core, req.expected_account_binding.as_deref())
        .await
        .map_err(PreUploadError)?;
    let policy = fetch_policy_with(&mut c).await;
    if !policy.publish_enabled {
        return pre_upload(PUBLIC_LINKS_OFF);
    }
    if req.bytes.is_empty() || req.bytes.len() > policy.max_bytes {
        return pre_upload(&too_large_to_share(policy.max_bytes));
    }
    let Some(mime) = normalize_base_mime(&req.content_type)
        .filter(|m| policy.allows_mime(m))
        .map(str::to_ascii_lowercase)
    else {
        return pre_upload(PUBLIC_LINK_BAD_TYPE);
    };
    let leaf = Path::new(&req.filename)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    let title = sanitize_utf8_bytes(&req.title, 500, false, "Shared artifact");
    let filename = sanitize_utf8_bytes(leaf, 255, true, "artifact");
    let size = req.bytes.len() as u64;

    // Request and strictly validate upload grant BEFORE binding owner or starting PUT:
    // any pre-PUT failure returns `PreUploadError` so zero spurious remote revokes run.
    let grant_req = json!({
        "producer": PRODUCER, "sourceKey": req.source_key, "sizeBytes": size,
        "contentType": mime, "startedAtMs": req.upload_started_at_ms,
    });
    let (_, gv) = c
        .send_json(
            Method::POST,
            &format!("{}/upload-grant", p.config.base_url),
            Some(&grant_req),
            30,
            true,
        )
        .await
        .map_err(PreUploadError)?;
    let (gid, sid, upload_url, headers) = parse_upload_grant(p, &gv, &mime, size)
        .map_err(|error| PreUploadError(in_words(error, PUBLIC_LINKS_OFF)))?;
    c.check_epoch().map_err(PreUploadError)?;

    // Atomically bind `(owner, shareId, grantId)` right before recording remote_id and PUT.
    p.mutate_ledger(core, |l| {
        l.update(&req.share_id, &c.owner, Some(&sid), Some(&gid), false)
    })??;
    if !Shares::record_pending_remote_id(core, &req.share_id, &sid)? {
        return pre_upload(REVOKED_EARLY);
    }

    let commit_req = json!({
        "grantId": gid, "producer": PRODUCER, "sourceKey": req.source_key,
        "title": title, "filename": filename,
        "artifactKind": artifact_kind_for(req.target_kind, &mime),
        "sha256": req.sha256, "startedAtMs": req.upload_started_at_ms,
    });
    upload_flow(core, &mut c, req, &commit_req, &sid, upload_url, headers)
        .await
        .map_err(|error| in_words(error, UNCERTAIN_UPLOAD))
}

/// Sends the bytes and commits them. Once this starts, no failure but a refusal can say
/// that there is no link.
async fn upload_flow(
    core: &Core,
    c: &mut AuthedClient<'_>,
    req: ShareUpload,
    commit_req: &Value,
    sid: &str,
    upload_url: Url,
    headers: HeaderMap,
) -> Result<SharePublishOutcome> {
    let p = c.provider;
    let size = req.bytes.len() as u64;
    // PUT raw bytes to pinned `uploadUrl`: NO Bearer token, NO redirects.
    let put_resp = http_client()?
        .put(upload_url)
        .timeout(Duration::from_secs(130))
        .headers(headers)
        .body(req.bytes)
        .send()
        .await
        .map_err(|e| anyhow!("Artifact upload failed: {}", scrub_reqwest(e)))?;
    let (put_st, put_text) = read_status_text(put_resp).await?;
    let (_, uv) = parse_json_status(put_st, &put_text, false)?;
    ensure!(
        uv["grantId"] == commit_req["grantId"]
            && uv["sha256"]
                .as_str()
                .is_some_and(|h| h.eq_ignore_ascii_case(&req.sha256))
            && uv["sizeBytes"].as_u64() == Some(size),
        "Uploaded artifact verification failed"
    );

    // Server sync moderation (30s) + R2 promotion (60s) is leased for 120s (`SYNC_MODERATION_LEASE_MS`).
    let (st, cv) = c
        .send_json(
            Method::POST,
            &format!("{}/commit", p.config.base_url),
            Some(commit_req),
            130,
            false,
        )
        .await?;
    let cid = cv["id"].as_str().context("Missing share id")?;
    ensure!(
        valid_hex64(cid)
            && cid == sid
            && cv["revisionId"]
                .as_str()
                .is_some_and(|r| Uuid::parse_str(r).is_ok()),
        "Unexpected committed share response"
    );
    p.mutate_ledger(core, |l| {
        l.update(&req.share_id, &c.owner, Some(cid), None, true)
    })??;

    let (rev, label) = (Some(1), Some(PUBLIC_LABEL.to_owned()));
    if st == StatusCode::OK && cv["status"].as_str() == Some("published") {
        let url = p.validate_public_url(cv["url"].as_str().context("Missing URL")?, cid)?;
        return Ok(SharePublishOutcome::Published {
            result: ShareRemoteResult {
                remote_id: cid.to_owned(),
                url,
                revision: rev,
                audience_label: label,
            },
            moderation_state: Some(ShareModerationState::Published),
        });
    }
    let ms = match (
        cv["status"].as_str().unwrap_or(""),
        cv["moderationState"].as_str(),
    ) {
        ("paused_under_review", _) | (_, Some("under_review")) => ShareModerationState::UnderReview,
        ("pending_initial" | "scanning", _) | (_, Some("quarantined_async")) => {
            ShareModerationState::Scanning
        }
        _ => bail!("Unknown state of the committed share"),
    };
    Ok(SharePublishOutcome::PendingModeration {
        remote_id: cid.to_owned(),
        revision: rev,
        audience_label: label,
        moderation_state: ms,
    })
}

fn parse_upload_grant(
    p: &PublicShareProvider,
    gv: &Value,
    mime: &str,
    size: u64,
) -> Result<(String, String, Url, HeaderMap)> {
    let gid = gv["grantId"].as_str().context("Missing grantId")?;
    let sid = gv["shareId"].as_str().context("Missing shareId")?;
    let raw_up = gv["uploadUrl"].as_str().context("Missing uploadUrl")?;
    ensure!(
        gv["method"]
            .as_str()
            .is_some_and(|m| m.eq_ignore_ascii_case("PUT"))
            && valid_hex64(sid)
            && Uuid::parse_str(gid).is_ok()
            && gv["expiresAtMs"].as_i64().is_some_and(|t| t > 0),
        "Malformed upload grant"
    );
    Ok((
        gid.to_owned(),
        sid.to_owned(),
        p.validate_upload_url(raw_up)?,
        build_upload_headers(&gv["headers"], mime, size)?,
    ))
}

async fn refresh_flow(
    p: &PublicShareProvider,
    core: &Core,
    sid: &str,
    rid: &str,
) -> Result<ShareRemoteStatus> {
    let rec = p.mutate_ledger(core, |l| {
        Ok((
            false,
            l.shares
                .get(sid)
                .and_then(|e| e.owner.clone())
                .ok_or_else(|| anyhow!(MISSING_LEDGER)),
        ))
    })??;
    let mut c = bind_client(p, core, None).await.map_err(name_creator)?;
    ensure!(c.owner == rec, OTHER_ACCOUNT);
    read_status(&mut c, rid)
        .await
        .map_err(|error| in_words(error, UNCERTAIN_STATUS))
}

/// Fails closed on a generic 404 (e.g. kill-switch middleware) and 5xx so live revocation
/// tracking is never dropped; only an explicit `share_not_found` 404 or authoritative 200
/// JSON states are terminal.
async fn read_status(c: &mut AuthedClient<'_>, rid: &str) -> Result<ShareRemoteStatus> {
    ensure!(valid_hex64(rid), "Invalid public share remote ID");
    let p = c.provider;
    let url = format!("{}/{rid}", p.config.base_url);
    let (st, body) = c.send_raw(Method::GET, &url, None, 30).await?;
    if st == StatusCode::NOT_FOUND && error_code(&body) == "share_not_found" {
        return Ok(ShareRemoteStatus::Unavailable);
    }
    let (st, sv) = parse_json_status(st, &body, false)?;
    ensure!(
        st == StatusCode::OK && sv["id"].as_str() == Some(rid),
        "Status share ID mismatch"
    );
    match sv["status"].as_str().unwrap_or("") {
        "pending_initial" | "scanning" => Ok(ShareRemoteStatus::Scanning),
        "paused_under_review" | "under_review" => Ok(ShareRemoteStatus::UnderReview),
        "published" => Ok(ShareRemoteStatus::Published {
            url: p.validate_public_url(sv["url"].as_str().context("Missing URL")?, rid)?,
        }),
        "revoked" => Ok(ShareRemoteStatus::Revoked),
        "taken_down" | "taken_down_legal" | "unavailable" | "blocked" => {
            Ok(ShareRemoteStatus::Unavailable)
        }
        _ => bail!("Unknown share status"),
    }
}

async fn revoke_flow(p: &PublicShareProvider, core: &Core, req: ShareRevoke) -> Result<()> {
    ensure!(
        req.revoked_at_ms > 0,
        "Share revocation requires a positive revoked_at_ms"
    );
    let Some((rec, ledger_rid, grant_id, committed)) = p.mutate_ledger(core, |l| {
        l.claim_revoke(&req.share_id, req.remote_id.is_some())
    })??
    else {
        return Ok(());
    };
    let mut c = bind_client(p, core, None).await?;
    ensure!(c.owner == rec, OTHER_ACCOUNT);
    let remote = req
        .remote_id
        .as_deref()
        .filter(|s| valid_hex64(s))
        .or_else(|| ledger_rid.as_deref().filter(|s| valid_hex64(s)));
    let (st, rv) = if committed && let Some(sid) = remote {
        c.send_json(
            Method::DELETE,
            &format!("{}/{sid}", p.config.base_url),
            Some(&json!({ "revokedAtMs": req.revoked_at_ms })),
            30,
            false,
        )
        .await?
    } else {
        let mut body = json!({ "producer": PRODUCER, "sourceKey": req.source_key, "revokedAtMs": req.revoked_at_ms });
        if let Some(sid) = remote {
            body["shareId"] = json!(sid);
            if let Some(gid) = grant_id.as_deref().filter(|g| Uuid::parse_str(g).is_ok()) {
                body["grantId"] = json!(gid);
            }
        }
        c.send_json(
            Method::POST,
            &format!("{}/revoke-by-source", p.config.base_url),
            Some(&body),
            30,
            false,
        )
        .await?
    };
    ensure!(
        st == StatusCode::OK && rv["revoked"].is_boolean(),
        "Malformed revocation confirmation"
    );
    Ok(())
}

struct AuthedClient<'a> {
    provider: &'a PublicShareProvider,
    session: Session,
    epoch: u64,
    creds: SessionCredentials,
    owner: String,
}

impl AuthedClient<'_> {
    fn check_epoch(&self) -> Result<()> {
        ensure!(self.session.epoch() == self.epoch, ACCOUNT_CHANGED);
        Ok(())
    }

    async fn send_raw(
        &mut self,
        m: Method,
        url: &str,
        body: Option<&Value>,
        secs: u64,
    ) -> Result<(StatusCode, String)> {
        let parsed = pinned_url(url, self.provider.loopback)?;
        ensure!(
            parsed.origin() == self.provider.api_base.origin(),
            "Non-pinned credential origin"
        );
        self.check_epoch()?;
        let (st, text) = send_once(m.clone(), parsed.clone(), &self.creds, body, secs).await?;
        if st != StatusCode::UNAUTHORIZED {
            return Ok((st, text));
        }
        let refreshed = credentials(&self.session, Some(&self.creds.access_token)).await?;
        self.check_epoch()?;
        ensure!(
            extract_jwt_owner(&refreshed.access_token).is_ok_and(|owner| owner == self.owner),
            ACCOUNT_CHANGED
        );
        self.creds = refreshed;
        send_once(m, parsed, &self.creds, body, secs).await
    }

    async fn send_json(
        &mut self,
        m: Method,
        url: &str,
        body: Option<&Value>,
        secs: u64,
        pre_upload: bool,
    ) -> Result<(StatusCode, Value)> {
        let (st, text) = self.send_raw(m, url, body, secs).await?;
        parse_json_status(st, &text, pre_upload)
    }
}

type RevokeOwned = (String, Option<String>, Option<String>, bool);

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Ledger {
    version: u32,
    shares: BTreeMap<String, Entry>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    fenced_shares: BTreeSet<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Entry {
    owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    remote_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    grant_id: Option<String>,
    committed: bool,
    revoked: bool,
    started_at_ms: i64,
}

impl Ledger {
    fn pre_auth(&mut self, sid: &str, started_at_ms: i64) -> Result<(bool, Result<()>)> {
        let fenced = self.fenced_shares.remove(sid);
        let entry = self.shares.entry(sid.to_owned()).or_insert_with(|| Entry {
            revoked: fenced,
            started_at_ms,
            ..Default::default()
        });
        entry.revoked |= fenced;
        if entry.revoked {
            return Ok((fenced, pre_upload(REVOKED_EARLY)));
        }
        Ok((true, Ok(())))
    }

    fn update(
        &mut self,
        sid: &str,
        owner: &str,
        rid: Option<&str>,
        gid: Option<&str>,
        committed: bool,
    ) -> Result<(bool, Result<()>)> {
        let Some(e) = self.shares.get_mut(sid) else {
            return Ok((false, Err(anyhow!(MISSING_LEDGER))));
        };
        if !committed && e.revoked {
            return Ok((false, pre_upload(REVOKED_EARLY)));
        }
        match e.owner.as_deref() {
            None => e.owner = Some(owner.to_owned()),
            Some(ex) if ex == owner => {}
            Some(_) => return Ok((false, Err(anyhow!(OTHER_ACCOUNT)))),
        }
        if let Some(r) = rid {
            e.remote_id = Some(r.to_owned());
        }
        if let Some(g) = gid {
            e.grant_id = Some(g.to_owned());
        }
        e.committed |= committed;
        Ok((true, Ok(())))
    }

    fn claim_revoke(
        &mut self,
        sid: &str,
        has_remote: bool,
    ) -> Result<(bool, Result<Option<RevokeOwned>>)> {
        match self.shares.get_mut(sid) {
            Some(e) => match e.owner.as_deref() {
                Some(owner) => {
                    let dirty = self.fenced_shares.remove(sid) || !e.revoked;
                    e.revoked = true;
                    Ok((
                        dirty,
                        Ok(Some((
                            owner.to_owned(),
                            e.remote_id.clone(),
                            e.grant_id.clone(),
                            e.committed,
                        ))),
                    ))
                }
                None if !has_remote => {
                    let dirty = !e.revoked | self.fenced_shares.remove(sid);
                    e.revoked = true;
                    Ok((dirty, Ok(None)))
                }
                None => Ok((false, Err(anyhow!(MISSING_LEDGER)))),
            },
            // Proven pre-upload crash before `pre_auth`: fence any late publisher and settle cleanly.
            None if !has_remote => Ok((self.fenced_shares.insert(sid.to_owned()), Ok(None))),
            None => Ok((false, Err(anyhow!(MISSING_LEDGER)))),
        }
    }
}

fn pre_upload<T>(msg: &str) -> Result<T> {
    Err(PreUploadError(anyhow!("{msg}")).into())
}

fn pinned_url(raw: &str, allow_loopback: bool) -> Result<Url> {
    let url = validate_url(raw, false)?;
    ensure!(
        url.origin().is_tuple() && (url.scheme() == "https" || allow_loopback),
        "URL must use https"
    );
    Ok(url)
}

fn http_client() -> Result<&'static reqwest::Client> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            rustls_provider::install_default();
            rustls_provider::http_client()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .connect_timeout(Duration::from_secs(15))
                .build()
                .map_err(|e| e.to_string())
        })
        .as_ref()
        .map_err(|e| anyhow!("HTTP client init failed: {e}"))
}

async fn send_once(
    m: Method,
    u: Url,
    creds: &SessionCredentials,
    body: Option<&Value>,
    secs: u64,
) -> Result<(StatusCode, String)> {
    let mut r = http_client()?
        .request(m, u)
        .timeout(Duration::from_secs(secs))
        .bearer_auth(&creds.access_token);
    if let Some(b) = body {
        r = r.json(b);
    }
    let resp = r
        .send()
        .await
        .map_err(|error| in_words(anyhow!(scrub_reqwest(error)), UNREACHABLE))?;
    read_status_text(resp).await
}

/// Tells the user `words` in place of an error about the service or its protocol, which
/// goes to the log. A refusal keeps its own.
fn in_words(
    error: anyhow::Error,
    words: impl std::fmt::Display + std::fmt::Debug + Send + Sync + 'static,
) -> anyhow::Error {
    if error.downcast_ref::<ShareError>().is_some() {
        return error;
    }
    warn!(error = %format!("{error:#}"), shown = %words, "public share service failed");
    anyhow::Error::msg(words)
}

async fn read_status_text(resp: reqwest::Response) -> Result<(StatusCode, String)> {
    let st = resp.status();
    let text = read_response_body(resp)
        .await
        .and_then(|body| String::from_utf8(body).context("Non-UTF-8 response"))
        .map_err(|error| in_words(error, UNREACHABLE))?;
    Ok((st, text))
}

fn parse_json_status(st: StatusCode, text: &str, pre_upload: bool) -> Result<(StatusCode, Value)> {
    if !st.is_success() {
        return Err(map_api_err(st, text, pre_upload));
    }
    let json =
        serde_json::from_str(text).map_err(|error| in_words(error.into(), PUBLIC_LINKS_OFF))?;
    Ok((st, json))
}

fn build_upload_headers(granted: &Value, mime: &str, size: u64) -> Result<HeaderMap> {
    let obj = granted.as_object().context("Missing upload headers")?;
    let mut out = HeaderMap::new();
    for (k, v) in obj {
        let val = v.as_str().context("Non-string upload header")?;
        match k.trim().to_ascii_lowercase().as_str() {
            "content-type" => ensure!(
                normalize_base_mime(val).is_some_and(|m| m.eq_ignore_ascii_case(mime)),
                "content-type mismatch"
            ),
            "content-length" => ensure!(
                val.trim().parse::<u64>().ok() == Some(size),
                "content-length mismatch"
            ),
            other => bail!("Unexpected upload header {other:?}"),
        }
    }
    out.insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_str(mime)?,
    );
    out.insert(
        HeaderName::from_static("content-length"),
        HeaderValue::from_str(&size.to_string())?,
    );
    Ok(out)
}

fn error_code(body: &str) -> String {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v["error"]["code"].as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// Closed-allowlist, zero-tip-off error mapper: never echoes remote error copy
/// and never claims nonpublication after an upload/commit has started.
fn map_api_err(status: StatusCode, body: &str, pre_upload: bool) -> anyhow::Error {
    let code = error_code(body);
    if status != StatusCode::UNPROCESSABLE_ENTITY {
        warn!(%status, code, "public share service refused a request");
    }
    match (status.as_u16(), code.as_str()) {
        (422, "content_blocked" | "content_rejected") => ShareError::Unavailable.into(),
        (401, _) => anyhow!(SIGN_IN),
        (403, "account_suspended" | "standing_required") => {
            anyhow!(NOT_FOR_ACCOUNT)
        }
        (451, _) => anyhow!("Public links are available only in the United States."),
        (413, _) => anyhow!("This is too large to share."),
        (400, "unsupported_media_type") => anyhow!(PUBLIC_LINK_BAD_TYPE),
        (409, "active_share_exists") => anyhow!(PUBLIC_LINK_EXISTS),
        (410, "share_revoked") => anyhow!(REVOKED_EARLY),
        (429, _) => {
            anyhow!("You’ve reached the limit for public links. Revoke one or try again later.")
        }
        (503, _) if pre_upload => {
            anyhow!("Public links aren’t available right now. Nothing was shared.")
        }
        _ => anyhow!(PUBLIC_LINKS_OFF),
    }
}

fn valid_hex64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn extract_jwt_owner(token: &str) -> Result<String> {
    let mut parts = token.split('.');
    let (h, p, s) = (
        parts.next().unwrap_or(""),
        parts.next().unwrap_or(""),
        parts.next().unwrap_or(""),
    );
    ensure!(
        !h.is_empty() && !p.is_empty() && !s.is_empty() && parts.next().is_none(),
        "Invalid JWT"
    );
    let v: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(p.trim_end_matches('='))?)?;
    let sub = v["sub"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .context("JWT missing valid `sub`")?;
    match v["iss"].as_str() {
        Some(iss) => {
            ensure!(!iss.chars().any(char::is_control), "Invalid JWT `iss`");
            let iss = iss.trim().trim_end_matches('/');
            Ok(if iss.is_empty() {
                format!("sub:{sub}")
            } else {
                format!("iss:{iss}\0sub:{sub}")
            })
        }
        None => Ok(format!("sub:{sub}")),
    }
}

fn sanitize_utf8_bytes(raw: &str, max_bytes: usize, strip_slashes: bool, fallback: &str) -> String {
    let mut out = String::new();
    for ch in raw.trim().chars() {
        if ch.is_control() || (strip_slashes && matches!(ch, '/' | '\\')) {
            continue;
        }
        if out.len() + ch.len_utf8() > max_bytes {
            break;
        }
        out.push(ch);
    }
    let trimmed = out.trim();
    if matches!(trimmed, "" | "." | "..") {
        fallback.to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn artifact_kind_for(kind: ShareTargetKind, mime: &str) -> &'static str {
    match kind {
        ShareTargetKind::Brief => "brief",
        ShareTargetKind::Plan => "plan",
        ShareTargetKind::File => match mime {
            "text/markdown" => "markdown",
            "text/html" => "html",
            "application/json" => "json",
            "application/pdf" => "pdf",
            m if m.starts_with("image/") => "image",
            m if m.starts_with("video/") => "video",
            m if m.starts_with("audio/") => "audio",
            _ => "text",
        },
    }
}
