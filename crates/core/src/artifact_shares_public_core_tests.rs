use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use anyhow::{Result, bail};
use parking_lot::Mutex;
use river_pilot_harness::tools::BoxFuture;
use serde_json::{Value, json};

use crate::{
    action::{Action, Actor, dispatch},
    app::{Core, Events, Install, NoopPlatform, State as AppState},
    artifact_shares::{
        DynamicPublishPolicy, PublicShareQuotas, ShareAudienceKind, ShareCapabilities, ShareError,
        ShareModerationState, ShareProvider, ShareProviderStatus, SharePublishOutcome,
        ShareRemoteResult, ShareRemoteStatus, ShareRevoke, ShareState, ShareUpload, Shares,
        agent_share_refusal, enrich_approval_arguments, execute_workflow, get_share,
        recover_pending_revokes, refresh_share_status_once, revoke_all_shares,
    },
    config::Config,
    delegation::Authority,
    model::{ApprovalRule, Workspace},
    provider::{self, Preset},
    session::{Request, handle},
    store::Store,
};

const ALL_PUBLIC_MIMES: &[&str] = &[
    "text/plain",
    "text/markdown",
    "text/html",
    "application/json",
    "image/png",
    "image/jpeg",
    "image/webp",
    "image/gif",
    "image/svg+xml",
    "video/mp4",
    "audio/mpeg",
    "audio/ogg",
    "application/pdf",
];

struct Silent;
impl Events for Silent {
    fn emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
enum MockPublishMode {
    Published,
    Pending(ShareModerationState),
    RejectUnavailable,
}

struct MockPublicProvider {
    id: String,
    policy: Mutex<DynamicPublishPolicy>,
    account_binding: Mutex<Option<String>>,
    switch_account_on_status: Mutex<Option<String>>,
    /// A thread to make private once this step is reached.
    make_private: Mutex<Option<(&'static str, String)>>,
    publish_mode: Mutex<MockPublishMode>,
    statuses: Mutex<BTreeMap<String, ShareRemoteStatus>>,
    publish_hits: AtomicUsize,
    revoke_hits: AtomicUsize,
    record_remote_before_publish: Mutex<bool>,
}

impl MockPublicProvider {
    fn new(id: &str) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_owned(),
            policy: Mutex::new(DynamicPublishPolicy {
                publish_enabled: true,
                max_bytes: 50_000_000,
                sync_max_bytes: 262_144,
                allowed_mime_types: ALL_PUBLIC_MIMES.iter().map(|s| (*s).to_owned()).collect(),
                quotas: Some(PublicShareQuotas {
                    max_active_shares: 50,
                    max_publishes_per_day: 20,
                }),
                public_view_origin: Some("https://view.acmeusercontent.example".to_owned()),
            }),
            account_binding: Mutex::new(Some("acme:1".to_owned())),
            switch_account_on_status: Mutex::new(None),
            make_private: Mutex::new(None),
            publish_mode: Mutex::new(MockPublishMode::Published),
            statuses: Mutex::new(BTreeMap::new()),
            publish_hits: AtomicUsize::new(0),
            revoke_hits: AtomicUsize::new(0),
            record_remote_before_publish: Mutex::new(true),
        })
    }

    fn reach(&self, core: &Core, step: &str) {
        if let Some((_, thread)) = self.make_private.lock().take_if(|(at, _)| *at == step) {
            let mut store = core.state.store.lock();
            store.set_flag(&thread, "private", true).unwrap();
        }
    }
}

impl ShareProvider for MockPublicProvider {
    fn id(&self) -> &str {
        &self.id
    }
    fn label(&self) -> &str {
        "Acme · Public link"
    }
    fn default_audience_kind(&self) -> ShareAudienceKind {
        ShareAudienceKind::AnyoneWithLink
    }
    fn supports_audience(&self, kind: ShareAudienceKind) -> bool {
        kind == ShareAudienceKind::AnyoneWithLink
    }
    fn audience_label(&self, _: ShareAudienceKind, _: &[String]) -> String {
        "Anyone with the link".into()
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
    fn status<'a>(&'a self, core: &'a Core) -> BoxFuture<'a, ShareProviderStatus> {
        if let Some(next) = self.switch_account_on_status.lock().take() {
            *self.account_binding.lock() = Some(next);
        }
        self.reach(core, "status");
        Box::pin(async { ShareProviderStatus::Ready })
    }
    fn is_public_snapshot_provider(&self) -> bool {
        true
    }
    fn dynamic_publish_policy<'a>(
        &'a self,
        _: &'a Core,
    ) -> BoxFuture<'a, Option<Result<DynamicPublishPolicy>>> {
        let p = self.policy.lock().clone();
        Box::pin(async move { Some(Ok(p)) })
    }
    fn confirmation_account_binding(&self, _: &Core) -> Option<String> {
        self.account_binding.lock().clone()
    }
    fn publish<'a>(
        &'a self,
        core: &'a Core,
        req: ShareUpload,
    ) -> BoxFuture<'a, Result<ShareRemoteResult>> {
        Box::pin(async move {
            match self.publish_checked(core, req).await? {
                SharePublishOutcome::Published { result, .. } => Ok(result),
                SharePublishOutcome::PendingModeration { .. } => bail!("pending moderation"),
            }
        })
    }
    fn publish_checked<'a>(
        &'a self,
        core: &'a Core,
        req: ShareUpload,
    ) -> BoxFuture<'a, Result<SharePublishOutcome>> {
        Box::pin(async move {
            let n = self.publish_hits.fetch_add(1, Ordering::SeqCst) + 1;
            anyhow::ensure!(
                req.expected_account_binding == self.account_binding.lock().clone(),
                "expected_account_binding mismatch"
            );
            let remote_id = format!("{n:064x}");
            if *self.record_remote_before_publish.lock() {
                anyhow::ensure!(
                    Shares::record_pending_remote_id(core, &req.share_id, &remote_id)?,
                    "revoked before upload"
                );
            }
            self.reach(core, "publish");
            match self.publish_mode.lock().clone() {
                MockPublishMode::Published => {
                    let url = format!("https://view.acme.example/s/{remote_id}");
                    self.statuses.lock().insert(
                        remote_id.clone(),
                        ShareRemoteStatus::Published { url: url.clone() },
                    );
                    Ok(SharePublishOutcome::Published {
                        result: ShareRemoteResult {
                            remote_id,
                            url,
                            revision: Some(1),
                            audience_label: Some("Anyone with the link".into()),
                        },
                        moderation_state: Some(ShareModerationState::Published),
                    })
                }
                MockPublishMode::Pending(state) => {
                    let rs = match state {
                        ShareModerationState::UnderReview => ShareRemoteStatus::UnderReview,
                        _ => ShareRemoteStatus::Scanning,
                    };
                    self.statuses.lock().insert(remote_id.clone(), rs);
                    Ok(SharePublishOutcome::PendingModeration {
                        remote_id,
                        revision: Some(1),
                        audience_label: Some("Anyone with the link".into()),
                        moderation_state: state,
                    })
                }
                MockPublishMode::RejectUnavailable => Err(ShareError::Unavailable.into()),
            }
        })
    }
    fn update<'a>(
        &'a self,
        _: &'a Core,
        _: ShareUpload,
    ) -> BoxFuture<'a, Result<ShareRemoteResult>> {
        Box::pin(async { bail!("static snapshots cannot be updated") })
    }
    fn refresh_status<'a>(
        &'a self,
        _: &'a Core,
        _: &'a str,
        remote_id: &'a str,
    ) -> BoxFuture<'a, Option<Result<ShareRemoteStatus>>> {
        let res = self
            .statuses
            .lock()
            .get(remote_id)
            .cloned()
            .unwrap_or(ShareRemoteStatus::Unavailable);
        Box::pin(async move { Some(Ok(res)) })
    }
    fn revoke<'a>(&'a self, _: &'a Core, req: ShareRevoke) -> BoxFuture<'a, Result<()>> {
        self.revoke_hits.fetch_add(1, Ordering::SeqCst);
        if let Some(rid) = req.remote_id {
            self.statuses.lock().insert(rid, ShareRemoteStatus::Revoked);
        }
        Box::pin(async { Ok(()) })
    }
}

struct MockPrivateTextProvider;
impl ShareProvider for MockPrivateTextProvider {
    fn id(&self) -> &str {
        "private-text"
    }
    fn label(&self) -> &str {
        "Private Text"
    }
    fn default_audience_kind(&self) -> ShareAudienceKind {
        ShareAudienceKind::Org
    }
    fn supports_audience(&self, kind: ShareAudienceKind) -> bool {
        kind == ShareAudienceKind::Org
    }
    fn audience_label(&self, _: ShareAudienceKind, _: &[String]) -> String {
        "Team".into()
    }
    fn capabilities(&self) -> ShareCapabilities {
        ShareCapabilities {
            browser_url: true,
            auth_gated: true,
            live_updates: true,
            offline_durable: true,
            supports_email_acl: false,
        }
    }
    fn status<'a>(&'a self, _: &'a Core) -> BoxFuture<'a, ShareProviderStatus> {
        Box::pin(async { ShareProviderStatus::Ready })
    }
    fn publish<'a>(
        &'a self,
        _: &'a Core,
        _: ShareUpload,
    ) -> BoxFuture<'a, Result<ShareRemoteResult>> {
        Box::pin(async {
            Ok(ShareRemoteResult {
                remote_id: "r1".into(),
                url: "https://private.example/s/r1".into(),
                revision: Some(1),
                audience_label: Some("Team".into()),
            })
        })
    }
    fn update<'a>(
        &'a self,
        _: &'a Core,
        _: ShareUpload,
    ) -> BoxFuture<'a, Result<ShareRemoteResult>> {
        Box::pin(async { bail!("unused") })
    }
    fn revoke<'a>(&'a self, _: &'a Core, _: ShareRevoke) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

fn make_core(root: &Path, providers: Vec<Arc<dyn ShareProvider>>) -> Result<Core> {
    let install = Install {
        root: root.to_path_buf(),
        resource_dir: root.to_path_buf(),
        system_config_dir: root.to_path_buf(),
        version: "test".into(),
    };
    let state = Arc::new(AppState::new(
        install,
        Store::open(root)?,
        Config::default(),
        None,
    )?);
    let core = Core::new(state, Arc::new(Silent), Arc::new(NoopPlatform));
    core.state.shares.set_test_providers(providers);
    Ok(core)
}

fn create_thread(core: &Core, title: &str, ws: &Path) -> Result<String> {
    let id = uuid::Uuid::new_v4().to_string();
    core.state.store.lock().create(
        &id,
        title,
        Workspace {
            cwd: ws.to_string_lossy().into_owned(),
            repository: None,
            branch: None,
            head: None,
            dirty: false,
            observed_at: crate::store::utc_now(),
            remote: None,
        },
    )?;
    Ok(id)
}

async fn wf(core: &Core, tid: &str, op: &str, input: Value) -> Result<Value> {
    handle(
        core,
        Actor::User,
        Request::Workflow {
            thread_id: tid.to_owned(),
            operation: op.to_owned(),
            input: Some(input),
        },
    )
    .await
}

fn user_version(core: &Core) -> Result<i64> {
    Ok(core
        .state
        .store
        .lock()
        .conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))?)
}

fn minimal_1x1_png() -> Vec<u8> {
    let img = image::RgbaImage::from_pixel(1, 1, image::Rgba([10, 20, 30, 255]));
    let mut out = std::io::Cursor::new(Vec::new());
    image::DynamicImage::ImageRgba8(img)
        .write_to(&mut out, image::ImageFormat::Png)
        .unwrap();
    out.into_inner()
}

#[tokio::test(flavor = "multi_thread")]
async fn user_version_13_is_strictly_lazy_and_rollback_safe() -> Result<()> {
    // 1. Opening and reopening a clean store with zero public shares leaves `user_version == 2`!
    let root = tempfile::tempdir()?;
    {
        let store = Store::open(root.path())?;
        let ver: i64 = store
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert_eq!(ver, 2, "fresh store must stay at user_version=2");
    }
    {
        let store = Store::open(root.path())?;
        let ver: i64 = store
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert_eq!(
            ver, 2,
            "reopening store with zero public shares must stay at user_version=2"
        );
        // Verify future version 14 is rejected fail-closed while 13 is accepted.
        store.conn.execute_batch("PRAGMA user_version = 14;")?;
    }
    assert!(
        Store::open(root.path()).is_err(),
        "user_version=14 must be rejected"
    );
    {
        let conn = rusqlite::Connection::open(root.path().join("threads.sqlite"))?;
        conn.execute_batch("PRAGMA user_version = 2;")?;
    }

    // 2. Async pending moderation raises `user_version` lazily to `13` and preserves across restart.
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("photo.png"), minimal_1x1_png())?;
    let prov = MockPublicProvider::new("acme-public");
    *prov.publish_mode.lock() = MockPublishMode::Pending(ShareModerationState::Scanning);
    let core = make_core(root.path(), vec![prov.clone()])?;
    let tid = create_thread(&core, "Lazy Fence", ws.path())?;
    assert_eq!(user_version(&core)?, 2);

    let preview = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "photo.png" }),
    )
    .await?;
    let created = wf(
        &core,
        &tid,
        "share_create",
        json!({
            "provider": "acme-public", "targetKind": "file", "targetRef": "photo.png",
            "confirmationDigest": preview["confirmationDigest"],
        }),
    )
    .await?;
    let share_id = created["share"]["id"].as_str().unwrap().to_owned();
    assert_eq!(created["share"]["state"], "submitted_pending");
    assert_eq!(created["share"]["moderationState"], "scanning");
    assert_eq!(created["share"]["url"], "");
    assert_eq!(
        user_version(&core)?,
        13,
        "submitted_pending must fence user_version=13"
    );

    let remote_id = get_share(&core.state.store.lock(), &share_id)?
        .unwrap()
        .remote_id
        .unwrap();
    core.state.agent.shutdown();

    // Restart preserves `submitted_pending` (does not misclassify as crashed `pending_publish`).
    let core2 = make_core(root.path(), vec![prov.clone()])?;
    recover_pending_revokes(&core2).await?;
    let row = get_share(&core2.state.store.lock(), &share_id)?.unwrap();
    assert_eq!(row.state, ShareState::SubmittedPending);
    assert_eq!(row.moderation_state, Some(ShareModerationState::Scanning));
    assert_eq!(user_version(&core2)?, 13);

    // Refresh: scanning -> under_review (still 13, no URL).
    prov.statuses
        .lock()
        .insert(remote_id.clone(), ShareRemoteStatus::UnderReview);
    let r1 = wf(&core2, &tid, "share_refresh", json!({ "id": share_id })).await?;
    assert_eq!(r1["share"]["state"], "submitted_pending");
    assert_eq!(r1["share"]["moderationState"], "under_review");
    assert_eq!(r1["share"]["url"], "");
    assert_eq!(user_version(&core2)?, 13);

    // Refresh: under_review -> published (Active, URL set, user_version drops to 5!).
    let live_url = format!("https://view.acme.example/s/{remote_id}");
    prov.statuses.lock().insert(
        remote_id.clone(),
        ShareRemoteStatus::Published {
            url: live_url.clone(),
        },
    );
    let r2 = wf(&core2, &tid, "share_refresh", json!({ "id": share_id })).await?;
    assert_eq!(r2["share"]["state"], "active");
    assert_eq!(r2["share"]["moderationState"], "published");
    assert_eq!(r2["share"]["url"], live_url);
    assert_eq!(user_version(&core2)?, 5);

    // Refresh: published -> unavailable (Revoked, neutral zero-tip-off message, drops back to 2!).
    prov.statuses
        .lock()
        .insert(remote_id, ShareRemoteStatus::Unavailable);
    let r3 = wf(&core2, &tid, "share_refresh", json!({ "id": share_id })).await?;
    assert_eq!(r3["share"]["state"], "revoked");
    assert_eq!(r3["share"]["moderationState"], "unavailable");
    assert_eq!(r3["share"]["url"], "");
    assert_eq!(r3["share"]["statusMessage"], "This link is unavailable.");
    assert_eq!(
        user_version(&core2)?,
        2,
        "settled share must drop user_version back to 2"
    );

    // Synchronous ShareError::Unavailable rejection records unavailable cleanly at user_version=2.
    std::fs::write(ws.path().join("blocked.md"), "test")?;
    *prov.publish_mode.lock() = MockPublishMode::RejectUnavailable;
    let p_blk = wf(
        &core2,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "blocked.md" }),
    )
    .await?;
    let err = wf(
        &core2,
        &tid,
        "share_create",
        json!({
            "provider": "acme-public", "targetKind": "file", "targetRef": "blocked.md",
            "confirmationDigest": p_blk["confirmationDigest"],
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.to_string(), "This link is unavailable.");
    assert_eq!(user_version(&core2)?, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn submitted_pending_wired_into_all_auto_revoke_hooks_and_midflight_refresh_privacy()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(
        ws.path().join("clip.mp4"),
        b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00",
    )?;
    let prov = MockPublicProvider::new("acme-public");
    *prov.publish_mode.lock() = MockPublishMode::Pending(ShareModerationState::Scanning);
    let core = make_core(root.path(), vec![prov.clone()])?;

    // Helper to create a `submitted_pending` share on `tid`.
    let make_pending = |tid: String| {
        let core = core.clone();
        async move {
            let p = wf(
                &core,
                &tid,
                "share_preview",
                json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "clip.mp4" }),
            )
            .await?;
            let c = wf(
                &core,
                &tid,
                "share_create",
                json!({
                    "provider": "acme-public", "targetKind": "file", "targetRef": "clip.mp4",
                    "confirmationDigest": p["confirmationDigest"],
                }),
            )
            .await?;
            Ok::<String, anyhow::Error>(c["share"]["id"].as_str().unwrap().to_owned())
        }
    };

    // 1. Flagging thread `private` auto-revokes `submitted_pending` and drops user_version to 2.
    let tid1 = create_thread(&core, "Private Flag Hook", ws.path())?;
    let sid1 = make_pending(tid1.clone()).await?;
    assert_eq!(user_version(&core)?, 13);
    core.state.store.lock().set_flag(&tid1, "private", true)?;
    for _ in 0..50 {
        if get_share(&core.state.store.lock(), &sid1)?
            .is_some_and(|r| r.state == ShareState::Revoked)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        get_share(&core.state.store.lock(), &sid1)?.unwrap().state,
        ShareState::Revoked
    );
    // Share fence (13) dropped; only the `"private"` thread flag fence (3) remains!
    assert_eq!(user_version(&core)?, 3);
    core.state.store.lock().set_flag(&tid1, "private", false)?;
    assert_eq!(user_version(&core)?, 2);

    // 2. Trashing a plan via `trash_plan` auto-revokes its `submitted_pending` share.
    let tid2 = create_thread(&core, "Trash Plan Hook", ws.path())?;
    let plan = core.state.store.lock().create_plan(
        &tid2,
        json!({ "name": "Public Plan", "overview": "Summary", "plan": "Hello plan" }),
    )?;
    let plan_id = plan["id"].as_str().unwrap().to_owned();
    let pb = wf(
        &core,
        &tid2,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "plan", "targetRef": plan_id }),
    )
    .await?;
    let cb = wf(
        &core,
        &tid2,
        "share_create",
        json!({
            "provider": "acme-public", "targetKind": "plan", "targetRef": plan_id,
            "confirmationDigest": pb["confirmationDigest"],
        }),
    )
    .await?;
    let sid_b = cb["share"]["id"].as_str().unwrap().to_owned();
    assert_eq!(cb["share"]["state"], "submitted_pending");
    wf(
        &core,
        &tid2,
        "trash_plan",
        json!({ "id": plan_id, "revision": 1 }),
    )
    .await?;
    for _ in 0..50 {
        if get_share(&core.state.store.lock(), &sid_b)?
            .is_some_and(|r| r.state == ShareState::Revoked)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        get_share(&core.state.store.lock(), &sid_b)?.unwrap().state,
        ShareState::Revoked
    );

    // 3. Deleting a thread auto-revokes `submitted_pending`.
    let tid3 = create_thread(&core, "Delete Thread Hook", ws.path())?;
    let sid3 = make_pending(tid3.clone()).await?;
    core.state.store.lock().delete_thread(&tid3)?;
    assert_eq!(
        get_share(&core.state.store.lock(), &sid3)?.unwrap().state,
        ShareState::PendingRevoke
    );
    revoke_all_shares(&core).await?;
    assert_eq!(
        get_share(&core.state.store.lock(), &sid3)?.unwrap().state,
        ShareState::Revoked
    );
    assert_eq!(user_version(&core)?, 2);

    // 4. `Shares::record_pending_remote_id` returns `false` once row left `pending_publish`.
    assert!(!Shares::record_pending_remote_id(
        &core,
        &sid3,
        &"a".repeat(64)
    )?);

    // 5. Refresh sees `Published` AFTER thread became deleted -> forces `pending_revoke` instead of `active`!
    let tid4 = create_thread(&core, "Refresh Privacy Race", ws.path())?;
    let sid4 = make_pending(tid4.clone()).await?;
    let rid4 = get_share(&core.state.store.lock(), &sid4)?
        .unwrap()
        .remote_id
        .unwrap();
    prov.statuses.lock().insert(
        rid4.clone(),
        ShareRemoteStatus::Published {
            url: format!("https://view.acme.example/s/{rid4}"),
        },
    );
    // Simulate a deleted thread whose share row was still `submitted_pending` before refresh.
    {
        let store = core.state.store.lock();
        let mut t = store.thread(&tid4)?;
        t.deleted = true;
        store.conn.execute(
            "UPDATE threads SET body = ?2 WHERE id = ?1",
            rusqlite::params![tid4, serde_json::to_string(&t)?],
        )?;
    }
    assert!(refresh_share_status_once(&core, &sid4).await?);
    for _ in 0..50 {
        if get_share(&core.state.store.lock(), &sid4)?
            .is_some_and(|r| r.state == ShareState::Revoked)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let after = get_share(&core.state.store.lock(), &sid4)?.unwrap();
    assert_eq!(after.state, ShareState::Revoked);
    assert_eq!(after.url, "");
    assert!(prov.revoke_hits.load(Ordering::SeqCst) >= 4);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn dynamic_policy_gate_day1_media_preflight_and_30936_binary_withheld_scan() -> Result<()> {
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    let prov = MockPublicProvider::new("acme-public");
    let priv_prov: Arc<dyn ShareProvider> = Arc::new(MockPrivateTextProvider);
    let core = make_core(root.path(), vec![prov.clone(), priv_prov])?;
    let tid = create_thread(&core, "Media Policy", ws.path())?;
    let priv_tid = create_thread(&core, "SecretProjectAlpha", ws.path())?;
    core.state
        .store
        .lock()
        .set_flag(&priv_tid, "private", true)?;

    // Disabled policy hides public provider from `share_providers` and refuses fail-closed!
    prov.policy.lock().publish_enabled = false;
    let listed = wf(&core, "", "share_providers", json!({})).await?;
    let ids: Vec<&str> = listed["providers"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["private-text"]);
    std::fs::write(ws.path().join("ok.md"), "# Hello\n")?;
    assert!(
        wf(
            &core,
            &tid,
            "share_preview",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "ok.md" }),
        )
        .await
        .is_err()
    );
    assert!(
        agent_share_refusal(
            &core,
            &tid,
            &json!({ "op": "publish", "provider": "acme-public", "target_kind": "file", "target_ref": "ok.md" })
        )
        .await
        .is_some()
    );

    // Enable policy -> older windows omitting `publicSnapshots: true` still hide it;
    // clients declaring `publicSnapshots: true` receive `publicPolicy`.
    prov.policy.lock().publish_enabled = true;
    let legacy = wf(&core, "", "share_providers", json!({})).await?;
    assert!(
        !legacy["providers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["id"] == "acme-public")
    );
    let listed = wf(
        &core,
        "",
        "share_providers",
        json!({ "publicSnapshots": true }),
    )
    .await?;
    let pub_item = listed["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "acme-public")
        .unwrap();
    assert_eq!(pub_item["publicPolicy"]["maxBytes"], 50_000_000);
    assert_eq!(pub_item["capabilities"]["liveUpdates"], false);

    std::fs::write(ws.path().join("ok.png"), minimal_1x1_png())?;
    std::fs::write(
        ws.path().join("ok.pdf"),
        b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n",
    )?;
    std::fs::write(
        ws.path().join("ok.mp4"),
        b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00",
    )?;
    std::fs::write(
        ws.path().join("ok.ogg"),
        b"OggS\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00",
    )?;
    std::fs::write(ws.path().join("ok.mp3"), b"ID3\x03\x00\x00\x00\x00\x00\x00")?;
    // Printable UTF-8 starting with "MZ", "ID3", or "OggS" MUST stay allowed on BOTH private and public providers!
    std::fs::write(ws.path().join("mz_env.txt"), "MZ_HOST=localhost\n")?;
    std::fs::write(ws.path().join("id3_doc.md"), "ID3 tags documentation\n")?;
    std::fs::write(ws.path().join("ogg_doc.txt"), "OggS container notes\n")?;
    for txt in ["mz_env.txt", "id3_doc.md", "ogg_doc.txt"] {
        assert!(
            wf(
                &core,
                &tid,
                "share_preview",
                json!({ "provider": "private-text", "targetKind": "file", "targetRef": txt }),
            )
            .await
            .is_ok(),
            "private-text must not false-positive on {txt}"
        );
        assert!(
            wf(
                &core,
                &tid,
                "share_preview",
                json!({ "provider": "acme-public", "targetKind": "file", "targetRef": txt }),
            )
            .await
            .is_ok(),
            "public provider must allow printable text {txt}"
        );
    }
    std::fs::write(
        ws.path().join("ok.svg"),
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="1" height="1"></svg>"#,
    )?;
    for f in [
        "ok.md", "ok.png", "ok.pdf", "ok.mp4", "ok.ogg", "ok.mp3", "ok.svg",
    ] {
        let p = wf(
            &core,
            &tid,
            "share_preview",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": f }),
        )
        .await?;
        assert_eq!(p["confirmationDigest"].as_str().unwrap().len(), 64, "{f}");
    }

    // Private v1 text-only provider STILL refuses PNG/PDF/MP4 unchanged!
    for bin in ["ok.png", "ok.pdf", "ok.mp4"] {
        assert!(
            wf(
                &core,
                &tid,
                "share_preview",
                json!({ "provider": "private-text", "targetKind": "file", "targetRef": bin }),
            )
            .await
            .is_err(),
            "private-text must keep rejecting {bin}"
        );
    }

    // Public provider refuses archives, executables, spoofed `.png`, `#30936` binary withheld thread ref,
    // and MIME removed from `allowedMimeTypes` — all BEFORE upload!
    std::fs::write(ws.path().join("bad.zip"), b"PK\x03\x04\x14\x00\x00\x00")?;
    std::fs::write(ws.path().join("bad.bin"), b"\x7fELF\x02\x01\x01\x00")?;
    std::fs::write(ws.path().join("spoof.png"), b"PK\x03\x04fake")?;
    std::fs::write(ws.path().join("spoof.bmp"), minimal_1x1_png())?;
    std::fs::write(ws.path().join("spoof.xml"), b"%PDF-1.4\n%%EOF\n")?;
    std::fs::write(
        ws.path().join("evil.mp3"),
        b"ID3<html><script>alert(1)</script>",
    )?;
    std::fs::write(
        ws.path().join("leaks.pdf"),
        format!("%PDF-1.4\n({priv_tid})\n%%EOF\n"),
    )?;
    // Boundary-spanning HTML comment (> 128 KiB + 8 KiB comment) splitting withheld title MUST still be caught!
    std::fs::write(
        ws.path().join("split_comment.html"),
        format!(
            "<html><body>{} SecretProject<!-- {} -->Alpha</body></html>",
            "x".repeat(130_000),
            "c".repeat(8_192),
        ),
    )?;
    for bad in [
        "bad.zip",
        "bad.bin",
        "spoof.png",
        "spoof.bmp",
        "spoof.xml",
        "evil.mp3",
        "leaks.pdf",
        "split_comment.html",
    ] {
        assert!(
            wf(
                &core,
                &tid,
                "share_preview",
                json!({ "provider": "acme-public", "targetKind": "file", "targetRef": bad }),
            )
            .await
            .is_err(),
            "{bad} must be refused fail-closed"
        );
    }
    prov.policy
        .lock()
        .allowed_mime_types
        .retain(|m| m != "application/pdf");
    assert!(
        wf(
            &core,
            &tid,
            "share_preview",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "ok.pdf" }),
        )
        .await
        .is_err()
    );
    assert_eq!(prov.publish_hits.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn byte_bound_digest_static_snapshots_and_human_only_non_default_agent_approval() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    let doc = ws.path().join("report.md");
    std::fs::write(&doc, "# Initial Report\n")?;
    let prov = MockPublicProvider::new("acme-public");
    let core = make_core(root.path(), vec![prov.clone()])?;
    let tid = create_thread(&core, "Digest & Approval", ws.path())?;

    let preview = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "report.md" }),
    )
    .await?;
    let digest = preview["confirmationDigest"].as_str().unwrap().to_owned();
    assert_eq!(preview["filename"], "report.md");

    // Missing digest refused.
    assert!(
        wf(
            &core,
            &tid,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "report.md" }),
        )
        .await
        .is_err()
    );
    // Live sync refused.
    assert!(
        wf(
            &core,
            &tid,
            "share_create",
            json!({
                "provider": "acme-public", "targetKind": "file", "targetRef": "report.md",
                "liveSync": true, "confirmationDigest": digest,
            }),
        )
        .await
        .is_err()
    );
    // Account binding change invalidates digest!
    *prov.account_binding.lock() = Some("acme:2".to_owned());
    let err = wf(
        &core,
        &tid,
        "share_create",
        json!({
            "provider": "acme-public", "targetKind": "file", "targetRef": "report.md",
            "confirmationDigest": digest,
        }),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("Check it again before creating the link.")
    );

    // File edit invalidates digest!
    let preview2 = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "report.md" }),
    )
    .await?;
    std::fs::write(&doc, "# Edited Report\n")?;
    let err2 = wf(
        &core,
        &tid,
        "share_create",
        json!({
            "provider": "acme-public", "targetKind": "file", "targetRef": "report.md",
            "confirmationDigest": preview2["confirmationDigest"],
        }),
    )
    .await
    .unwrap_err();
    assert!(
        err2.to_string()
            .contains("Check it again before creating the link.")
    );
    assert_eq!(prov.publish_hits.load(Ordering::SeqCst), 0);

    // Account switch occurring DURING `provider.status()` (after digest check, before upload)
    // MUST abort pre-upload with zero publish hits and clean rollback (`user_version == 2`)!
    let preview_mid = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "report.md" }),
    )
    .await?;
    *prov.switch_account_on_status.lock() = Some("acme:3".to_owned());
    let mid_err = wf(
        &core,
        &tid,
        "share_create",
        json!({
            "provider": "acme-public", "targetKind": "file", "targetRef": "report.md",
            "confirmationDigest": preview_mid["confirmationDigest"],
        }),
    )
    .await
    .unwrap_err();
    assert!(
        mid_err
            .to_string()
            .contains("Check it again before creating the link.")
    );
    assert_eq!(prov.publish_hits.load(Ordering::SeqCst), 0);
    assert_eq!(user_version(&core)?, 2);

    // A thread made private meanwhile, even another one, stops it too. Before the upload the user
    // can try again. After it, the link is taken back.
    let other = create_thread(&core, "Elsewhere", ws.path())?;
    let mut input =
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "report.md" });
    input["confirmationDigest"] =
        wf(&core, &tid, "share_preview", input.clone()).await?["confirmationDigest"].clone();
    for (step, says, uploads) in [
        (
            "status",
            "Something changed while this was being prepared. Try again.",
            0,
        ),
        (
            "publish",
            "Something changed while the link was being created, so it won’t be kept.",
            1,
        ),
    ] {
        *prov.make_private.lock() = Some((step, other.clone()));
        let error = wf(&core, &tid, "share_create", input.clone())
            .await
            .unwrap_err();
        assert_eq!(format!("{error:#}"), says);
        assert_eq!(prov.publish_hits.swap(0, Ordering::SeqCst), uploads);
        core.state.store.lock().set_flag(&other, "private", false)?;
        for _ in 0..200 {
            if user_version(&core)? == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(user_version(&core)?, 2);
    }

    // Agent `share_artifact` approval card: human-only and byte-bound!
    assert!(
        agent_share_refusal(
            &core,
            &tid,
            &json!({
                "op": "publish", "provider": "acme-public",
                "target_kind": "file", "target_ref": "report.md", "live_sync": true
            })
        )
        .await
        .is_some()
    );
    let args = json!({
        "op": "publish",
        "provider": "acme-public",
        "target_kind": "file",
        "target_ref": "report.md",
        "audience_kind": "anyone_with_link",
    });
    let enriched = enrich_approval_arguments(&core, &tid, args.clone()).await;
    assert_eq!(enriched["audienceKind"], "anyone_with_link");
    assert_eq!(enriched["confirmationDigest"].as_str().unwrap().len(), 64);
    // What the window needs to start on Decline and to say what is published, and where.
    assert_eq!(enriched["defaultDecline"], true);
    assert_eq!(enriched["confirmActionLabel"], "Create public link");
    assert_eq!(enriched["filename"], "report.md");
    assert_eq!(
        enriched["publicViewOrigin"],
        "https://view.acmeusercontent.example"
    );

    let req_id = "pub-req-1";
    let item_id = format!("{tid}:{req_id}");
    let wait = tokio::spawn({
        let core = core.clone();
        let tid = tid.clone();
        let args = args.clone();
        async move {
            core.state
                .agent
                .tool_approval(
                    &core,
                    &tid,
                    river_pilot_harness::Approval {
                        id: req_id.into(),
                        call_id: "call-1".into(),
                        tool: crate::tools::SHARE_ARTIFACT.into(),
                        arguments: args,
                        class: river_pilot_harness::Class::Share,
                    },
                )
                .await
        }
    });
    for _ in 0..100 {
        if core.state.agent.is_human_only_approval(&item_id) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(core.state.agent.is_human_only_approval(&item_id));
    assert!(!ApprovalRule::Share.grantable());

    // Delegated `ActsForUser` actor AND `shared_client == true` sessions MUST be refused!
    assert!(
        dispatch(
            &core,
            Actor::OnBehalf {
                agent: "cos-thread".into(),
                authority: Authority::ActsForUser,
            },
            Action::Approve {
                id: tid.clone(),
                request: item_id.clone(),
                allow: true,
                answers: Default::default(),
                for_thread: false,
            },
        )
        .await
        .is_err()
    );
    assert!(
        crate::session::handle_in_with_session_policy(
            &core,
            Actor::User,
            Request::Act {
                action: Action::Approve {
                    id: tid.clone(),
                    request: item_id.clone(),
                    allow: true,
                    answers: Default::default(),
                    for_thread: false,
                },
            },
            None,
            crate::session::CallPolicy::default(),
            true,
        )
        .await
        .is_err(),
        "shared_client session must not approve human-only public-link prompts"
    );

    // Needs you names the request instead of showing its arguments.
    let needs = core.state.store.lock().needs_human(None)?;
    let row = needs
        .iter()
        .find(|need| need.item_id.as_deref() == Some(item_id.as_str()))
        .unwrap();
    assert_eq!(
        row.title,
        format!(
            "Create a public link: {}",
            enriched["title"].as_str().unwrap()
        )
    );

    // Older desktop window (empty `answers`, no `confirmationDigest`) MUST be refused!
    assert!(
        dispatch(
            &core,
            Actor::User,
            Action::Approve {
                id: tid.clone(),
                request: item_id.clone(),
                allow: true,
                answers: Default::default(),
                for_thread: false,
            },
        )
        .await
        .is_err(),
        "older client omitting confirmationDigest must not approve public snapshots"
    );
    // Human `Actor::User` approves with matching `confirmationDigest` -> tamper before execute fails closed!
    let req_digest = core
        .state
        .agent
        .required_share_digest(&item_id)
        .expect("public share approval requires confirmationDigest");
    dispatch(
        &core,
        Actor::User,
        Action::Approve {
            id: tid.clone(),
            request: item_id,
            allow: true,
            answers: std::collections::HashMap::from([(
                "confirmationDigest".to_owned(),
                req_digest,
            )]),
            for_thread: false,
        },
    )
    .await?;
    assert!(wait.await?);
    std::fs::write(&doc, "# Tampered After Human Approval\n")?;
    let err = execute_workflow(
        &core,
        &tid,
        crate::tools::SHARE_ARTIFACT,
        args.clone(),
        true,
        false,
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("Check it again before creating the link.")
    );
    assert_eq!(prov.publish_hits.load(Ordering::SeqCst), 0);

    // Fresh approval with untouched file publishes cleanly, and second publish/update is refused!
    let req_id2 = "pub-req-2";
    let item_id2 = format!("{tid}:{req_id2}");
    let wait2 = tokio::spawn({
        let core = core.clone();
        let tid = tid.clone();
        let args = args.clone();
        async move {
            core.state
                .agent
                .tool_approval(
                    &core,
                    &tid,
                    river_pilot_harness::Approval {
                        id: req_id2.into(),
                        call_id: "call-2".into(),
                        tool: crate::tools::SHARE_ARTIFACT.into(),
                        arguments: args,
                        class: river_pilot_harness::Class::Share,
                    },
                )
                .await
        }
    });
    for _ in 0..100 {
        if core.state.agent.is_human_only_approval(&item_id2) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let req_digest2 = core
        .state
        .agent
        .required_share_digest(&item_id2)
        .expect("public share approval requires confirmationDigest");
    dispatch(
        &core,
        Actor::User,
        Action::Approve {
            id: tid.clone(),
            request: item_id2,
            allow: true,
            answers: std::collections::HashMap::from([(
                "confirmationDigest".to_owned(),
                req_digest2,
            )]),
            for_thread: false,
        },
    )
    .await?;
    assert!(wait2.await?);
    let published = execute_workflow(
        &core,
        &tid,
        crate::tools::SHARE_ARTIFACT,
        args,
        true,
        false,
        None,
        None,
    )
    .await?;
    assert_eq!(published["share"]["state"], "active");
    assert_eq!(prov.publish_hits.load(Ordering::SeqCst), 1);

    // In-place update refused on static snapshot!
    assert!(
        wf(
            &core,
            &tid,
            "share_update",
            json!({ "id": published["share"]["id"] }),
        )
        .await
        .is_err()
    );
    Ok(())
}

#[test]
fn preset_public_shares_toml_schema_validation() {
    let make = |public_block: &str| {
        format!(
            r#"
id = "acme"
name = "Acme"
description = "Acme hosted models."
connect = "sign-in"
signIn = "acme"
[oauth]
name = "Acme"
issuer = "https://api.acme.example/oauth"
clientId = "acme-app"
{public_block}
[[providers]]
id = "acme"
api = "responses"
baseUrl = "https://api.acme.example/v1"
credential = "session:acme"
"#
        )
    };
    let ok: Preset = provider::parse(
        "acme",
        &make(
            r#"
[publicShares]
capabilitiesUrl = "https://api.acme.example/v1/shares/capabilities"
baseUrl = "https://api.acme.example/v1/public-shares"
publicViewOrigin = "https://view.acmeusercontent.example"
"#,
        ),
    )
    .unwrap();
    assert_eq!(
        ok.public_share_provider_id().as_deref(),
        Some("acme-public")
    );
    assert_eq!(
        ok.public_shares.as_ref().unwrap().public_view_origin,
        "https://view.acmeusercontent.example"
    );

    // Mismatched origins rejected.
    assert!(
        provider::parse(
            "acme",
            &make(
                r#"
[publicShares]
capabilitiesUrl = "https://other.acme.example/v1/shares/capabilities"
baseUrl = "https://api.acme.example/v1/public-shares"
publicViewOrigin = "https://view.acmeusercontent.example"
"#,
            ),
        )
        .is_err()
    );
    // Path in publicViewOrigin rejected.
    assert!(
        provider::parse(
            "acme",
            &make(
                r#"
[publicShares]
capabilitiesUrl = "https://api.acme.example/v1/shares/capabilities"
baseUrl = "https://api.acme.example/v1/public-shares"
publicViewOrigin = "https://view.acmeusercontent.example/sub"
"#,
            ),
        )
        .is_err()
    );
    // Query or credentials rejected.
    assert!(
        provider::parse(
            "acme",
            &make(
                r#"
[publicShares]
capabilitiesUrl = "https://api.acme.example/v1/shares/capabilities?x=1"
baseUrl = "https://api.acme.example/v1/public-shares"
publicViewOrigin = "https://view.acmeusercontent.example"
"#,
            ),
        )
        .is_err()
    );
    // Viewer origin matching API base origin rejected.
    assert!(
        provider::parse(
            "acme",
            &make(
                r#"
[publicShares]
capabilitiesUrl = "https://api.acme.example/v1/shares/capabilities"
baseUrl = "https://api.acme.example/v1/public-shares"
publicViewOrigin = "https://api.acme.example"
"#,
            ),
        )
        .is_err()
    );
    // Non-OAuth preset with `[publicShares]` rejected.
    assert!(
        provider::parse(
            "key-only",
            r#"
id = "key-only"
name = "KeyOnly"
description = "API key only."
connect = "api-key"
[publicShares]
capabilitiesUrl = "https://api.acme.example/v1/shares/capabilities"
baseUrl = "https://api.acme.example/v1/public-shares"
publicViewOrigin = "https://view.acmeusercontent.example"
[[providers]]
id = "key-only"
api = "responses"
baseUrl = "https://api.acme.example/v1"
credential = "api-key:key-only"
"#,
        )
        .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn refresh_rejects_out_of_order_regressions_empty_url_and_clears_stale_moderation_on_revoke()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("doc.md"), "# Doc\n")?;
    let prov = MockPublicProvider::new("acme-public");
    *prov.publish_mode.lock() = MockPublishMode::Pending(ShareModerationState::Scanning);
    let core = make_core(root.path(), vec![prov.clone()])?;
    let tid = create_thread(&core, "Monotonic Refresh", ws.path())?;

    let p = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "doc.md" }),
    )
    .await?;
    let created = wf(
        &core,
        &tid,
        "share_create",
        json!({
            "provider": "acme-public", "targetKind": "file", "targetRef": "doc.md",
            "confirmationDigest": p["confirmationDigest"],
        }),
    )
    .await?;
    let sid = created["share"]["id"].as_str().unwrap().to_owned();
    let rid = get_share(&core.state.store.lock(), &sid)?
        .unwrap()
        .remote_id
        .unwrap();

    // Advance Scanning -> UnderReview.
    prov.statuses
        .lock()
        .insert(rid.clone(), ShareRemoteStatus::UnderReview);
    let r = wf(&core, &tid, "share_refresh", json!({ "id": sid })).await?;
    assert_eq!(r["share"]["moderationState"], "under_review");

    // Out-of-order stale Scanning MUST NOT regress UnderReview -> Scanning.
    prov.statuses
        .lock()
        .insert(rid.clone(), ShareRemoteStatus::Scanning);
    let r_stale = wf(&core, &tid, "share_refresh", json!({ "id": sid })).await?;
    assert_eq!(r_stale["share"]["moderationState"], "under_review");

    // Published with empty URL MUST be rejected.
    prov.statuses.lock().insert(
        rid.clone(),
        ShareRemoteStatus::Published { url: "   ".into() },
    );
    assert!(
        wf(&core, &tid, "share_refresh", json!({ "id": sid }))
            .await
            .is_err()
    );

    // Valid Published transitions to Active (user_version=5).
    let live_url = format!("https://view.acme.example/s/{rid}");
    prov.statuses.lock().insert(
        rid.clone(),
        ShareRemoteStatus::Published {
            url: live_url.clone(),
        },
    );
    let r_pub = wf(&core, &tid, "share_refresh", json!({ "id": sid })).await?;
    assert_eq!(r_pub["share"]["state"], "active");
    assert_eq!(r_pub["share"]["url"], live_url);
    assert_eq!(user_version(&core)?, 5);

    // Stale `Scanning` (initial scan only) arriving after Published MUST NOT regress Active!
    prov.statuses
        .lock()
        .insert(rid.clone(), ShareRemoteStatus::Scanning);
    let r_stale_pub = wf(&core, &tid, "share_refresh", json!({ "id": sid })).await?;
    assert_eq!(r_stale_pub["share"]["state"], "active");
    assert_eq!(r_stale_pub["share"]["moderationState"], "published");
    assert_eq!(r_stale_pub["share"]["url"], live_url);
    assert_eq!(user_version(&core)?, 5);

    // Reversible moderation pause: Published -> paused_under_review clears URL, raises user_version=13,
    // and resumes polling; resuming Published restores Active, URL, and drops user_version back to 5!
    prov.statuses
        .lock()
        .insert(rid.clone(), ShareRemoteStatus::UnderReview);
    let r_paused = wf(&core, &tid, "share_refresh", json!({ "id": sid })).await?;
    assert_eq!(r_paused["share"]["state"], "submitted_pending");
    assert_eq!(r_paused["share"]["moderationState"], "under_review");
    assert_eq!(r_paused["share"]["url"], "");
    assert_eq!(user_version(&core)?, 13);

    prov.statuses.lock().insert(
        rid.clone(),
        ShareRemoteStatus::Published {
            url: live_url.clone(),
        },
    );
    let r_resumed = wf(&core, &tid, "share_refresh", json!({ "id": sid })).await?;
    assert_eq!(r_resumed["share"]["state"], "active");
    assert_eq!(r_resumed["share"]["moderationState"], "published");
    assert_eq!(r_resumed["share"]["url"], live_url);
    assert_eq!(user_version(&core)?, 5);

    // Explicit local revoke clears stale moderationState ("published" -> absent) and drops user_version to 2.
    let revoked = wf(&core, &tid, "share_revoke", json!({ "id": sid })).await?;
    assert_eq!(revoked["share"]["state"], "revoked");
    assert!(revoked["share"].get("moderationState").is_none());
    assert_eq!(user_version(&core)?, 2);
    Ok(())
}

struct MockImageProvider {
    updates: AtomicUsize,
}
impl ShareProvider for MockImageProvider {
    fn id(&self) -> &str {
        "img-provider"
    }
    fn label(&self) -> &str {
        "Image Share"
    }
    fn default_audience_kind(&self) -> ShareAudienceKind {
        ShareAudienceKind::Org
    }
    fn supports_audience(&self, kind: ShareAudienceKind) -> bool {
        kind == ShareAudienceKind::Org
    }
    fn audience_label(&self, _: ShareAudienceKind, _: &[String]) -> String {
        "Team".into()
    }
    fn capabilities(&self) -> ShareCapabilities {
        ShareCapabilities {
            browser_url: true,
            auth_gated: true,
            live_updates: false,
            offline_durable: true,
            supports_email_acl: false,
        }
    }
    fn max_image_bytes(&self) -> Option<u64> {
        Some(1_000_000)
    }
    fn status<'a>(&'a self, _: &'a Core) -> BoxFuture<'a, ShareProviderStatus> {
        Box::pin(async { ShareProviderStatus::Ready })
    }
    fn publish<'a>(
        &'a self,
        _: &'a Core,
        _: ShareUpload,
    ) -> BoxFuture<'a, Result<ShareRemoteResult>> {
        Box::pin(async {
            Ok(ShareRemoteResult {
                remote_id: "img-1".into(),
                url: "https://img.example/s/img-1".into(),
                revision: Some(1),
                audience_label: Some("Team".into()),
            })
        })
    }
    fn update<'a>(
        &'a self,
        _: &'a Core,
        _: ShareUpload,
    ) -> BoxFuture<'a, Result<ShareRemoteResult>> {
        let rev = self.updates.fetch_add(1, Ordering::SeqCst) as u64 + 2;
        Box::pin(async move {
            Ok(ShareRemoteResult {
                remote_id: "img-1".into(),
                url: "https://img.example/s/img-1".into(),
                revision: Some(rev),
                audience_label: Some("Team".into()),
            })
        })
    }
    fn revoke<'a>(&'a self, _: &'a Core, _: ShareRevoke) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn confirmation_digest_blocks_cross_thread_replay_and_matches_existing_image_approval()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("a.md"), "# Same bytes\n")?;
    std::fs::write(ws.path().join("b.md"), "# Same bytes\n")?;
    std::fs::write(ws.path().join("pic.png"), minimal_1x1_png())?;
    std::fs::write(
        ws.path().join("with_img.md"),
        "# Report\n\n![pic](pic.png)\n",
    )?;

    let pub_prov = MockPublicProvider::new("acme-public");
    let img_prov = Arc::new(MockImageProvider {
        updates: AtomicUsize::new(0),
    });
    let core = make_core(root.path(), vec![pub_prov.clone(), img_prov.clone()])?;
    let tid_a = create_thread(&core, "Thread A", ws.path())?;
    let tid_b = create_thread(&core, "Thread B", ws.path())?;

    // Cross-thread & cross-file confirmationDigest replay MUST be refused even with identical bytes!
    let preview_a = wf(
        &core,
        &tid_a,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "a.md", "title": "Same" }),
    )
    .await?;
    let digest_a = preview_a["confirmationDigest"].as_str().unwrap().to_owned();
    assert!(
        wf(
            &core,
            &tid_b,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "a.md", "title": "Same", "confirmationDigest": digest_a }),
        )
        .await
        .is_err(),
        "digest from thread A must not replay on thread B"
    );
    assert!(
        wf(
            &core,
            &tid_a,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "b.md", "title": "Same", "confirmationDigest": digest_a }),
        )
        .await
        .is_err(),
        "digest from a.md must not replay on b.md"
    );

    // Full approval-to-execution parity for updating an existing share with an included local image!
    let img_preview = wf(
        &core,
        &tid_a,
        "share_preview",
        json!({ "provider": "img-provider", "targetKind": "file", "targetRef": "with_img.md", "images": true }),
    )
    .await?;
    let pic_sha = img_preview["images"][0]["sha256"]
        .as_str()
        .unwrap()
        .to_owned();
    let initial = wf(
        &core,
        &tid_a,
        "share_create",
        json!({
            "provider": "img-provider",
            "targetKind": "file",
            "targetRef": "with_img.md",
            "images": { "include": [pic_sha], "leaveOut": [] },
        }),
    )
    .await?;
    assert_eq!(initial["share"]["state"], "active");

    // Agent now runs full `tool_approval` -> human approves -> `execute_workflow` to update the image share.
    let args = json!({
        "op": "publish",
        "provider": "img-provider",
        "target_kind": "file",
        "target_ref": "with_img.md",
    });
    let req_id = "img-upd-1";
    let item_id = format!("{tid_a}:{req_id}");
    let wait = tokio::spawn({
        let core = core.clone();
        let tid = tid_a.clone();
        let args = args.clone();
        async move {
            core.state
                .agent
                .tool_approval(
                    &core,
                    &tid,
                    river_pilot_harness::Approval {
                        id: req_id.into(),
                        call_id: "call-img".into(),
                        tool: crate::tools::SHARE_ARTIFACT.into(),
                        arguments: args,
                        class: river_pilot_harness::Class::Share,
                    },
                )
                .await
        }
    });
    for _ in 0..100 {
        if core.state.store.lock().item(&tid_a, &item_id)?.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    dispatch(
        &core,
        Actor::User,
        Action::Approve {
            id: tid_a.clone(),
            request: item_id,
            allow: true,
            answers: Default::default(),
            for_thread: false,
        },
    )
    .await?;
    assert!(wait.await?);
    let updated = execute_workflow(
        &core,
        &tid_a,
        crate::tools::SHARE_ARTIFACT,
        args,
        true,
        false,
        None,
        None,
    )
    .await?;
    assert_eq!(updated["share"]["revision"], 2);
    assert_eq!(img_prov.updates.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn approval_bindings_are_args_scoped_and_cleared_on_decline_or_stop() -> Result<()> {
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("note.md"), "# Note\n")?;
    let prov = MockPublicProvider::new("acme-public");
    let core = make_core(root.path(), vec![prov.clone()])?;
    let tid = create_thread(&core, "Binding Isolation", ws.path())?;

    let args_a = json!({
        "op": "publish", "provider": "acme-public",
        "target_kind": "file", "target_ref": "note.md", "title": "Title A",
    });
    let args_b = json!({
        "op": "publish", "provider": "acme-public",
        "target_kind": "file", "target_ref": "note.md", "title": "Title B",
    });

    // Approve `args_a`, then decline `args_b` -> `args_a` MUST remain intact while `args_b` has no binding.
    let approve_one = |req_id: &'static str, args: Value, allow: bool| {
        let core = core.clone();
        let tid = tid.clone();
        async move {
            let item_id = format!("{tid}:{req_id}");
            let w = tokio::spawn({
                let core = core.clone();
                let tid = tid.clone();
                async move {
                    core.state
                        .agent
                        .tool_approval(
                            &core,
                            &tid,
                            river_pilot_harness::Approval {
                                id: req_id.into(),
                                call_id: req_id.into(),
                                tool: crate::tools::SHARE_ARTIFACT.into(),
                                arguments: args,
                                class: river_pilot_harness::Class::Share,
                            },
                        )
                        .await
                }
            });
            for _ in 0..100 {
                if core.state.agent.is_human_only_approval(&item_id) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let answers = if allow {
                let d = core
                    .state
                    .agent
                    .required_share_digest(&item_id)
                    .expect("public share approval requires confirmationDigest");
                std::collections::HashMap::from([("confirmationDigest".to_owned(), d)])
            } else {
                Default::default()
            };
            dispatch(
                &core,
                Actor::User,
                Action::Approve {
                    id: tid,
                    request: item_id,
                    allow,
                    answers,
                    for_thread: false,
                },
            )
            .await?;
            Ok::<bool, anyhow::Error>(w.await?)
        }
    };

    assert!(approve_one("r-a", args_a.clone(), true).await?);
    assert!(!approve_one("r-b", args_b.clone(), false).await?);
    // `args_b` has no digest -> refused fail-closed!
    assert!(
        execute_workflow(
            &core,
            &tid,
            crate::tools::SHARE_ARTIFACT,
            args_b,
            true,
            false,
            None,
            None,
        )
        .await
        .is_err()
    );
    // Re-prompting `args_a` and declining clears its prior unconsumed binding!
    assert!(!approve_one("r-a2", args_a.clone(), false).await?);
    assert!(
        execute_workflow(
            &core,
            &tid,
            crate::tools::SHARE_ARTIFACT,
            args_a,
            true,
            false,
            None,
            None,
        )
        .await
        .is_err(),
        "declining a second call must clear any prior unconsumed binding"
    );
    assert_eq!(prov.publish_hits.load(Ordering::SeqCst), 0);
    Ok(())
}
