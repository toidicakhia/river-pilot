use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use anyhow::Result;
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path as AxumPath, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post, put},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use parking_lot::Mutex;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    action::{Action, Actor, dispatch},
    app::{Core, Events, Install, NoopPlatform, State as AppState},
    artifact_shares::{
        EVENT, ShareAudienceKind, ShareProvider, ShareRevoke, ShareState, ShareTargetKind,
        ShareUpload, get_share, prepare_share_approval, recover_pending_revokes, revoke_all_shares,
    },
    config::Config,
    loopback::Callback,
    model::Workspace,
    oauth::{Endpoints, SignInConfig},
    provider::{self, Preset},
    session::{Request, handle},
    share_public::{PublicShareConfig, PublicShareProvider},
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

/// Counts how often a window is told that links changed.
#[derive(Default)]
struct Heard(AtomicUsize);
impl Events for Heard {
    fn emit(&self, name: &str, _: Value) -> Result<()> {
        if name == EVENT {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

#[derive(Clone)]
struct MockPublicServer {
    state: Arc<Mutex<MockState>>,
    origin: String,
    view_origin: String,
}

struct MockState {
    enabled: bool,
    us_region: bool,
    account_eligible: bool,
    include_public_audience: bool,
    max_bytes: u64,
    allowed_mimes: Vec<String>,
    commit_mode: CommitMode,
    override_upload_url: Option<String>,
    override_grant_extra_header: Option<(String, String)>,
    override_commit_url: Option<String>,
    redirect_all: bool,
    fail_grant_status: Option<(StatusCode, &'static str)>,
    fail_put_status: Option<StatusCode>,
    get_kill_switch_404: bool,
    get_status_503: bool,
    fail_revoke_status: Option<StatusCode>,
    caps_saw_extra_data: bool,
    required_bearer: Option<String>,
    unauthorized_hits: usize,
    caps_hits: usize,
    put_saw_auth: bool,
    upload_grant_hits: usize,
    put_hits: usize,
    commit_hits: usize,
    delete_hits: usize,
    revoke_by_source_hits: usize,
    grants: BTreeMap<String, (String, String, Vec<u8>)>,
    shares: BTreeMap<String, (String, Option<String>)>,
    last_revoke_body: Option<Value>,
}

#[derive(Clone)]
enum CommitMode {
    SyncPublished,
    AsyncPending(&'static str),
    Reject(StatusCode, &'static str, &'static str),
}

impl MockState {
    fn new() -> Self {
        Self {
            enabled: true,
            us_region: true,
            account_eligible: true,
            include_public_audience: true,
            max_bytes: 50_000_000,
            allowed_mimes: ALL_PUBLIC_MIMES.iter().map(|s| (*s).to_owned()).collect(),
            commit_mode: CommitMode::SyncPublished,
            override_upload_url: None,
            override_grant_extra_header: None,
            override_commit_url: None,
            redirect_all: false,
            fail_grant_status: None,
            fail_put_status: None,
            get_kill_switch_404: false,
            get_status_503: false,
            fail_revoke_status: None,
            caps_saw_extra_data: false,
            required_bearer: None,
            unauthorized_hits: 0,
            caps_hits: 0,
            put_saw_auth: false,
            upload_grant_hits: 0,
            put_hits: 0,
            commit_hits: 0,
            delete_hits: 0,
            revoke_by_source_hits: 0,
            grants: BTreeMap::new(),
            shares: BTreeMap::new(),
            last_revoke_body: None,
        }
    }
}

fn make_jwt_jti(iss: &str, sub: &str, jti: &str) -> String {
    let h = URL_SAFE_NO_PAD.encode(r#"{"alg":"none","typ":"JWT"}"#);
    let p = URL_SAFE_NO_PAD.encode(json!({ "iss": iss, "sub": sub, "jti": jti }).to_string());
    format!("{h}.{p}.sig")
}

fn make_jwt(iss: &str, sub: &str) -> String {
    make_jwt_jti(iss, sub, "1")
}

fn check_auth(headers: &HeaderMap, required: Option<&str>) -> bool {
    let Some(val) = headers.get("authorization").and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some(tok) = val.strip_prefix("Bearer ") else {
        return false;
    };
    required.is_none_or(|exp| tok == exp)
}

async fn start_mock_server() -> Result<(MockPublicServer, SocketAddr)> {
    let state = Arc::new(Mutex::new(MockState::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let origin = format!("http://{addr}");
    let view_origin = "http://localhost:43123".to_owned();
    let ctx = (state.clone(), origin.clone(), view_origin.clone());
    let app = Router::new()
        .route("/v1/shares/capabilities", get(h_caps))
        .route("/v1/public-shares/upload-grant", post(h_grant))
        .route("/v1/public-shares/upload/{token}", put(h_put))
        .route("/v1/public-shares/commit", post(h_commit))
        .route(
            "/v1/public-shares/revoke-by-source",
            post(h_revoke_by_source),
        )
        .route(
            "/v1/public-shares/{id}",
            get(h_get_share).delete(h_delete_share),
        )
        .with_state(ctx);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok((
        MockPublicServer {
            state,
            origin,
            view_origin,
        },
        addr,
    ))
}

type Ctx = (Arc<Mutex<MockState>>, String, String);

async fn h_caps(
    State((st, _, _)): State<Ctx>,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let mut s = st.lock();
    s.caps_hits += 1;
    // Verify `GET /shares/capabilities` sends ZERO artifact/thread/file metadata:
    // empty query, empty body, and only standard HTTP + `Authorization` headers.
    let allowed_hdr = |n: &str| {
        matches!(
            n,
            "authorization" | "host" | "accept" | "accept-encoding" | "user-agent" | "connection"
        )
    };
    if uri.query().is_some() || !body.is_empty() || headers.keys().any(|k| !allowed_hdr(k.as_str()))
    {
        s.caps_saw_extra_data = true;
    }
    if !check_auth(&headers, s.required_bearer.as_deref()) {
        return (StatusCode::UNAUTHORIZED, Json(json!({}))).into_response();
    }
    if s.redirect_all {
        return (
            StatusCode::FOUND,
            [("location", "https://evil.example/")],
            "",
        )
            .into_response();
    }
    let mut audiences = Vec::new();
    if s.enabled && s.us_region && s.account_eligible && s.include_public_audience {
        audiences.push("anyone_with_link");
    }
    (
        StatusCode::OK,
        Json(json!({
            "audiences": audiences,
            "publicSharing": {
                "enabled": s.enabled,
                "usRegionEligible": s.us_region,
                "accountEligible": s.account_eligible,
                "maxBytes": s.max_bytes,
                "syncMaxBytes": 262_144,
                "allowedMimeTypes": s.allowed_mimes,
                "quotas": { "maxActiveShares": 50, "maxPublishesPerDay": 20 },
            }
        })),
    )
        .into_response()
}

async fn h_grant(
    State((st, origin, _)): State<Ctx>,
    headers: HeaderMap,
    Json(req): Json<Value>,
) -> impl IntoResponse {
    let mut s = st.lock();
    if !check_auth(&headers, s.required_bearer.as_deref()) {
        return (StatusCode::UNAUTHORIZED, Json(json!({}))).into_response();
    }
    if s.redirect_all {
        return (
            StatusCode::FOUND,
            [("location", "https://evil.example/")],
            "",
        )
            .into_response();
    }
    s.upload_grant_hits += 1;
    if let Some((status, code)) = s.fail_grant_status {
        return (status, Json(json!({ "error": { "code": code } }))).into_response();
    }
    let grant_id = uuid::Uuid::new_v4().to_string();
    let share_id = hex::encode(Sha256::digest(format!("share-{}", s.upload_grant_hits)));
    let token = hex::encode(Sha256::digest(format!("tok-{}", s.upload_grant_hits)));
    let ct = req["contentType"]
        .as_str()
        .unwrap_or("text/plain")
        .to_ascii_lowercase();
    let size = req["sizeBytes"].as_u64().unwrap_or(0);
    s.grants.insert(
        token.clone(),
        (grant_id.clone(), share_id.clone(), Vec::new()),
    );
    let upload_url = s
        .override_upload_url
        .clone()
        .unwrap_or_else(|| format!("{origin}/v1/public-shares/upload/{token}"));
    let mut hdrs = json!({ "content-type": ct, "content-length": size.to_string() });
    if let Some((ref k, ref v)) = s.override_grant_extra_header {
        hdrs[k] = json!(v);
    }
    (
        StatusCode::OK,
        Json(json!({
            "grantId": grant_id,
            "shareId": share_id,
            "revisionId": uuid::Uuid::new_v4().to_string(),
            "uploadUrl": upload_url,
            "method": "PUT",
            "headers": hdrs,
            "stagingObject": format!("staging/x/{share_id}/rev"),
            "expiresAtMs": 4_000_000_000_000_i64,
        })),
    )
        .into_response()
}

async fn h_put(
    State((st, _, _)): State<Ctx>,
    AxumPath(token): AxumPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let mut s = st.lock();
    s.put_hits += 1;
    if headers.get("authorization").is_some() {
        s.put_saw_auth = true;
    }
    if let Some(fail) = s.fail_put_status {
        return (fail, Json(json!({ "error": { "code": "upload_failed" } }))).into_response();
    }
    let Some((grant_id, _, buf)) = s.grants.get_mut(&token) else {
        return (StatusCode::NOT_FOUND, Json(json!({}))).into_response();
    };
    *buf = body.to_vec();
    let sha256 = hex::encode(Sha256::digest(&body));
    let gid = grant_id.clone();
    (
        StatusCode::OK,
        Json(json!({ "grantId": gid, "sha256": sha256, "sizeBytes": body.len() })),
    )
        .into_response()
}

async fn h_commit(
    State((st, _, view_origin)): State<Ctx>,
    headers: HeaderMap,
    Json(req): Json<Value>,
) -> impl IntoResponse {
    let mut s = st.lock();
    if !check_auth(&headers, s.required_bearer.as_deref()) {
        return (StatusCode::UNAUTHORIZED, Json(json!({}))).into_response();
    }
    s.commit_hits += 1;
    // Strict server-side metadata validation matching `share_common.rs` byte limits!
    let title = req["title"].as_str().unwrap_or("");
    let filename = req["filename"].as_str().unwrap_or("");
    if title.trim().is_empty()
        || title.len() > 500
        || filename.trim().is_empty()
        || filename.len() > 255
        || filename.contains('/')
        || filename.contains('\\')
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": { "code": "invalid_share" } })),
        )
            .into_response();
    }
    let gid = req["grantId"].as_str().unwrap_or("");
    let Some((_, share_id, _)) = s.grants.values().find(|(g, _, _)| g == gid).cloned() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": { "code": "staging_object_missing" } })),
        )
            .into_response();
    };
    match s.commit_mode.clone() {
        CommitMode::SyncPublished => {
            let url = s
                .override_commit_url
                .clone()
                .unwrap_or_else(|| format!("{view_origin}/s/{share_id}"));
            s.shares
                .insert(share_id.clone(), ("published".into(), Some(url.clone())));
            (
                StatusCode::OK,
                Json(json!({
                    "id": share_id,
                    "revisionId": uuid::Uuid::new_v4().to_string(),
                    "status": "published",
                    "url": url,
                    "createdAtMs": 1_700_000_000_000_i64,
                })),
            )
                .into_response()
        }
        CommitMode::AsyncPending(mod_state) => {
            s.shares
                .insert(share_id.clone(), ("pending_initial".into(), None));
            (
                StatusCode::ACCEPTED,
                Json(json!({
                    "id": share_id,
                    "revisionId": uuid::Uuid::new_v4().to_string(),
                    "status": "pending_initial",
                    "moderationState": mod_state,
                    "createdAtMs": 1_700_000_000_000_i64,
                })),
            )
                .into_response()
        }
        CommitMode::Reject(status, code, secret_msg) => (
            status,
            Json(json!({ "error": { "code": code, "message": secret_msg } })),
        )
            .into_response(),
    }
}

async fn h_get_share(
    State((st, _, _)): State<Ctx>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> impl IntoResponse {
    let mut s = st.lock();
    if !check_auth(&headers, s.required_bearer.as_deref()) {
        s.unauthorized_hits += 1;
        return (StatusCode::UNAUTHORIZED, Json(json!({}))).into_response();
    }
    if s.get_status_503 {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": { "code": "upstream_unavailable" } })),
        )
            .into_response();
    }
    if s.get_kill_switch_404 {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": { "code": "not_found", "message": "Not found." } })),
        )
            .into_response();
    }
    let Some((status, url)) = s.shares.get(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": { "code": "share_not_found" } })),
        )
            .into_response();
    };
    (
        StatusCode::OK,
        Json(json!({
            "id": id, "producer": "river_pilot", "sourceKey": "src",
            "status": status, "url": url,
            "createdAtMs": 1_700_000_000_000_i64, "updatedAtMs": 1_700_000_000_000_i64,
        })),
    )
        .into_response()
}

async fn h_delete_share(
    State((st, _, _)): State<Ctx>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> impl IntoResponse {
    let mut s = st.lock();
    if !check_auth(&headers, s.required_bearer.as_deref()) {
        s.unauthorized_hits += 1;
        return (StatusCode::UNAUTHORIZED, Json(json!({}))).into_response();
    }
    s.delete_hits += 1;
    if let Some(fail) = s.fail_revoke_status {
        let code = if fail == StatusCode::FORBIDDEN {
            "account_suspended"
        } else {
            "not_found"
        };
        return (
            fail,
            Json(json!({ "error": { "code": code, "message": "Not found." } })),
        )
            .into_response();
    }
    let existed = s.shares.insert(id, ("revoked".into(), None)).is_some();
    (StatusCode::OK, Json(json!({ "revoked": existed }))).into_response()
}

async fn h_revoke_by_source(
    State((st, _, _)): State<Ctx>,
    headers: HeaderMap,
    Json(req): Json<Value>,
) -> impl IntoResponse {
    let mut s = st.lock();
    if !check_auth(&headers, s.required_bearer.as_deref()) {
        s.unauthorized_hits += 1;
        return (StatusCode::UNAUTHORIZED, Json(json!({}))).into_response();
    }
    s.revoke_by_source_hits += 1;
    if let Some(fail) = s.fail_revoke_status {
        return (
            fail,
            Json(json!({ "error": { "code": "not_found", "message": "Not found." } })),
        )
            .into_response();
    }
    s.last_revoke_body = Some(req);
    (StatusCode::OK, Json(json!({ "revoked": true }))).into_response()
}

/// Signs in with the first token and renews it with the next ones. One that is `!` and an HTTP
/// status is a refusal to renew the one before it, which then has expired.
async fn sign_in_account_tokens(core: &Core, account: &str, tokens: Vec<String>) -> Result<()> {
    let seq = Arc::new(Mutex::new((tokens, 0usize)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let issuer = format!("http://{addr}");
    let app = Router::new().route(
        "/token",
        post({
            let seq = seq.clone();
            move || {
                let seq = seq.clone();
                async move {
                    let mut g = seq.lock();
                    let idx = g.1.min(g.0.len() - 1);
                    let tok = g.0[idx].clone();
                    g.1 += 1;
                    if let Some(status) = tok.strip_prefix('!') {
                        let status: StatusCode = status.parse().unwrap();
                        return (status, Json(json!({ "error": "invalid_grant" })));
                    }
                    let is_renewed = !g.0.get(g.1).is_some_and(|next| next.starts_with('!'));
                    let body = json!({
                        "access_token": tok,
                        "token_type": "Bearer",
                        "refresh_token": "rt-1",
                        "expires_in": if is_renewed { 3600 } else { 1 },
                    });
                    (StatusCode::OK, Json(body))
                }
            }
        }),
    );
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let spec = SignInConfig {
        name: "Acme".into(),
        issuer: issuer.clone(),
        client_id: "acme-pilot".into(),
        scopes: Vec::new(),
        endpoints: Some(Endpoints {
            authorization: format!("{issuer}/authorize"),
            token: format!("{issuer}/token"),
            revocation: None,
        }),
        redirect: None,
        code_redirect: None,
        authorize_parameters: BTreeMap::new(),
        state_in_token_request: false,
    };
    core.state
        .sign_ins
        .configure(&BTreeMap::from([(account.to_owned(), spec)]));
    let session = core.state.sign_ins.get(account)?;
    let _ = session.sign_out().await;
    let url = reqwest::Url::parse(&session.begin_relayed(43117).await?)?;
    let state_param = url
        .query_pairs()
        .find_map(|(k, v)| (k == "state").then(|| v.into_owned()))
        .unwrap_or_default();
    session.finish_relayed(
        &state_param,
        Callback {
            code: "code-1".into(),
            iss: Some(issuer),
        },
    )?;
    for _ in 0..200 {
        if session.status().ready {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    anyhow::ensure!(
        session.status().ready,
        "test OAuth sign-in did not become ready"
    );
    Ok(())
}

async fn sign_in_account(core: &Core, account: &str, token: &str) -> Result<()> {
    sign_in_account_tokens(core, account, vec![token.to_owned()]).await
}

fn make_provider(srv: &MockPublicServer) -> Arc<PublicShareProvider> {
    Arc::new(
        PublicShareProvider::new(PublicShareConfig {
            provider_id: "acme-public".into(),
            label: "Acme · Public link".into(),
            account: "acme".into(),
            account_label: "Acme".into(),
            capabilities_url: format!("{}/v1/shares/capabilities", srv.origin),
            base_url: format!("{}/v1/public-shares", srv.origin),
            public_view_origin: srv.view_origin.clone(),
        })
        .unwrap(),
    )
}

fn make_core(root: &Path, providers: Vec<Arc<dyn ShareProvider>>) -> Result<Core> {
    make_core_telling(root, providers, Arc::new(Silent))
}

fn make_core_telling(
    root: &Path,
    providers: Vec<Arc<dyn ShareProvider>>,
    events: Arc<dyn Events>,
) -> Result<Core> {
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
    let core = Core::new(state, events, Arc::new(NoopPlatform));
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

#[test]
fn builtin_preset_public_shares_registration_and_generic_origin_validation() {
    let builtin: Vec<&Preset> = provider::presets()
        .iter()
        .filter(|p| p.public_shares.is_some())
        .collect();
    assert!(
        !builtin.is_empty(),
        "expected a bundled preset with [publicShares]"
    );
    for preset in builtin {
        let cfg = PublicShareConfig::from_preset(preset).expect("valid preset config");
        assert!(cfg.capabilities_url.starts_with("https://"));
        assert!(cfg.base_url.starts_with("https://"));
        assert!(cfg.public_view_origin.starts_with("https://"));
        assert!(PublicShareProvider::new(cfg.clone()).is_ok());
        assert!(crate::share_byo::ensure_not_reserved(&cfg.provider_id).is_err());
    }

    assert!(
        PublicShareProvider::new(PublicShareConfig {
            provider_id: "acme-public".into(),
            label: "Acme".into(),
            account: "acme".into(),
            account_label: "Acme".into(),
            capabilities_url: "https://api.acme.example/v1/caps".into(),
            base_url: "https://api.acme.example/v1/public-shares".into(),
            public_view_origin: "https://api.acme.example".into(),
        })
        .is_err()
    );
    assert!(
        PublicShareProvider::new(PublicShareConfig {
            provider_id: "acme-public".into(),
            label: "Acme".into(),
            account: "acme".into(),
            account_label: "Acme".into(),
            capabilities_url: "http://api.acme.example/v1/caps".into(),
            base_url: "http://api.acme.example/v1/public-shares".into(),
            public_view_origin: "https://view.acme.example".into(),
        })
        .is_err()
    );
    assert!(
        PublicShareProvider::new(PublicShareConfig {
            provider_id: "acme-public".into(),
            label: "Acme".into(),
            account: "acme".into(),
            account_label: "Acme".into(),
            capabilities_url: "https://api.acme.example/v1/caps".into(),
            base_url: "https://api.acme.example/v1/public-shares".into(),
            public_view_origin: "https://view.acme.example/sub".into(),
        })
        .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn capabilities_gate_and_legacy_client_opt_in_hide_provider_fail_closed() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("note.md"), "# Hello\n")?;
    let prov = make_provider(&srv);
    let core = make_core(root.path(), vec![prov])?;
    let tid = create_thread(&core, "Caps Test", ws.path())?;

    // Signed out -> hidden & refused.
    assert!(
        wf(
            &core,
            "",
            "share_providers",
            json!({ "publicSnapshots": true })
        )
        .await?["providers"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(
        wf(
            &core,
            &tid,
            "share_preview",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "note.md" })
        )
        .await
        .is_err()
    );

    sign_in_account(&core, "acme", &make_jwt("https://api.acme.example", "u1")).await?;
    for mutator in [
        Box::new(|s: &mut MockState| s.enabled = false) as Box<dyn Fn(&mut MockState)>,
        Box::new(|s: &mut MockState| {
            s.enabled = true;
            s.us_region = false;
        }),
        Box::new(|s: &mut MockState| {
            s.us_region = true;
            s.account_eligible = false;
        }),
        Box::new(|s: &mut MockState| {
            s.account_eligible = true;
            s.redirect_all = true;
        }),
    ] {
        mutator(&mut srv.state.lock());
        assert!(
            wf(
                &core,
                "",
                "share_providers",
                json!({ "publicSnapshots": true })
            )
            .await?["providers"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert!(
            wf(
                &core,
                &tid,
                "share_preview",
                json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "note.md" })
            )
            .await
            .is_err()
        );
    }

    // Enabled -> older desktop windows omitting `publicSnapshots: true` STILL hide it
    // AND make ZERO network calls to `/shares/capabilities`!
    srv.state.lock().redirect_all = false;
    let caps_before = srv.state.lock().caps_hits;
    assert!(
        wf(&core, "", "share_providers", json!({})).await?["providers"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        srv.state.lock().caps_hits,
        caps_before,
        "legacy share_providers without publicSnapshots:true must skip capabilities HTTP calls"
    );

    // Clients declaring `publicSnapshots: true` receive `publicPolicy`.
    let list = wf(
        &core,
        "",
        "share_providers",
        json!({ "publicSnapshots": true }),
    )
    .await?;
    let arr = list["providers"].as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], "acme-public");
    assert_eq!(arr[0]["capabilities"]["liveUpdates"], false);
    assert_eq!(arr[0]["publicPolicy"]["maxBytes"], 50_000_000);
    assert_eq!(arr[0]["publicPolicy"]["publicViewOrigin"], srv.view_origin);
    assert!(
        !srv.state.lock().caps_saw_extra_data,
        "GET /shares/capabilities must send only Authorization: Bearer and zero metadata/body/query"
    );
    assert_eq!(srv.state.lock().upload_grant_hits, 0);
    assert_eq!(user_version(&core)?, 2);
    Ok(())
}

/// Opening Share asks `share_providers`. Only a sign-in to a plan that declares
/// `[publicShares]` may turn that into a request to the plan's service.
#[tokio::test(flavor = "multi_thread")]
async fn capabilities_are_asked_only_when_signed_in_to_a_plan_with_public_shares() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("note.md"), "# Hello\n")?;
    let core = make_core(root.path(), Vec::new())?;
    let tid = create_thread(&core, "Who is asked", ws.path())?;
    let gist: Arc<dyn ShareProvider> = Arc::new(
        crate::share_github::GitHubGistShareProvider::with_gh_for_test(Arc::new(|_, _, _| {
            Box::pin(async { Ok(String::new()) })
        })),
    );
    let own_server: Arc<dyn ShareProvider> = Arc::new(crate::share_byo::HttpByoShareProvider::new(
        crate::share_byo::HttpProviderConfig {
            id: "own-server".into(),
            label: "Own server".into(),
            url: "https://share.example.test".into(),
            auth_header: "Authorization".into(),
            auth_scheme: "Bearer".into(),
            auth_gated: false,
            audience_label: None,
            extra: toml::Table::new(),
        },
        root.path().join("share-providers.toml"),
        Arc::new(crate::api_keys::MemorySecrets::default()),
    )?);
    let own = vec![gist, own_server];
    let mut with_plan = own.clone();
    with_plan.push(make_provider(&srv));
    let open_share = async || -> Result<Vec<String>> {
        let list = wf(
            &core,
            &tid,
            "share_providers",
            json!({ "publicSnapshots": true }),
        )
        .await?;
        let list = list["providers"].as_array().unwrap();
        Ok(list
            .iter()
            .map(|p| p["id"].as_str().unwrap().to_owned())
            .collect())
    };
    let asked = || srv.state.lock().caps_hits;

    // Signed out, then signed in to a plan without public shares.
    core.state.shares.set_test_providers(with_plan.clone());
    assert_eq!(open_share().await?, ["github-gist", "own-server"]);
    sign_in_account(&core, "other", &make_jwt("https://api.other.example", "u1")).await?;
    assert_eq!(open_share().await?, ["github-gist", "own-server"]);
    assert_eq!(asked(), 0);

    // Signed in to the plan: opening Share asks once. Sharing elsewhere asks nothing.
    sign_in_account(&core, "acme", &make_jwt("https://api.acme.example", "u1")).await?;
    assert_eq!(
        open_share().await?,
        ["github-gist", "own-server", "acme-public"]
    );
    assert_eq!(asked(), 1);
    for provider in ["github-gist", "own-server"] {
        let target = json!({ "provider": provider, "targetKind": "file", "targetRef": "note.md" });
        wf(&core, &tid, "share_preview", target).await?;
        let request = json!({
            "op": "publish", "provider": provider, "target_kind": "file", "target_ref": "note.md",
        });
        prepare_share_approval(&core, &tid, request).await;
    }
    assert_eq!(asked(), 1);

    // Only a gist and the user's own server, whoever is signed in.
    core.state.shares.set_test_providers(own);
    assert_eq!(open_share().await?, ["github-gist", "own-server"]);
    assert_eq!(asked(), 1);
    assert!(!srv.state.lock().caps_saw_extra_data);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_200_pinned_origins_zero_bearer_pre_put_errors_utf8_and_401_refresh() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("hello.md"), "# Public Hello\n")?;
    let prov = make_provider(&srv);
    let core = make_core(root.path(), vec![prov.clone()])?;
    let tid = create_thread(&core, "Publish Test", ws.path())?;
    sign_in_account(&core, "acme", &make_jwt("https://api.acme.example", "u1")).await?;

    let preview = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "hello.md" }),
    )
    .await?;
    let digest = preview["confirmationDigest"].as_str().unwrap().to_owned();

    // All pre-PUT failures (`403`, `429`, bad `uploadUrl`, bad grant `headers`) MUST abort
    // cleanly as `PreUploadError`: 0 PUT hits, 0 `revoke-by-source` hits, `user_version == 2`!
    srv.state.lock().fail_grant_status = Some((StatusCode::FORBIDDEN, "account_suspended"));
    assert!(
        wf(
            &core,
            &tid,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "hello.md", "confirmationDigest": digest })
        )
        .await
        .is_err()
    );
    srv.state.lock().fail_grant_status = Some((StatusCode::TOO_MANY_REQUESTS, "rate_limited"));
    assert!(
        wf(
            &core,
            &tid,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "hello.md", "confirmationDigest": digest })
        )
        .await
        .is_err()
    );
    srv.state.lock().fail_grant_status = None;

    srv.state.lock().override_upload_url = Some(format!(
        "https://evil.example/v1/public-shares/upload/{}",
        "a".repeat(64)
    ));
    assert!(
        wf(
            &core,
            &tid,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "hello.md", "confirmationDigest": digest })
        )
        .await
        .is_err()
    );
    srv.state.lock().override_upload_url = None;

    srv.state.lock().override_grant_extra_header =
        Some(("authorization".into(), "Bearer leak".into()));
    assert!(
        wf(
            &core,
            &tid,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "hello.md", "confirmationDigest": digest })
        )
        .await
        .is_err()
    );
    srv.state.lock().override_grant_extra_header = None;

    assert_eq!(srv.state.lock().put_hits, 0);
    assert_eq!(srv.state.lock().revoke_by_source_hits, 0);
    assert_eq!(user_version(&core)?, 2);

    // Wrong viewer origin on commit -> refused fail-closed.
    srv.state.lock().override_commit_url =
        Some(format!("https://evil.example/s/{}", "b".repeat(64)));
    assert!(
        wf(
            &core,
            &tid,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "hello.md", "confirmationDigest": digest })
        )
        .await
        .is_err()
    );
    srv.state.lock().override_commit_url = None;
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    revoke_all_shares(&core).await?;

    // Direct `expected_account_binding` mismatch -> PreUploadError, 0 grants!
    let grants_before = srv.state.lock().upload_grant_hits;
    let direct_err = prov
        .publish_checked(
            &core,
            ShareUpload {
                share_id: "direct-mismatch".into(),
                remote_id: None,
                source_key: "src".into(),
                target_kind: ShareTargetKind::File,
                title: "T".into(),
                filename: "hello.md".into(),
                content_type: "text/markdown".into(),
                bytes: b"# hi".to_vec(),
                sha256: hex::encode(Sha256::digest(b"# hi")),
                audience_kind: ShareAudienceKind::AnyoneWithLink,
                audience_emails: vec![],
                live_sync: false,
                revision: 1,
                upload_started_at_ms: 1000,
                workspace_path: None,
                images: vec![],
                image_slots: vec![],
                had_images: false,
                expected_account_binding: Some("acme:9999".into()),
            },
        )
        .await
        .unwrap_err();
    assert!(
        direct_err
            .to_string()
            .contains("Check it again before creating the link.")
    );
    assert_eq!(srv.state.lock().upload_grant_hits, grants_before);

    // Multilingual UTF-8 byte truncation (>500 bytes CJK title + mixed-case MIME) passes strict commit validator!
    let cjk_title = "漢".repeat(250); // 750 UTF-8 bytes
    let p_cjk = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "hello.md", "title": cjk_title }),
    )
    .await?;
    let created = wf(
        &core,
        &tid,
        "share_create",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "hello.md", "title": cjk_title, "confirmationDigest": p_cjk["confirmationDigest"] }),
    )
    .await?;
    let share = &created["share"];
    assert_eq!(share["state"], "active");
    assert!(
        share["url"]
            .as_str()
            .unwrap()
            .starts_with(&format!("{}/s/", srv.view_origin))
    );
    assert!(
        !srv.state.lock().put_saw_auth,
        "Bearer MUST NEVER be sent on PUT"
    );
    assert_eq!(user_version(&core)?, 5);

    // 401 refresh: distinct JWTs with same owner genuinely trigger 401 -> refresh -> retry;
    // switched JWT owner (`sub: u2`) fails closed!
    let tok_old = make_jwt_jti("https://api.acme.example", "u1", "old");
    let tok_new = make_jwt_jti("https://api.acme.example", "u1", "new");
    let tok_other = make_jwt_jti("https://api.acme.example", "u2", "other");
    assert_ne!(tok_old, tok_new);
    sign_in_account_tokens(&core, "acme", vec![tok_old.clone(), tok_new.clone()]).await?;
    srv.state.lock().required_bearer = Some(tok_new.clone());
    let unauth_before = srv.state.lock().unauthorized_hits;
    let refreshed = wf(&core, &tid, "share_refresh", json!({ "id": share["id"] })).await?;
    assert_eq!(refreshed["share"]["state"], "active");
    assert!(
        srv.state.lock().unauthorized_hits > unauth_before,
        "expected an actual HTTP 401 before token refresh retry"
    );

    // 503 AND kill-switch 404 (`code: "not_found"`) on `GET /{id}` MUST preserve active share
    // (never mark gone/unavailable) and NEVER claim `"wasn't published"`.
    srv.state.lock().get_status_503 = true;
    let err_503 = wf(&core, &tid, "share_refresh", json!({ "id": share["id"] }))
        .await
        .unwrap_err()
        .to_string();
    assert!(!err_503.contains("wasn't published"));
    assert!(err_503.contains("It may be live"));
    let still_active_503 =
        get_share(&core.state.store.lock(), share["id"].as_str().unwrap())?.unwrap();
    assert_eq!(still_active_503.state, ShareState::Active);
    assert!(!still_active_503.url.is_empty());
    srv.state.lock().get_status_503 = false;

    srv.state.lock().get_kill_switch_404 = true;
    let err_404 = wf(&core, &tid, "share_refresh", json!({ "id": share["id"] }))
        .await
        .unwrap_err()
        .to_string();
    assert!(err_404.contains("It may be live"));
    let still_active_404 =
        get_share(&core.state.store.lock(), share["id"].as_str().unwrap())?.unwrap();
    assert_eq!(still_active_404.state, ShareState::Active);
    assert!(!still_active_404.url.is_empty());
    srv.state.lock().get_kill_switch_404 = false;

    sign_in_account_tokens(&core, "acme", vec![tok_old, tok_other.clone()]).await?;
    srv.state.lock().required_bearer = Some(tok_other);
    assert!(
        wf(&core, &tid, "share_refresh", json!({ "id": share["id"] }))
            .await
            .is_err()
    );

    // Restore owner: `DELETE /{id}` returning kill-switch 404, 503, or non-200 2xx (202)
    // MUST keep the share `pending_revoke` for retry until 200 OK settles it.
    srv.state.lock().required_bearer = None;
    sign_in_account(&core, "acme", &tok_new).await?;
    let share_id = share["id"].as_str().unwrap();
    for fail in [
        StatusCode::NOT_FOUND,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::ACCEPTED,
    ] {
        srv.state.lock().fail_revoke_status = Some(fail);
        let res = wf(&core, &tid, "share_revoke", json!({ "id": share_id })).await;
        if let Ok(val) = res {
            assert_eq!(val["share"]["state"], "pending_revoke");
        }
        assert_eq!(
            get_share(&core.state.store.lock(), share_id)?
                .unwrap()
                .state,
            ShareState::PendingRevoke,
            "revoke receiving HTTP {fail} must stay pending_revoke for retry"
        );
        assert_eq!(user_version(&core)?, 5);
    }
    srv.state.lock().fail_revoke_status = None;
    let revoked = wf(&core, &tid, "share_revoke", json!({ "id": share_id })).await?;
    assert_eq!(revoked["share"]["state"], "revoked");
    assert!(srv.state.lock().delete_hits >= 4);
    assert_eq!(user_version(&core)?, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn async_202_kill_switch_404_fail_closed_pause_resume_and_zero_tip_off() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    srv.state.lock().commit_mode = CommitMode::AsyncPending("quarantined_async");
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("photo.png"), minimal_1x1_png())?;
    let core = make_core(root.path(), vec![make_provider(&srv)])?;
    let tid = create_thread(&core, "Async Moderation", ws.path())?;
    sign_in_account(&core, "acme", &make_jwt("https://api.acme.example", "u1")).await?;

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
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "photo.png", "confirmationDigest": preview["confirmationDigest"] }),
    )
    .await?;
    let share_id = created["share"]["id"].as_str().unwrap().to_owned();
    assert_eq!(created["share"]["state"], "submitted_pending");
    assert_eq!(created["share"]["moderationState"], "scanning");
    assert_eq!(created["share"]["url"], "");
    assert_eq!(user_version(&core)?, 13);

    // Mixed-client compatibility: legacy `share_list {}` projects `submitted_pending` as
    // `state: "active", url: ""` (enabling Revoke while keeping Copy/Open disabled);
    // `share_list { publicSnapshots: true }` returns exact `submitted_pending`.
    let legacy_list = wf(&core, &tid, "share_list", json!({})).await?;
    let legacy_row = legacy_list["shares"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == share_id)
        .expect("legacy share_list includes pending share");
    assert_eq!(legacy_row["state"], "active");
    assert_eq!(legacy_row["url"], "");
    assert_eq!(legacy_row["moderationState"], "scanning");
    let modern_list = wf(
        &core,
        &tid,
        "share_list",
        json!({ "publicSnapshots": true }),
    )
    .await?;
    let modern_row = modern_list["shares"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == share_id)
        .expect("modern share_list includes pending share");
    assert_eq!(modern_row["state"], "submitted_pending");
    assert_eq!(modern_row["url"], "");
    // In-daemon `share_artifact(op="list")` agent tool MUST also report exact `submitted_pending`!
    let agent_list = crate::artifact_shares::share_artifact_tool(
        &core,
        &tid,
        json!({ "op": "list" }),
        crate::artifact_shares::ShareCaller::Agent {
            caller_thread_id: &tid,
        },
    )
    .await?;
    let agent_row = agent_list["shares"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == share_id)
        .expect("agent share_artifact list includes pending share");
    assert_eq!(agent_row["state"], "submitted_pending");
    assert_eq!(agent_row["url"], "");

    // Server kill-switch OFF returns 404 on `GET /{id}`: MUST fail closed and preserve `submitted_pending`!
    srv.state.lock().get_kill_switch_404 = true;
    assert!(
        wf(&core, &tid, "share_refresh", json!({ "id": share_id }))
            .await
            .is_err()
    );
    assert_eq!(
        get_share(&core.state.store.lock(), &share_id)?
            .unwrap()
            .state,
        ShareState::SubmittedPending
    );
    assert_eq!(user_version(&core)?, 13);
    srv.state.lock().get_kill_switch_404 = false;

    let remote_id = get_share(&core.state.store.lock(), &share_id)?
        .unwrap()
        .remote_id
        .unwrap();
    core.state.agent.shutdown();

    // Restart preserves `submitted_pending` + `user_version == 13`.
    let core2 = make_core(root.path(), vec![make_provider(&srv)])?;
    sign_in_account(&core2, "acme", &make_jwt("https://api.acme.example", "u1")).await?;
    recover_pending_revokes(&core2).await?;
    assert_eq!(
        get_share(&core2.state.store.lock(), &share_id)?
            .unwrap()
            .state,
        ShareState::SubmittedPending
    );
    assert_eq!(user_version(&core2)?, 13);

    // Cross-account owner binding: `u2` CANNOT refresh or revoke `u1`'s share!
    sign_in_account(&core2, "acme", &make_jwt("https://api.acme.example", "u2")).await?;
    assert!(
        wf(&core2, &tid, "share_refresh", json!({ "id": share_id }))
            .await
            .is_err()
    );

    // Switch back to `u1` -> `published`, kill-switch 404 preserves `active`, `paused_under_review`, `taken_down_legal`!
    sign_in_account(&core2, "acme", &make_jwt("https://api.acme.example", "u1")).await?;
    let live_url = format!("{}/s/{remote_id}", srv.view_origin);
    srv.state.lock().shares.insert(
        remote_id.clone(),
        ("published".into(), Some(live_url.clone())),
    );
    let r_pub = wf(&core2, &tid, "share_refresh", json!({ "id": share_id })).await?;
    assert_eq!(r_pub["share"]["state"], "active");
    assert_eq!(r_pub["share"]["url"], live_url);
    assert_eq!(user_version(&core2)?, 5);

    srv.state.lock().get_kill_switch_404 = true;
    assert!(
        wf(&core2, &tid, "share_refresh", json!({ "id": share_id }))
            .await
            .is_err()
    );
    assert_eq!(
        get_share(&core2.state.store.lock(), &share_id)?
            .unwrap()
            .state,
        ShareState::Active
    );
    assert_eq!(user_version(&core2)?, 5);
    srv.state.lock().get_kill_switch_404 = false;

    srv.state
        .lock()
        .shares
        .insert(remote_id.clone(), ("paused_under_review".into(), None));
    let r_pause = wf(&core2, &tid, "share_refresh", json!({ "id": share_id })).await?;
    assert_eq!(r_pause["share"]["state"], "submitted_pending");
    assert_eq!(r_pause["share"]["moderationState"], "under_review");
    assert_eq!(r_pause["share"]["url"], "");
    assert_eq!(user_version(&core2)?, 13);

    srv.state
        .lock()
        .shares
        .insert(remote_id, ("taken_down_legal".into(), None));
    let r_down = wf(&core2, &tid, "share_refresh", json!({ "id": share_id })).await?;
    assert_eq!(r_down["share"]["state"], "revoked");
    assert_eq!(r_down["share"]["moderationState"], "unavailable");
    assert_eq!(
        r_down["share"]["statusMessage"],
        "This link is unavailable."
    );
    assert!(!r_down.to_string().contains("legal"));
    assert!(r_down["share"]["revokeNote"].is_null());
    assert_eq!(user_version(&core2)?, 2);

    // Explicit `404 {"error":{"code":"share_not_found"}}` settles cleanly to `unavailable`!
    std::fs::write(ws.path().join("gone.md"), "# Gone\n")?;
    srv.state.lock().commit_mode = CommitMode::SyncPublished;
    let p_gone = wf(
        &core2,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "gone.md" }),
    )
    .await?;
    let c_gone = wf(
        &core2,
        &tid,
        "share_create",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "gone.md", "confirmationDigest": p_gone["confirmationDigest"] }),
    )
    .await?;
    let gone_id = c_gone["share"]["id"].as_str().unwrap().to_owned();
    let gone_rid = get_share(&core2.state.store.lock(), &gone_id)?
        .unwrap()
        .remote_id
        .unwrap();
    srv.state.lock().shares.remove(&gone_rid);
    let r_gone = wf(&core2, &tid, "share_refresh", json!({ "id": gone_id })).await?;
    assert_eq!(r_gone["share"]["state"], "revoked");
    assert_eq!(r_gone["share"]["moderationState"], "unavailable");
    assert_eq!(
        r_gone["share"]["statusMessage"],
        "This link is unavailable."
    );
    assert_eq!(user_version(&core2)?, 2);

    // Sync 422 rejection never echoes remote internal message.
    std::fs::write(ws.path().join("blocked.md"), "test")?;
    srv.state.lock().commit_mode = CommitMode::Reject(
        StatusCode::UNPROCESSABLE_ENTITY,
        "content_blocked",
        "INTERNAL_SENSITIVE_RULE_XYZ",
    );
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
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "blocked.md", "confirmationDigest": p_blk["confirmationDigest"] }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.to_string(), "This link is unavailable.");
    assert!(!err.to_string().contains("INTERNAL_SENSITIVE_RULE_XYZ"));
    assert_eq!(user_version(&core2)?, 2);
    Ok(())
}

/// A user reads these as they are, so none holds a path, an ID or the service's own words,
/// and none says that there is no link once there may be one.
#[tokio::test(flavor = "multi_thread")]
async fn failures_are_told_in_plain_words() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    let core = make_core(root.path(), vec![make_provider(&srv)])?;
    let tid = create_thread(&core, "Plain words", ws.path())?;
    sign_in_account(&core, "acme", &make_jwt("https://api.acme.example", "u1")).await?;
    let target =
        |file: &str| json!({ "provider": "acme-public", "targetKind": "file", "targetRef": file });

    std::fs::File::create(ws.path().join("large.md"))?.set_len(50_000_001)?;
    std::fs::write(ws.path().join("tool.zip"), b"PK\x03\x04 not text")?;
    std::fs::create_dir(ws.path().join("folder.md"))?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(ws.path().join("large.md"), ws.path().join("linked.md"))?;
    let unreadable = [
        (
            "gone.md",
            "This file can’t be found. It may have been moved or deleted.",
        ),
        (
            "large.md",
            "This is too large to share. The limit is 50 MB.",
        ),
        ("tool.zip", "Public links don’t support this type of file."),
        ("folder.md", "This file can’t be read."),
        #[cfg(unix)]
        (
            "linked.md",
            "This path includes a symbolic link. Share the original file instead.",
        ),
    ];
    for (file, says) in unreadable {
        let error = wf(&core, &tid, "share_preview", target(file)).await;
        assert_eq!(format!("{:#}", error.unwrap_err()), says, "{file}");
    }
    std::fs::File::create(ws.path().join("medium.md"))?.set_len(3_000_000)?;
    let limits = [
        (32_000, "32 KB"),
        (75_500, "75.5 KB"),
        (2_500_000, "2.5 MB"),
    ];
    for (max_bytes, limit) in limits {
        srv.state.lock().max_bytes = max_bytes;
        let error = wf(&core, &tid, "share_preview", target("medium.md")).await;
        assert_eq!(
            format!("{:#}", error.unwrap_err()),
            format!("This is too large to share. The limit is {limit}.")
        );
    }
    srv.state.lock().max_bytes = 50_000_000;
    let gone = json!({ "provider": "acme-public", "targetKind": "brief", "targetRef": "gone" });
    let error = wf(&core, &tid, "share_preview", gone).await.unwrap_err();
    assert_eq!(format!("{error:#}"), "This item is no longer available.");
    let error = wf(&core, &tid, "share_refresh", json!({ "id": "gone" }))
        .await
        .unwrap_err();
    assert_eq!(format!("{error:#}"), "This link is no longer available.");
    let elsewhere = create_thread(&core, "Folder gone", &ws.path().join("gone"))?;
    let error = wf(&core, &elsewhere, "share_preview", target("rota.md")).await;
    assert_eq!(
        format!("{:#}", error.unwrap_err()),
        "This thread’s folder can’t be found. It may have been moved or deleted."
    );
    let nowhere = target(&ws.path().join("gone/rota.md").to_string_lossy());
    let error = wf(&core, "", "share_preview", nowhere).await.unwrap_err();
    assert_eq!(
        format!("{error:#}"),
        "This file can’t be found. It may have been moved or deleted."
    );

    let failures = [
        (None, 500),
        (None, 502),
        (None, 504),
        (Some(StatusCode::BAD_GATEWAY), 200),
    ];
    for (n, (put, commit)) in failures.into_iter().enumerate() {
        let file = format!("rota-{n}.md");
        std::fs::write(ws.path().join(&file), format!("# Lunch rota {n}\n"))?;
        let mut input = target(&file);
        input["confirmationDigest"] =
            wf(&core, &tid, "share_preview", input.clone()).await?["confirmationDigest"].clone();
        {
            let mut state = srv.state.lock();
            state.fail_put_status = put;
            state.commit_mode =
                CommitMode::Reject(StatusCode::from_u16(commit)?, "upstream", "INTERNAL_XYZ");
        }
        let error = wf(&core, &tid, "share_create", input).await.unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            "Couldn’t confirm that the link was created. You can try again once it’s revoked.",
            "PUT {put:?}, commit {commit}"
        );
    }
    Ok(())
}

async fn publish_live(core: &Core, tid: &str, file: &str) -> Result<Value> {
    let mut input = json!({ "provider": "acme-public", "targetKind": "file", "targetRef": file });
    input["confirmationDigest"] =
        wf(core, tid, "share_preview", input.clone()).await?["confirmationDigest"].clone();
    Ok(wf(core, tid, "share_create", input).await?["share"].take())
}

/// Waits for the computer to do by itself what `is_done` looks for in the list of links.
async fn listed(core: &Core, tid: &str, is_done: impl Fn(&Value) -> bool) -> Result<Value> {
    let input = json!({ "publicSnapshots": true, "includeRevoked": true });
    for _ in 0..500 {
        let share = wf(core, tid, "share_list", input.clone()).await?["shares"][0].take();
        if is_done(&share) {
            return Ok(share);
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    anyhow::bail!("the link did not get there in time")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_revoke_that_needs_another_account_says_so_until_that_account_is_back() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("rota.md"), "# Lunch rota\n")?;
    let window = Arc::new(Heard::default());
    let core = make_core_telling(root.path(), vec![make_provider(&srv)], window.clone())?;
    let tid = create_thread(&core, "Two accounts", ws.path())?;
    let [creator, other] = ["u1", "u2"].map(|sub| make_jwt("https://api.acme.example", sub));
    sign_in_account(&core, "acme", &creator).await?;
    let live = publish_live(&core, &tid, "rota.md").await?;
    assert_eq!(live["state"], "active");
    assert_eq!(live.get("revokeError"), None);
    let id = json!({ "id": live["id"] });

    let told = "Sign in with the account that created this link.";
    sign_in_account(&core, "acme", &other).await?;
    let error = wf(&core, &tid, "share_refresh", id.clone()).await;
    assert_eq!(format!("{:#}", error.unwrap_err()), told);
    let stalled = wf(&core, &tid, "share_revoke", id.clone()).await?["share"].take();
    assert_eq!(stalled["state"], "pending_revoke");
    assert_eq!(stalled["revokeError"], told);
    // Deleting the history revokes every link first, and stops for the same reason.
    let error = revoke_all_shares(&core).await.unwrap_err();
    assert_eq!(
        format!("{error:#}"),
        format!("Failed to revoke 1 shared artifact(s): {told}")
    );
    // Signed out, "Sign in" alone would let them pick the wrong account again.
    let _ = core.state.sign_ins.get("acme")?.sign_out().await;
    let stalled = wf(&core, &tid, "share_revoke", id.clone()).await?["share"].take();
    assert_eq!(stalled["revokeError"], told);
    assert_eq!(listed(&core, &tid, |_| true).await?["revokeError"], told);
    assert_eq!(srv.state.lock().delete_hits, 0);

    // With the right account back, a service that is down is not for the user to put right.
    srv.state.lock().fail_revoke_status = Some(StatusCode::SERVICE_UNAVAILABLE);
    let heard = window.0.load(Ordering::SeqCst);
    sign_in_account(&core, "acme", &creator).await?;
    let retrying = listed(&core, &tid, |share| {
        share.get("revokeError").is_none() && window.0.load(Ordering::SeqCst) > heard
    })
    .await?;
    assert_eq!(retrying["state"], "pending_revoke");
    sign_in_account(&core, "acme", &other).await?;
    listed(&core, &tid, |share| share["revokeError"] == told).await?;

    // Signing back in is all the user has to do.
    srv.state.lock().fail_revoke_status = None;
    sign_in_account(&core, "acme", &creator).await?;
    let revoked = listed(&core, &tid, |share| share["state"] == "revoked").await?;
    assert_eq!(revoked.get("revokeError"), None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_revoke_says_each_reason_that_trying_again_does_not_get_past() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("rota.md"), "# Lunch rota\n")?;
    std::fs::write(ws.path().join("menu.md"), "# Menu\n")?;
    let core = make_core(root.path(), vec![make_provider(&srv)])?;
    let tid = create_thread(&core, "Reasons", ws.path())?;
    let creator = make_jwt("https://api.acme.example", "u1");
    sign_in_account(&core, "acme", &creator).await?;
    let id = json!({ "id": publish_live(&core, &tid, "rota.md").await?["id"] });
    let told = "Sign in with the account that created this link.";

    // A sign-in that can't be renewed now is told from one that is over.
    let now = std::time::Duration::ZERO;
    let soon = std::time::Duration::from_secs(5);
    let session = core.state.sign_ins.get("acme")?;
    session.set_refresh_timing(soon, soon, [now, now]);
    for (renewal, says) in [
        (
            "!503",
            "Couldn’t reach the sharing service. Check your connection and try again.",
        ),
        ("!400", told),
    ] {
        sign_in_account_tokens(&core, "acme", vec![creator.clone(), renewal.into()]).await?;
        let error = wf(&core, &tid, "share_refresh", id.clone())
            .await
            .unwrap_err();
        assert_eq!(format!("{error:#}"), says, "{renewal}");
    }
    sign_in_account(&core, "acme", &creator).await?;

    let set_record = |sql: &str| core.state.store.lock().conn.execute(sql, []).map(|_| ());
    // The first answer can be that of a try that began before the change, so ask again.
    let waits_for = async |says: &str| -> Result<()> {
        for _ in 0..50 {
            let share = wf(&core, &tid, "share_revoke", id.clone()).await?["share"].take();
            assert_eq!(share["state"], "pending_revoke");
            if share["revokeError"] == says {
                return Ok(());
            }
        }
        anyhow::bail!("the revoke never said: {says}")
    };
    srv.state.lock().fail_revoke_status = Some(StatusCode::FORBIDDEN);
    waits_for("Public links aren’t available for your account.").await?;
    srv.state.lock().fail_revoke_status = None;
    srv.state.lock().required_bearer = Some("another".into());
    waits_for(told).await?;
    set_record("UPDATE share_provider_state SET body = '{'")?;
    let says = "This computer can’t read its record of public links, so it can’t create, check or revoke one.";
    waits_for(says).await?;
    // Nothing was uploaded, so nothing is left to revoke.
    srv.state.lock().required_bearer = None;
    let error = publish_live(&core, &tid, "menu.md").await.unwrap_err();
    assert_eq!(format!("{error:#}"), says);
    let menu = listed(&core, &tid, |share| share["title"] == "menu.md").await?;
    assert_eq!(
        (&menu["state"], menu.get("revokeError")),
        (&json!("revoked"), None)
    );
    set_record("DELETE FROM share_provider_state")?;
    waits_for(
        "This computer has no record of who created this link, so it can’t check or revoke it.",
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn pre_commit_revoke_by_source_pre_auth_crash_fence_and_p2_hardening() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("pic.png"), minimal_1x1_png())?;
    std::fs::write(ws.path().join("doc.md"), "# Doc\n\n![pic](pic.png)\n")?;
    let prov = make_provider(&srv);
    let core = make_core(root.path(), vec![prov.clone()])?;
    let tid = create_thread(&core, "PreCommit & P2s", ws.path())?;
    sign_in_account(&core, "acme", &make_jwt("https://api.acme.example", "u1")).await?;

    // 0. Crash before `pre_auth` (`remote_id: None`, no ledger entry): `revoke` fences cleanly
    //    with 0 remote hits and blocks any late publisher for that `share_id`!
    prov.revoke(
        &core,
        ShareRevoke {
            share_id: "crashed-before-pre-auth".into(),
            remote_id: None,
            source_key: "src".into(),
            revoked_at_ms: 2000,
            workspace_path: None,
        },
    )
    .await?;
    assert_eq!(srv.state.lock().revoke_by_source_hits, 0);
    assert!(
        prov.publish_checked(
            &core,
            ShareUpload {
                share_id: "crashed-before-pre-auth".into(),
                remote_id: None,
                source_key: "src".into(),
                target_kind: ShareTargetKind::File,
                title: "T".into(),
                filename: "doc.md".into(),
                content_type: "text/markdown".into(),
                bytes: b"# hi".to_vec(),
                sha256: hex::encode(Sha256::digest(b"# hi")),
                audience_kind: ShareAudienceKind::AnyoneWithLink,
                audience_emails: vec![],
                live_sync: false,
                revision: 1,
                upload_started_at_ms: 1000,
                workspace_path: None,
                images: vec![],
                image_slots: vec![],
                had_images: false,
                expected_account_binding: None,
            },
        )
        .await
        .is_err()
    );
    assert_eq!(srv.state.lock().upload_grant_hits, 0);

    // 1. PUT fails 503 after `upload-grant` recorded `(shareId, grantId)` -> revoke uses `/revoke-by-source` with both IDs!
    srv.state.lock().fail_put_status = Some(StatusCode::SERVICE_UNAVAILABLE);
    srv.state.lock().fail_revoke_status = Some(StatusCode::NOT_FOUND);
    let p = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "doc.md" }),
    )
    .await?;
    assert!(
        wf(
            &core,
            &tid,
            "share_create",
            json!({ "provider": "acme-public", "targetKind": "file", "targetRef": "doc.md", "confirmationDigest": p["confirmationDigest"] }),
        )
        .await
        .is_err()
    );
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    // The window tells it from a private link by its moderation state.
    let list = wf(
        &core,
        &tid,
        "share_list",
        json!({ "publicSnapshots": true }),
    )
    .await?;
    assert_eq!(list["shares"][0]["state"], "pending_revoke");
    assert_eq!(list["shares"][0]["moderationState"], "scanning");
    // `POST /revoke-by-source` returning 404 or 503 MUST keep the row `pending_revoke` for retry!
    for fail in [StatusCode::NOT_FOUND, StatusCode::SERVICE_UNAVAILABLE] {
        srv.state.lock().fail_revoke_status = Some(fail);
        assert!(revoke_all_shares(&core).await.is_err());
        assert_eq!(user_version(&core)?, 5);
    }
    srv.state.lock().fail_revoke_status = None;
    revoke_all_shares(&core).await?;
    assert!(srv.state.lock().revoke_by_source_hits >= 3);
    let body = srv
        .state
        .lock()
        .last_revoke_body
        .clone()
        .expect("revoke-by-source body");
    assert_eq!(body["producer"], "river_pilot");
    assert!(body["shareId"].as_str().is_some_and(|s| s.len() == 64));
    assert!(body["grantId"].as_str().is_some());
    assert_eq!(user_version(&core)?, 2);

    // 2. P2 #3: unknown provider + omitted `audience_kind` defaults to `human_only == true`!
    let (_, human_only, _, _) = prepare_share_approval(
        &core,
        &tid,
        json!({
            "op": "publish",
            "provider": "nonexistent-provider",
            "target_kind": "file",
            "target_ref": "doc.md",
        }),
    )
    .await;
    assert!(
        human_only,
        "unknown provider with omitted audience must default human_only=true"
    );

    // 3. P2 #1: `share_preview` with explicit `images: { include: [], leaveOut: [...] }`
    //    must NOT emit `"Update River Pilot to include it."` in `leftOut`!
    struct ImgProv;
    impl ShareProvider for ImgProv {
        fn id(&self) -> &str {
            "img-p2"
        }
        fn label(&self) -> &str {
            "Img P2"
        }
        fn default_audience_kind(&self) -> ShareAudienceKind {
            ShareAudienceKind::Org
        }
        fn supports_audience(&self, k: ShareAudienceKind) -> bool {
            k == ShareAudienceKind::Org
        }
        fn audience_label(&self, _: ShareAudienceKind, _: &[String]) -> String {
            "Team".into()
        }
        fn capabilities(&self) -> crate::artifact_shares::ShareCapabilities {
            crate::artifact_shares::ShareCapabilities {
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
        fn status<'a>(
            &'a self,
            _: &'a Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, crate::artifact_shares::ShareProviderStatus>
        {
            Box::pin(async { crate::artifact_shares::ShareProviderStatus::Ready })
        }
        fn publish<'a>(
            &'a self,
            _: &'a Core,
            _: ShareUpload,
        ) -> river_pilot_harness::tools::BoxFuture<
            'a,
            Result<crate::artifact_shares::ShareRemoteResult>,
        > {
            Box::pin(async { anyhow::bail!("unused") })
        }
        fn update<'a>(
            &'a self,
            _: &'a Core,
            _: ShareUpload,
        ) -> river_pilot_harness::tools::BoxFuture<
            'a,
            Result<crate::artifact_shares::ShareRemoteResult>,
        > {
            Box::pin(async { anyhow::bail!("unused") })
        }
        fn revoke<'a>(
            &'a self,
            _: &'a Core,
            _: ShareRevoke,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }
    core.state
        .shares
        .set_test_providers(vec![Arc::new(ImgProv)]);
    let p_img = wf(
        &core,
        &tid,
        "share_preview",
        json!({ "provider": "img-p2", "targetKind": "file", "targetRef": "doc.md", "images": true }),
    )
    .await?;
    let pic_sha = p_img["images"][0]["sha256"].as_str().unwrap().to_owned();
    let p_excl = wf(
        &core,
        &tid,
        "share_preview",
        json!({
            "provider": "img-p2", "targetKind": "file", "targetRef": "doc.md",
            "images": { "include": [], "leaveOut": [pic_sha] },
        }),
    )
    .await?;
    assert!(
        p_excl["leftOut"].as_array().unwrap().is_empty(),
        "explicitly excluded image must not be flagged with Update River Pilot: {:?}",
        p_excl["leftOut"]
    );

    // 4. P2 #4: `Action::Stop` (`resolve_all(..., false)`) eagerly clears `share_digests`!
    let prov2 = make_provider(&srv);
    srv.state.lock().fail_put_status = None;
    core.state.shares.set_test_providers(vec![prov2]);
    let args = json!({
        "op": "publish", "provider": "acme-public",
        "target_kind": "file", "target_ref": "doc.md", "audience_kind": "anyone_with_link",
    });
    let req_id = "stop-clear-1";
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
                        call_id: "c1".into(),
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
    assert!(
        core.state.agent.is_human_only_approval(&item_id),
        "timed out waiting for pending public-share approval"
    );
    // Pre-existing BYO provider using a bundled preset's `<id>-public` ID stays loaded
    // and is NOT hijacked by `preset_providers()`; creating a NEW BYO entry with that ID fails.
    {
        let root_byo = tempfile::tempdir()?;
        let cfg_path = root_byo.path().join("config.toml");
        let preset_pub_id = provider::presets()
            .iter()
            .find_map(Preset::public_share_provider_id)
            .expect("bundled preset public share id");
        assert!(crate::share_byo::ensure_not_reserved(&preset_pub_id).is_err());
        let sp_path = crate::share_byo::ShareProvidersFile::path_beside(&cfg_path);
        crate::private_file::write(
            &sp_path,
            format!(
                "[[providers]]\nkind = \"http\"\nid = \"{preset_pub_id}\"\nlabel = \"Legacy BYO\"\nurl = \"https://legacy.example/shares\"\n"
            )
            .as_bytes(),
            "test share providers",
        )?;
        let byo_core = Core::new(
            Arc::new(AppState::new(
                Install {
                    root: root_byo.path().to_path_buf(),
                    resource_dir: root_byo.path().to_path_buf(),
                    system_config_dir: root_byo.path().to_path_buf(),
                    version: "test".into(),
                },
                Store::open(root_byo.path())?,
                Config::default(),
                None,
            )?),
            Arc::new(Silent),
            Arc::new(NoopPlatform),
        );
        byo_core
            .state
            .shares
            .byo
            .set_test_storage(cfg_path, byo_core.state.api_keys.secrets());
        let loaded = crate::artifact_shares::providers(&byo_core);
        let matching: Vec<_> = loaded.iter().filter(|p| p.id() == preset_pub_id).collect();
        assert_eq!(matching.len(), 1);
        assert_eq!(matching[0].label(), "Legacy BYO");

        // 1) Pre-`pre_auth` first-publish crash of `PublicShareProvider` (where `share_create_workflow`
        //    atomically seeded `share_provider_state` alongside `pending_publish`) MUST NOT suppress
        //    real `providers(&core)` registration and MUST settle cleanly to `revoked` (`user_version == 2`)!
        let root_crash = tempfile::tempdir()?;
        let crash_cfg = root_crash.path().join("config.toml");
        let crash_core = Core::new(
            Arc::new(AppState::new(
                Install {
                    root: root_crash.path().to_path_buf(),
                    resource_dir: root_crash.path().to_path_buf(),
                    system_config_dir: root_crash.path().to_path_buf(),
                    version: "test".into(),
                },
                Store::open(root_crash.path())?,
                Config::default(),
                None,
            )?),
            Arc::new(Silent),
            Arc::new(NoopPlatform),
        );
        crash_core
            .state
            .shares
            .byo
            .set_test_storage(crash_cfg, crash_core.state.api_keys.secrets());
        let crash_tid = create_thread(&crash_core, "Clean Crash", ws.path())?;
        {
            let store = crash_core.state.store.lock();
            store.conn.execute(
                "INSERT INTO artifact_shares(
                    id, host, thread_id, provider, source_key, target_kind, target_ref,
                    canonical_path, resolution_cwd, title, remote_id, url, audience_kind,
                    audience_label, audience_json, live_sync, revision, sha256, state,
                    revoked_at_ms, revoke_generation, upload_in_flight, audience_change_in_flight,
                    updated_at, upload_uncertain, confirmed_paths, images_json, moderation_state
                ) VALUES(
                    'crash-pre-auth-real', '', ?1, ?2, 'src-crash', 'file', 'doc.md',
                    '', '', 'Doc', NULL, '', 'anyone_with_link',
                    'Anyone with the link', '[]', 0, 1, 'abc', 'pending_publish',
                    NULL, 0, 1, 0,
                    '2026-01-01T00:00:00Z', 1, '[]', '', ''
                )",
                rusqlite::params![crash_tid, preset_pub_id],
            )?;
            store.conn.execute(
                "INSERT OR IGNORE INTO share_provider_state(provider, body) VALUES(?1, '{\"version\":1,\"shares\":{}}')",
                [&preset_pub_id],
            )?;
            crate::store::sync_flag_schema_version_conn(&store.conn)?;
        }
        assert_eq!(user_version(&crash_core)?, 5);
        assert!(
            crate::artifact_shares::providers(&crash_core)
                .iter()
                .any(|p| p.id() == preset_pub_id),
            "pre-pre_auth crash row with atomic share_provider_state must not hide preset public provider"
        );
        recover_pending_revokes(&crash_core).await?;
        for _ in 0..100 {
            if get_share(&crash_core.state.store.lock(), "crash-pre-auth-real")?
                .is_some_and(|r| r.state == ShareState::Revoked)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            get_share(&crash_core.state.store.lock(), "crash-pre-auth-real")?
                .unwrap()
                .state,
            ShareState::Revoked
        );
        assert_eq!(user_version(&crash_core)?, 2);

        // 2) Ambiguous lost-response legacy BYO row (`pending_publish`, `remote_id = NULL`, `live_sync = 0`,
        //    `audience_kind = 'anyone_with_link'`, NO `share_provider_state`) with missing `share-providers.toml`
        //    MUST NOT be claimed by preset public provider and MUST stay `pending_revoke` until BYO config returns!
        let root_lost_byo = tempfile::tempdir()?;
        let lost_cfg = root_lost_byo.path().join("config.toml");
        let lost_core = Core::new(
            Arc::new(AppState::new(
                Install {
                    root: root_lost_byo.path().to_path_buf(),
                    resource_dir: root_lost_byo.path().to_path_buf(),
                    system_config_dir: root_lost_byo.path().to_path_buf(),
                    version: "test".into(),
                },
                Store::open(root_lost_byo.path())?,
                Config::default(),
                None,
            )?),
            Arc::new(Silent),
            Arc::new(NoopPlatform),
        );
        lost_core
            .state
            .shares
            .byo
            .set_test_storage(lost_cfg, lost_core.state.api_keys.secrets());
        let lost_tid = create_thread(&lost_core, "Lost BYO Upload", ws.path())?;
        {
            let store = lost_core.state.store.lock();
            store.conn.execute(
                "INSERT INTO artifact_shares(
                    id, host, thread_id, provider, source_key, target_kind, target_ref,
                    canonical_path, resolution_cwd, title, remote_id, url, audience_kind,
                    audience_label, audience_json, live_sync, revision, sha256, state,
                    revoked_at_ms, revoke_generation, upload_in_flight, audience_change_in_flight,
                    updated_at, upload_uncertain, confirmed_paths, images_json, moderation_state
                ) VALUES(
                    'lost-legacy-byo-row', '', ?1, ?2, 'src-byo', 'file', 'doc.md',
                    '', '', 'Doc', NULL, '', 'anyone_with_link',
                    'Anyone with the link', '[]', 0, 1, 'abc', 'pending_publish',
                    NULL, 0, 1, 0,
                    '2026-01-01T00:00:00Z', 1, '[]', '', ''
                )",
                rusqlite::params![lost_tid, preset_pub_id],
            )?;
            crate::store::sync_flag_schema_version_conn(&store.conn)?;
        }
        assert!(
            !crate::artifact_shares::providers(&lost_core)
                .iter()
                .any(|p| p.id() == preset_pub_id),
            "unmarked legacy BYO row must block preset public provider from hijacking revocation"
        );
        recover_pending_revokes(&lost_core).await?;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(
            get_share(&lost_core.state.store.lock(), "lost-legacy-byo-row")?
                .unwrap()
                .state,
            ShareState::PendingRevoke,
            "lost legacy BYO upload must stay pending_revoke instead of being silently dropped"
        );
        assert_eq!(user_version(&lost_core)?, 5);

        // 3) Unrelated broken BYO entry (`byo.failed == true`) MUST NOT block a ledger-identified
        //    preset public provider from remaining registered for revocation & cleanup!
        let broken_sp = crate::share_byo::ShareProvidersFile::path_beside(
            &root_crash.path().join("config.toml"),
        );
        crate::private_file::write(&broken_sp, b"not valid toml = [[\n", "test share providers")?;
        assert!(
            crate::artifact_shares::providers(&crash_core)
                .iter()
                .any(|p| p.id() == preset_pub_id),
            "ledger-identified public provider must stay available for revocation despite unrelated broken BYO config"
        );
        let lost_sp = crate::share_byo::ShareProvidersFile::path_beside(
            &root_lost_byo.path().join("config.toml"),
        );
        crate::private_file::write(&lost_sp, b"not valid toml = [[\n", "test share providers")?;
        assert!(
            !crate::artifact_shares::providers(&lost_core)
                .iter()
                .any(|p| p.id() == preset_pub_id),
            "unmarked provider without ledger must stay suppressed when BYO config is broken"
        );

        // Existing static `AnyoneWithLink` providers (`github-gist`, public BYO) MUST continue
        // approving with empty `answers: {}` (preserving current desktop `Approval.tsx` compatibility)!
        let (_, static_human_only, _, static_req_echo) = prepare_share_approval(
            &crash_core,
            &crash_tid,
            json!({
                "op": "publish",
                "provider": crate::share_github::GIST_PROVIDER_ID,
                "target_kind": "file",
                "target_ref": "doc.md",
            }),
        )
        .await;
        assert!(static_human_only);
        assert!(
            !static_req_echo,
            "static AnyoneWithLink providers must not require confirmationDigest echo in answers"
        );
        let gist_args = json!({
            "op": "publish",
            "provider": crate::share_github::GIST_PROVIDER_ID,
            "target_kind": "file",
            "target_ref": "doc.md",
        });
        let gist_req = "gist-compat-1";
        let gist_item = format!("{crash_tid}:{gist_req}");
        let gist_wait = tokio::spawn({
            let crash_core = crash_core.clone();
            let crash_tid = crash_tid.clone();
            async move {
                crash_core
                    .state
                    .agent
                    .tool_approval(
                        &crash_core,
                        &crash_tid,
                        river_pilot_harness::Approval {
                            id: gist_req.into(),
                            call_id: "gc1".into(),
                            tool: crate::tools::SHARE_ARTIFACT.into(),
                            arguments: gist_args,
                            class: river_pilot_harness::Class::Share,
                        },
                    )
                    .await
            }
        });
        for _ in 0..100 {
            if crash_core.state.agent.is_human_only_approval(&gist_item) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            crash_core.state.agent.is_human_only_approval(&gist_item),
            "timed out waiting for pending gist approval"
        );
        assert!(
            crash_core
                .state
                .agent
                .required_share_digest(&gist_item)
                .is_none()
        );
        dispatch(
            &crash_core,
            Actor::User,
            Action::Approve {
                id: crash_tid,
                request: gist_item,
                allow: true,
                answers: Default::default(),
                for_thread: false,
            },
        )
        .await?;
        assert!(gist_wait.await?);
    }

    // Older desktop window (empty `answers`) MUST be refused; matching `confirmationDigest` succeeds!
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
        .is_err()
    );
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
    dispatch(&core, Actor::User, Action::Stop { id: tid.clone() }).await?;
    assert!(
        core.state
            .agent
            .take_approved_share_digest(
                &tid,
                &crate::artifact_shares::share_approval_args_key(&args)
            )
            .is_none(),
        "Stop must clear pending share_digests"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn revoke_401_while_signed_in_stays_bounded_and_wakes_on_real_sign_in_change() -> Result<()> {
    let (srv, _) = start_mock_server().await?;
    let root = tempfile::tempdir()?;
    let ws = tempfile::tempdir()?;
    std::fs::write(ws.path().join("rota.md"), "# Lunch rota\n")?;
    let core = make_core(root.path(), vec![make_provider(&srv)])?;
    let tid = create_thread(&core, "Bounded 401 Revoke", ws.path())?;
    let creator_v1 = make_jwt_jti("https://api.acme.example", "u1", "v1");
    let creator_v2 = make_jwt_jti("https://api.acme.example", "u1", "v2");
    sign_in_account_tokens(&core, "acme", vec![creator_v1, creator_v2.clone()]).await?;

    let live = publish_live(&core, &tid, "rota.md").await?;
    let share_id = live["id"].as_str().unwrap().to_owned();
    assert_eq!(live["state"], "active");

    // Also park a second `pending_revoke` share whose provider is missing so we prove a parked
    // share cannot cause same-epoch token renewals to bypass backoff via `kick_pending_revokes`.
    {
        let store = core.state.store.lock();
        store.conn.execute(
            "INSERT INTO artifact_shares(
                id, host, thread_id, provider, source_key, target_kind, target_ref,
                canonical_path, resolution_cwd, title, remote_id, url, audience_kind,
                audience_label, audience_json, live_sync, revision, sha256, state,
                revoked_at_ms, revoke_generation, upload_in_flight, audience_change_in_flight,
                updated_at, upload_uncertain, confirmed_paths, images_json, moderation_state
            ) VALUES(
                'parked-missing-share', '', ?1, 'removed-missing-provider', 'src-missing', 'file', 'rota.md',
                '', '', 'Missing Provider Share', 'rem-missing', '', 'anyone_with_link',
                'Anyone with the link', '[]', 0, 1, 'abc', 'pending_revoke',
                1000, 1, 0, 0,
                '2026-01-01T00:00:00Z', 0, '[]', '', ''
            )",
            [&tid],
        )?;
    }
    let parked_outcome =
        crate::artifact_shares::execute_remote_revoke_once(&core, "parked-missing-share").await?;
    assert_eq!(
        parked_outcome,
        crate::artifact_shares::RevokeOutcome::ProviderMissing("removed-missing-provider".into())
    );
    assert!(core.state.shares.is_revoke_parked("parked-missing-share"));

    // Force every revoke attempt to receive HTTP 401 even after token renewal while signed in.
    srv.state.lock().required_bearer = Some("never-matches".into());
    let unauth_before = srv.state.lock().unauthorized_hits;

    let pending = wf(&core, &tid, "share_revoke", json!({ "id": share_id })).await?["share"].take();
    assert_eq!(pending["state"], "pending_revoke");

    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let hits_in_3s = srv.state.lock().unauthorized_hits - unauth_before;
    assert!(
        (2..=10).contains(&hits_in_3s),
        "expected bounded 401 revoke retries over 3s (2..=10), got {hits_in_3s}"
    );
    assert!(
        core.state.shares.is_revoke_parked("parked-missing-share"),
        "same-epoch token renewal must not unpark missing-provider revokes"
    );

    // Wait for attempt #3 (total >= 8 hits) so the worker enters its 5s backoff sleep,
    // then verify a real sign-in epoch change wakes it well before the 5s timer expires.
    for _ in 0..200 {
        if srv.state.lock().unauthorized_hits - unauth_before >= 8 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        srv.state.lock().unauthorized_hits - unauth_before >= 8,
        "revoke worker did not reach 5s backoff stage in time"
    );
    let backoff_entered = tokio::time::Instant::now();
    let creator_v3 = make_jwt_jti("https://api.acme.example", "u1", "v3");
    srv.state.lock().required_bearer = Some(creator_v3.clone());
    sign_in_account(&core, "acme", &creator_v3).await?;
    let mut revoked = None;
    for _ in 0..500 {
        let shares = wf(
            &core,
            &tid,
            "share_list",
            json!({ "publicSnapshots": true, "includeRevoked": true }),
        )
        .await?["shares"]
            .take();
        if let Some(found) = shares
            .as_array()
            .and_then(|arr| arr.iter().find(|s| s["id"] == share_id))
            .filter(|s| s["state"] == "revoked")
        {
            revoked = Some(found.clone());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let revoked = revoked.expect("share did not settle to revoked after sign-in change");
    let wake_elapsed = backoff_entered.elapsed();
    assert_eq!(revoked.get("revokeError"), None);
    assert!(
        wake_elapsed < std::time::Duration::from_secs(4),
        "real sign-in epoch change must wake 5s-backed-off revoke before timer expires (took {wake_elapsed:?})"
    );
    core.state.agent.shutdown();
    Ok(())
}
