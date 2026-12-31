use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::Result;
use river_pilot_net::{
    Close, Endpoint, Options, SecretKey,
    settings::{Connections, Listen, Lookup, Relays},
};
use serde_json::json;
use tokio::time::timeout;

use super::{
    AudienceKind, IrohTeamTransport, RecipientKind, RemoteRoute, SharePermission, ShareTargetKind,
    TEAM_ALPN, TEAM_WIRE_VERSION, TeamProtocol, TeamRequest, TeamResponse, TeamSharingDb,
    UpsertShareInput, iroh_transport::flush_reply_outbox_with, read_frame, rpcs,
    set_external_transport, shared_metrics, try_read_ext_thread, try_send_ext_warp, write_frame,
};
use crate::{
    action::Actor,
    records::ThreadView,
    session::{Request, handle_in},
    session_tests::core_at,
};

const WAIT: Duration = Duration::from_secs(10);

fn create_thread(core: &crate::app::Core, title: &str) -> Result<String> {
    let id = uuid::Uuid::new_v4().to_string();
    let ws_dir = core.state.root.join("worktrees").join(&id);
    std::fs::create_dir_all(&ws_dir)?;
    let ws = crate::model::Workspace {
        cwd: ws_dir.to_string_lossy().into_owned(),
        repository: None,
        branch: None,
        head: None,
        dirty: false,
        remote: None,
        observed_at: "2026-12-19T00:00:00Z".into(),
    };
    Ok(core.state.store.lock().create(&id, title, ws)?.id)
}

fn loopback_connections() -> Connections {
    Connections {
        phones: Some(false),
        relays: Relays::None,
        lookup: Some(Lookup::None),
        listen: Listen::Addresses(vec![Ipv4Addr::LOCALHOST.into()]),
        port: 0,
        port_mapping: Some(false),
    }
}

fn loopback_options(key: SecretKey) -> Options {
    Options::new(loopback_connections(), key)
}

fn ep_addr_str(ep: &Endpoint) -> String {
    SocketAddr::from((Ipv4Addr::LOCALHOST, ep.port())).to_string()
}

struct RawTeamServer {
    handler: Arc<dyn Fn(serde_json::Value) -> serde_json::Value + Send + Sync>,
}

impl river_pilot_net::Protocol for RawTeamServer {
    fn alpn(&self) -> &[u8] {
        TEAM_ALPN
    }
    fn knows(&self, _: &river_pilot_net::EndpointId) -> bool {
        true
    }
    fn pool_for(&self, _: &river_pilot_net::EndpointId) -> river_pilot_net::Pool {
        river_pilot_net::Pool::Team
    }
    fn after_welcome_bidi_streams(&self) -> u32 {
        8
    }
    fn after_welcome_uni_streams(&self) -> u32 {
        0
    }
    fn serve(
        &self,
        conn: river_pilot_net::Unwelcomed,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>> {
        let h = self.handler.clone();
        Box::pin(async move {
            let Ok((mut s, mut r)) = conn.accept_stream().await else {
                return;
            };
            let Ok(first) = read_frame::<_, serde_json::Value>(&mut r).await else {
                return;
            };
            let Ok(w) = conn.welcome("test-client") else {
                return;
            };
            let _ = write_frame(&mut s, &h(first)).await;
            while let Ok((mut tx, mut rx)) = w.connection().accept_bi().await {
                if let Ok(req) = read_frame::<_, serde_json::Value>(&mut rx).await {
                    let _ = write_frame(&mut tx, &h(req)).await;
                }
            }
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn hosted_opt_in_signin_and_signout_toggle_team_iroh_endpoint() -> Result<()> {
    struct ToggleDir {
        root: std::path::PathBuf,
        available: Arc<std::sync::atomic::AtomicBool>,
    }
    impl super::TeamDirectory for ToggleDir {
        fn id(&self) -> &'static str {
            "toggle-signin-test-dir"
        }
        fn label(&self) -> &'static str {
            "Toggle Sign-In Test"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.root && self.available.load(Ordering::SeqCst)
        }
        fn status(&self, core: &crate::app::Core) -> super::DirectorySyncStatus {
            super::DirectorySyncStatus {
                id: self.id().into(),
                label: self.label().into(),
                enabled: core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled,
                available: self.is_available(core),
                last_sync_ms: None,
                share_set_version: 0,
                applied_version: 0,
                last_error: None,
                ..Default::default()
            }
        }
        fn list_peers<'a>(
            &'a self,
            _core: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_shares<'a>(
            &'a self,
            _core: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn sync_now<'a>(
            &'a self,
            core: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<super::DirectorySyncStatus>> {
            let st = self.status(core);
            Box::pin(async move { Ok(st) })
        }
    }
    struct ToggleMod(Arc<ToggleDir>);
    impl crate::modules::ExtensionModule for ToggleMod {
        fn id(&self) -> &'static str {
            "toggle-signin-test-mod"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }

    let _lock = crate::phones::lock_for_test().await;
    crate::phone_endpoint::DIRECT_ONLY.store(true, Ordering::SeqCst);

    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    core.state.config.lock().connections = Some(loopback_connections());
    {
        let mut cfg = core.state.config.lock();
        cfg.team_sharing.hosted_directory_enabled = true;
        cfg.team_sharing.iroh_enabled = None;
    }
    let available = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let _ = crate::modules::register(Arc::new(ToggleMod(Arc::new(ToggleDir {
        root: dir.path().to_path_buf(),
        available: available.clone(),
    }))));

    let mut sign_ins = std::collections::BTreeMap::new();
    let base_spec = crate::oauth::SignInConfig {
        name: "Test Account".into(),
        issuer: "http://127.0.0.1:1/oauth".into(),
        client_id: "test-client-0".into(),
        ..Default::default()
    };
    sign_ins.insert("test-acct".to_string(), base_spec.clone());
    core.state.sign_ins.configure(&sign_ins);

    let sup = tokio::spawn(crate::phones::supervise(core.clone()));
    let start_deadline = tokio::time::Instant::now() + WAIT;
    while !crate::phones::phone_test_owns(&core) {
        assert!(tokio::time::Instant::now() < start_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    crate::phones::configure(&core);
    assert!(!super::team_iroh_wanted(&core));
    assert!(crate::phone_endpoint::dialer_for_team().is_none());

    // Post-startup sign-in transition fires `sign_ins.set_notify`, which asynchronously
    // calls `phones::configure` to start the team Iroh endpoint under default `irohEnabled = None`.
    available.store(true, Ordering::SeqCst);
    let mut signed_in_spec = base_spec.clone();
    signed_in_spec.client_id = "test-client-1".into();
    core.state
        .sign_ins
        .get("test-acct")?
        .reconfigure(signed_in_spec);
    let deadline = tokio::time::Instant::now() + WAIT;
    while crate::phone_endpoint::dialer_for_team().is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "sign-in transition must start team Iroh endpoint under default irohEnabled = None"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Post-startup sign-out / reauth transition tears down the team-only endpoint cleanly.
    available.store(false, Ordering::SeqCst);
    let mut signed_out_spec = base_spec;
    signed_out_spec.client_id = "test-client-2".into();
    core.state
        .sign_ins
        .get("test-acct")?
        .reconfigure(signed_out_spec);
    let off_deadline = tokio::time::Instant::now() + WAIT;
    while crate::phone_endpoint::host_endpoint_status().state != "off" {
        assert!(
            tokio::time::Instant::now() < off_deadline,
            "sign-out transition must tear down team-only Iroh endpoint"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(crate::phone_endpoint::dialer_for_team().is_none());

    super::stop_directory_reconcile_workers_for_root(dir.path());
    sup.abort();
    let _ = sup.await;
    crate::phone_endpoint::reset_for_test();
    Ok(())
}

#[tokio::test]
async fn peer_rpcs_enforce_actor_user_shared_daemon_and_capability_gate() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;

    // `TEAM_SHARING` remains unadvertised while `TEAM_SHARING_PEERS` is advertised (and
    // withheld from shared daemons/clients) so local clients can drive pairing RPCs.
    assert!(!crate::peers::DIAL_CAPABILITIES.contains(&crate::link::TEAM_SHARING));
    assert!(crate::peers::DIAL_CAPABILITIES.contains(&crate::link::TEAM_SHARING_PEERS));
    assert!(crate::link::wire::PEER_ONLY_CAPABILITIES.contains(&crate::link::TEAM_SHARING_PEERS));
    for m in rpcs::PEER_METHODS {
        let req = Request::Backend {
            method: (*m).to_owned(),
            params: json!({}),
        };
        assert_eq!(req.requires(), Some(crate::link::TEAM_SHARING_PEERS));
        let err = handle_in(&core, Actor::Agent("t1".into()), req, None)
            .await
            .expect_err("Actor::Agent must be denied");
        assert!(format!("{err:#}").contains("Only this computer's user"));
    }

    let metrics_resp = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.metrics".into(),
            params: json!({}),
        },
        None,
    )
    .await?;
    assert!(
        metrics_resp["metrics"]
            .as_object()
            .unwrap()
            .values()
            .all(|v| v.is_u64())
    );

    core.state.config.lock().shared_daemon.enabled = true;
    for m in rpcs::PEER_METHODS {
        let err = handle_in(
            &core,
            Actor::User,
            Request::Backend {
                method: (*m).to_owned(),
                params: json!({}),
            },
            None,
        )
        .await
        .expect_err("shared daemon must block");
        assert!(format!("{err:#}").to_ascii_lowercase().contains("shared"));
    }
    Ok(())
}

#[tokio::test]
async fn directory_snapshot_core_reconciliation_and_version_domains() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let t_oss = create_thread(&core, "Local email thread")?;
    let t_org = create_thread(&core, "Org thread")?;
    let t_new = create_thread(&core, "Unsynced email thread")?;
    let now = chrono::Utc::now().timestamp_millis();

    let (s_oss, s_org, s_new) = {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s1 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_oss.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "local@example.com".into(),
            }],
        })?;
        let s2 = db.upsert_share(UpsertShareInput {
            id: Some("coord-org-1".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_org.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
        db.set_applied_version(s2.version)?;
        let s3 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_new.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "bob@example.com".into(),
            }],
        })?;
        (s1, s2, s3)
    };
    let staff = super::ExternalCallerIdentity::hosted_staff(
        SecretKey::generate().public().to_string(),
        "bob@example.com",
        "example.com",
        Some("example.com"),
    );
    let _ = core.state.store.lock().enqueue_request(
        &t_org,
        "remote work".into(),
        vec![],
        vec![],
        crate::delegation::Caller::external_team(&staff, &s_org.id, "ext-1"),
        None,
    )?;

    let applied = super::apply_directory_reconciliation(
        &core,
        10,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_org.clone(),
            revoked_version: 10,
            revoked_at_ms: now,
        }],
    )
    .await?;
    assert!(applied.changed);
    assert_eq!(applied.revoked_share_ids, vec![s_org.id.clone()]);
    assert!(core.state.store.lock().queued(Some(&t_org))?.is_empty());

    let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
    assert!(db.get_share(&s_oss.id)?.is_some());
    assert!(db.get_share(&s_org.id)?.is_none());
    assert!(db.get_share(&s_new.id)?.is_some());
    assert_eq!(db.applied_version()?, 10);
    drop(db);

    // Stale snapshot cannot resurrect a revoked share.
    let _ = super::apply_directory_reconciliation(
        &core,
        5,
        &[super::DirectorySnapshotShare {
            id: s_org.id.clone(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_org.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 5,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share(&s_org.id)?
            .is_none()
    );

    // Decoupled Coordinator versions: local edits advance local share_set_version > 20,
    // yet Coordinator update (v2), narrowing (v3 -> cancels queued work), and revoke (v4) still apply.
    let t_dec = create_thread(&core, "Decoupled version thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        for _ in 0..20 {
            db.upsert_share(UpsertShareInput {
                id: Some(s_oss.id.clone()),
                target_kind: ShareTargetKind::Thread,
                target_id: t_oss.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Emails,
                permission: SharePermission::Read,
                writes_paused: false,
                acl: s_oss.acl.clone(),
            })?;
        }
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        12,
        &[super::DirectorySnapshotShare {
            id: "coord-dec-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_dec.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 2,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    let _ = core.state.store.lock().enqueue_request(
        &t_dec,
        "hosted write".into(),
        vec![],
        vec![],
        crate::delegation::Caller::external_team(&staff, "coord-dec-1", "ext-narrow-1"),
        None,
    )?;
    let _ = super::apply_directory_reconciliation(
        &core,
        13,
        &[super::DirectorySnapshotShare {
            id: "coord-dec-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_dec.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 3,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert!(core.state.store.lock().queued(Some(&t_dec))?.is_empty());
    let rev_dec = super::apply_directory_reconciliation(
        &core,
        14,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_dec.clone(),
            revoked_version: 4,
            revoked_at_ms: now,
        }],
    )
    .await?;
    assert_eq!(rev_dec.revoked_share_ids, vec!["coord-dec-1".to_owned()]);

    // Empty email ACL revokes local access & cancels queued work; offline local revoke
    // is never undone by an unchanged snapshot at the same remote version.
    let t_em = create_thread(&core, "Empty ACL email thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        15,
        &[super::DirectorySnapshotShare {
            id: "coord-em-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_em.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 15,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    let _ = core.state.store.lock().enqueue_request(
        &t_em,
        "email work".into(),
        vec![],
        vec![],
        crate::delegation::Caller::external_team(&staff, "coord-em-1", "ext-em-1"),
        None,
    )?;
    let em_empty = super::apply_directory_reconciliation(
        &core,
        16,
        &[super::DirectorySnapshotShare {
            id: "coord-em-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_em.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 16,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert_eq!(em_empty.revoked_share_ids, vec!["coord-em-1".to_owned()]);
    assert!(core.state.store.lock().queued(Some(&t_em))?.is_empty());

    let t_off = create_thread(&core, "Offline revoke thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        17,
        &[super::DirectorySnapshotShare {
            id: "coord-offrev-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_off.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 17,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    let _ = rpcs::revoke_live(&core, "coord-offrev-1").await?;
    let _ = super::apply_directory_reconciliation(
        &core,
        17,
        &[super::DirectorySnapshotShare {
            id: "coord-offrev-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_off.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 17,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share("coord-offrev-1")?
            .is_none()
    );

    // Local `team_share_revocations` tombstones MUST be preserved on every directory removal
    // (explicit revoke, empty email ACL) so formerly shared checkouts stay sandboxed across restarts.
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(
            db.get_revocation(ShareTargetKind::Thread, &t_dec)?
                .is_some()
        );
        assert!(db.get_revocation(ShareTargetKind::Thread, &t_em)?.is_some());
    }

    // Automatic revocation (`on_thread_blocked` -> `revoke_by_target`) records atomic pending revoke
    // + Coordinator tombstone so an unchanged remote snapshot can NEVER resurrect the blocked share!
    let t_blk = create_thread(&core, "Auto-blocked thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        18,
        &[super::DirectorySnapshotShare {
            id: "coord-blk-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_blk.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 18,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    super::on_thread_blocked(&core, &t_blk)?;
    let _ = super::apply_directory_reconciliation(
        &core,
        18,
        &[super::DirectorySnapshotShare {
            id: "coord-blk-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_blk.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 18,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share("coord-blk-1")?
            .is_none(),
        "automatic on_thread_blocked revocation must never be resurrected by unchanged snapshot"
    );

    // Delayed sync completion for an older generation MUST NOT clear a newer pending restriction,
    // AND offline re-sharing after remote revocation at v21 sends expected_version = Some(21) (NOT 20)!
    let t_gen = create_thread(&core, "Generation & re-share thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        20,
        &[super::DirectorySnapshotShare {
            id: "coord-gen-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_gen.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 20,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    let gen1 = {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.set_writes_paused("coord-gen-1", false)?;
        db.directory_pending_state(ShareTargetKind::Thread, &t_gen)?
            .unwrap()
            .pending_gen
    };
    let gen2 = {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.set_writes_paused("coord-gen-1", true)?;
        db.directory_pending_state(ShareTargetKind::Thread, &t_gen)?
            .unwrap()
            .pending_gen
    };
    assert!(gen2 > gen1);
    assert!(
        !TeamSharingDb::open(dir.path(), &core.state.host)?.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_gen,
            gen1,
            Some(&super::DirectoryMutationAck {
                share_id: Some("coord-gen-1".into()),
                version: Some(20),
                revoked_version: None,
            }),
            "pause",
        )?,
        "stale older generation completion must NOT clear newer pending pause"
    );
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .directory_pending_state(ShareTargetKind::Thread, &t_gen)?
            .is_some()
    );
    // Newer remote snapshot (v25 > cur_remote 20) MUST NOT overwrite unacknowledged pending local pause!
    let _ = super::apply_directory_reconciliation(
        &core,
        25,
        &[super::DirectorySnapshotShare {
            id: "coord-gen-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_gen.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 25,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share("coord-gen-1")?
            .unwrap()
            .writes_paused,
        "newer remote snapshot must not overwrite an unacknowledged local pending pause"
    );

    // Identical snapshot (no pending change) MUST be a no-op (`changed == false`) without bumping local version!
    let t_noop = create_thread(&core, "Idempotent snapshot thread")?;
    let noop_snap = vec![super::DirectorySnapshotShare {
        id: "coord-noop-1".into(),
        target_kind: ShareTargetKind::Thread,
        target_id: t_noop.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Org,
        emails: vec![],
        permission: SharePermission::Read,
        writes_paused: false,
        version: 26,
        created_at_ms: now,
        updated_at_ms: now,
    }];
    let first = super::apply_directory_reconciliation(&core, 26, &noop_snap, &[]).await?;
    assert!(first.changed);
    let ver_before = TeamSharingDb::open_if_exists_read_only(dir.path())?
        .unwrap()
        .get_share("coord-noop-1")?
        .unwrap()
        .version;
    let second = super::apply_directory_reconciliation(&core, 26, &noop_snap, &[]).await?;
    assert!(
        !second.changed,
        "identical snapshot must report changed=false"
    );
    assert_eq!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share("coord-noop-1")?
            .unwrap()
            .version,
        ver_before,
        "identical snapshot must not bump local share version"
    );

    // Local-only create -> revoke -> recreate (Coordinator never saw target) MUST NOT invent expected_version=Some(1)!
    let t_local_only = create_thread(&core, "Local-only lifecycle thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_local_only.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let _ = db.revoke_share(&s.id)?;
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_local_only)?
                .is_none(),
            "revoking an unsynced local-only share must not leave a fake remote revoke pending"
        );
        let _ = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_local_only.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let pending = db
            .directory_pending_state(ShareTargetKind::Thread, &t_local_only)?
            .unwrap();
        assert_eq!(
            pending.expected_version, None,
            "recreating a never-synced target must send expected_version=None, never fabricated Some(1)"
        );
    }

    // Legacy/rollback tombstone or `clear_move_entries` MUST NOT be resurrected by an older/unchanged snapshot!
    let t_leg = create_thread(&core, "Legacy revoked thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_leg.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let _ = db.clear_move_entries()?;
        assert!(db.get_share(&s.id)?.is_none());
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        27,
        &[super::DirectorySnapshotShare {
            id: "coord-leg-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_leg.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 27,
            created_at_ms: now - 5_000,
            updated_at_ms: now - 5_000,
        }],
        &[],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share("coord-leg-1")?
            .is_none(),
        "clear_move_entries / legacy tombstone must not be resurrected by older remote snapshot"
    );

    // Remote revokes at v28 (strictly > v25) -> offline local re-share must record pending expected_version = Some(28)!
    let _ = super::apply_directory_reconciliation(
        &core,
        28,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_gen.clone(),
            revoked_version: 28,
            revoked_at_ms: now,
        }],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_gen.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let pending = db
            .directory_pending_state(ShareTargetKind::Thread, &t_gen)?
            .expect("offline re-share must stay pending");
        assert_eq!(
            pending.expected_version,
            Some(28),
            "offline re-share retry must carry observed revocation version 28, not stale remote_version 25"
        );
    }

    // OSS caller `list_grants_for_caller` and `evaluate_share_access` share the exact same
    // version domain (`share_set_version`), even when `applied_version` (100) >> local version!

    // Hosted freshness strictly compares against `applied_version`, NEVER local OSS `share_set_version`.
    let req_ver = TeamSharingDb::open_if_exists_read_only(dir.path())?
        .unwrap()
        .applied_version()?
        + 1;
    let t_fresh = create_thread(&core, "Freshness check thread")?;
    let s_fresh = {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_fresh.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        while db.share_set_version()? <= req_ver {
            db.upsert_share(UpsertShareInput {
                id: Some(s_oss.id.clone()),
                target_kind: ShareTargetKind::Thread,
                target_id: t_oss.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Emails,
                permission: SharePermission::Read,
                writes_paused: false,
                acl: s_oss.acl.clone(),
            })?;
        }
        s
    };
    let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
    assert!(db.share_set_version()? > req_ver);
    let deny = super::evaluate_share_access(
        &core.state.reader.lock(),
        &db,
        &core.state.config.lock().team_sharing,
        super::ShareAccessRequest {
            caller: &staff,
            share_id: &s_fresh.id,
            target_thread_id: &t_fresh,
            mode: super::ExternalAccessMode::Read,
            min_share_set_version: Some(req_ver),
        },
    )?
    .unwrap_err();
    assert!(matches!(
        deny,
        super::AuthDenyReason::StaleShareVersion { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn directory_snapshot_pending_conflicts_and_intersections() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let now = chrono::Utc::now().timestamp_millis();

    // 1. Concurrent local & remote ACL narrowing: remote removal is enforced immediately via
    //    intersection AND `applied_version` MUST NOT advance past the unreconciled pending row!
    let t_conc = create_thread(&core, "Concurrent ACL intersect thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        30,
        &[super::DirectorySnapshotShare {
            id: "coord-conc-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_conc.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec![
                "alice@example.com".into(),
                "bob@example.com".into(),
                "carol@example.com".into(),
            ],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 30,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    let applied_before = TeamSharingDb::open_if_exists_read_only(dir.path())?
        .unwrap()
        .applied_version()?;
    // Locally remove carol (keeping alice + bob), unsynced.
    TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_share(UpsertShareInput {
        id: Some("coord-conc-1".into()),
        target_kind: ShareTargetKind::Thread,
        target_id: t_conc.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Emails,
        permission: SharePermission::Write,
        writes_paused: false,
        acl: vec![
            super::AclRecipient {
                kind: RecipientKind::Email,
                id: "alice@example.com".into(),
            },
            super::AclRecipient {
                kind: RecipientKind::Email,
                id: "bob@example.com".into(),
            },
        ],
    })?;
    let pre_int_gen = TeamSharingDb::open_if_exists_read_only(dir.path())?
        .unwrap()
        .directory_pending_state(ShareTargetKind::Thread, &t_conc)?
        .unwrap()
        .pending_gen;
    // Remotely remove bob (keeping alice + carol) at v31 -> intersection keeps ONLY alice, bumps pending_gen, AND applied_version stays at 30!
    let _ = super::apply_directory_reconciliation(
        &core,
        31,
        &[super::DirectorySnapshotShare {
            id: "coord-conc-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_conc.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "carol@example.com".into()],
            permission: SharePermission::Read,
            writes_paused: true,
            version: 31,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.get_share("coord-conc-1")?.unwrap();
        assert_eq!(s.acl.len(), 1);
        assert_eq!(s.acl[0].id, "alice@example.com");
        assert_eq!(s.permission, SharePermission::Read);
        assert!(s.writes_paused);
        assert_eq!(
            db.applied_version()?,
            applied_before,
            "applied_version must not advance while a pending local mutation diverges from remote"
        );
        // Conflict recovery + delayed ACK guard: pending_gen MUST advance so a delayed pre-intersection
        // ACK (v30/v31 at `pre_int_gen`) cannot clear the reconciled pending mutation!
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_conc)?
            .unwrap();
        assert_eq!(p.expected_version, Some(31));
        assert!(p.pending_gen > pre_int_gen);
        assert!(!db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_conc,
            pre_int_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("coord-conc-1".into()),
                version: Some(30),
                revoked_version: None,
            }),
            "upsert",
        )?);
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_conc)?
                .is_some(),
            "delayed pre-intersection upsert ACK must never clear reconciled pending mutation"
        );
    }

    // 2. Rollback edit AND rollback revocation (simulated pre-3b-2a writer updating or deleting
    //    team_shares without touching directory_share_versions) MUST be detected and preserved!
    let t_rb = create_thread(&core, "Rollback restriction thread")?;
    let t_rb_rev = create_thread(&core, "Rollback revocation thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        32,
        &[
            super::DirectorySnapshotShare {
                id: "coord-rb-1".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_rb.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Write,
                writes_paused: false,
                version: 32,
                created_at_ms: now,
                updated_at_ms: now,
            },
            super::DirectorySnapshotShare {
                id: "coord-rbrev-1".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_rb_rev.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 32,
                created_at_ms: now,
                updated_at_ms: now,
            },
        ],
        &[],
    )
    .await?;
    {
        let raw = rusqlite::Connection::open(super::db_path(dir.path()))?;
        raw.execute(
            "UPDATE team_shares SET writes_paused=1, version=version+1 WHERE id='coord-rb-1'",
            [],
        )?;
        // Simulate pre-3b-2a binary revoking a previously synced share (deletes row & writes local tombstone > synced_local_version).
        let next_v: i64 = raw.query_row(
            "SELECT CAST(value AS INTEGER)+1 FROM team_meta WHERE key='share_set_version'",
            [],
            |r| r.get(0),
        )?;
        raw.execute("DELETE FROM team_shares WHERE id='coord-rbrev-1'", [])?;
        raw.execute(
            "INSERT OR REPLACE INTO team_share_revocations(target_kind,target_id,revoked_version,revoked_at_ms) VALUES('thread',?1,?2,?3)",
            rusqlite::params![&t_rb_rev, next_v, now],
        )?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        33,
        &[
            super::DirectorySnapshotShare {
                id: "coord-rb-1".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_rb.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Write,
                writes_paused: false,
                version: 33,
                created_at_ms: now,
                updated_at_ms: now,
            },
            super::DirectorySnapshotShare {
                id: "coord-rbrev-1".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_rb_rev.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 33,
                created_at_ms: now,
                updated_at_ms: now,
            },
        ],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(
            db.get_share("coord-rb-1")?.unwrap().writes_paused,
            "pause written during rollback to pre-3b-2a binary must be preserved across newer remote snapshot"
        );
        assert!(
            db.get_share("coord-rbrev-1")?.is_none(),
            "revocation written during rollback to pre-3b-2a binary must NEVER be resurrected by newer snapshot"
        );
        let p_rev = db
            .directory_pending_state(ShareTargetKind::Thread, &t_rb_rev)?
            .expect("rollback revocation must queue pending Coordinator revoke");
        assert_eq!(p_rev.pending_kind, "revoke");
    }

    // 3. Remote re-share (v35) after remote revocation (v34) orders strictly by Coordinator version
    //    (even when remote re-share's updated_at_ms < local wall clock)!
    let t_reshare = create_thread(&core, "Remote re-share ordering thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        34,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_reshare.clone(),
            revoked_version: 34,
            revoked_at_ms: now - 10_000,
        }],
    )
    .await?;
    let _ = super::apply_directory_reconciliation(
        &core,
        35,
        &[super::DirectorySnapshotShare {
            id: "coord-reshare-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_reshare.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 35,
            created_at_ms: now - 9_000,
            updated_at_ms: now - 9_000,
        }],
        &[],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share("coord-reshare-1")?
            .is_some(),
        "remote re-share with version > revoked_remote_version must apply regardless of local wall clock"
    );

    // 4. Revoking during an in-flight create (`ever_published = 1`) MUST retain pending revoke,
    //    AND syncing only a Pause after an unsynced ACL narrowing MUST NOT clear pending Upsert!
    let t_inflight = create_thread(&core, "In-flight create revoke thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_inflight.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
        let gen_inflight = db
            .directory_pending_state(ShareTargetKind::Thread, &t_inflight)?
            .unwrap()
            .pending_gen;
        assert!(db.claim_directory_publish(ShareTargetKind::Thread, &t_inflight, gen_inflight)?);
        let _ = db.revoke_share(&s.id)?;
        // Stale generation claim after revoke MUST fail cleanly.
        assert!(!db.claim_directory_publish(ShareTargetKind::Thread, &t_inflight, gen_inflight)?);
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_inflight)?
            .expect("revoking while create is in flight must keep pending Coordinator revoke");
        assert_eq!(p.pending_kind, "revoke");
        assert!(
            p.remote_share_id.is_empty(),
            "in-flight create without ACK must not fabricate local UUID as server share_id"
        );
    }
    let t_pause_acl = create_thread(&core, "Pause does not clear pending ACL thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_pause_acl.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "bob@example.com".into(),
            }],
        })?;
        let _ = db.set_writes_paused(&s.id, true)?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_pause_acl)?
            .unwrap();
        assert_eq!(
            p.pending_kind, "upsert",
            "pausing an unsynced ACL edit must preserve pending_kind=upsert so Pause cannot clear it"
        );
    }

    // 5. ACK-to-snapshot round trip: acknowledging an Upsert at v50 with server ID `srv-50`
    //    MUST NOT cause the v50 snapshot to be skipped — snapshot replaces local UUID with `srv-50`
    //    and applies remote policy!
    let t_ack = create_thread(&core, "ACK to snapshot roundtrip thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
        let ack_gen = db
            .directory_pending_state(ShareTargetKind::Thread, &t_ack)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_ack,
            ack_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-50".into()),
                version: Some(50),
                revoked_version: None,
            }),
            "upsert",
        )?);
        assert_ne!(s.id, "srv-50");
    }
    let applied_50 = super::apply_directory_reconciliation(
        &core,
        50,
        &[super::DirectorySnapshotShare {
            id: "srv-50".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: true,
            version: 50,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert!(applied_50.changed);
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db
            .get_share("srv-50")?
            .expect("snapshot must adopt server ID srv-50");
        assert_eq!(s.permission, SharePermission::Read);
        assert!(s.writes_paused);
    }

    // 6. Cross-audience pending divergence (Org vs cross-domain Emails) MUST fail closed!
    let t_xaud = create_thread(&core, "Cross audience fail closed thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        51,
        &[super::DirectorySnapshotShare {
            id: "srv-51".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_xaud.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["bob@other.example".into()],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 51,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    // Local switches Emails(bob@other.example) -> Org (unsynced); remote snapshot still says Emails(bob@other.example) at v52.
    TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_share(UpsertShareInput {
        id: Some("srv-51".into()),
        target_kind: ShareTargetKind::Thread,
        target_id: t_xaud.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Org,
        permission: SharePermission::Read,
        writes_paused: false,
        acl: vec![],
    })?;
    let _ = super::apply_directory_reconciliation(
        &core,
        52,
        &[super::DirectorySnapshotShare {
            id: "srv-51".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_xaud.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["bob@other.example".into()],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 52,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(
            db.get_share_by_target(ShareTargetKind::Thread, &t_xaud)?
                .is_none(),
            "Org vs Emails pending divergence must fail closed rather than restoring cross-domain email access"
        );
        // Must promote pending mutation to `revoke` targeting `srv-51` so sync converges cleanly!
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_xaud)?
            .expect("cross-audience fail-closed conflict must stay retryable as a revoke");
        assert_eq!(p.pending_kind, "revoke");
        assert_eq!(p.remote_share_id, "srv-51");
    }

    // 7. Delayed ACK from earlier create S1 (v60, gen1) arriving after revoke (v61) + re-share S2 (v62, gen3)
    //    MUST NOT overwrite S2's authoritative `remote_share_id`!
    let t_delay = create_thread(&core, "Delayed ACK revoke reshare thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s1 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_delay.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let gen1 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_delay)?
            .unwrap()
            .pending_gen;
        let _ = db.claim_directory_publish(ShareTargetKind::Thread, &t_delay, gen1)?;
        // Revoke S1 (ack v61), then re-share S2 (ack S2, v62), then modify S2 so pending row shows remote_share_id.
        let _ = db.revoke_share(&s1.id)?;
        let gen_rev = db
            .directory_pending_state(ShareTargetKind::Thread, &t_delay)?
            .unwrap()
            .pending_gen;
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_delay,
            gen_rev,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: None,
                revoked_version: Some(61),
            }),
            "revoke",
        )?;
        let s2 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_delay.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let gen_s2 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_delay)?
            .unwrap()
            .pending_gen;
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_delay,
            gen_s2,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-S2".into()),
                version: Some(62),
                revoked_version: None,
            }),
            "upsert",
        )?;
        // Now delayed ACK for S1 (v60, gen1) arrives!
        assert!(!db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_delay,
            gen1,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-S1".into()),
                version: Some(60),
                revoked_version: None,
            }),
            "upsert",
        )?);
        let _ = db.revoke_share(&s2.id)?;
        let next_rev = db
            .directory_pending_state(ShareTargetKind::Thread, &t_delay)?
            .unwrap();
        assert_eq!(
            next_rev.remote_share_id, "srv-S2",
            "delayed S1 ACK must never redirect S2's subsequent revoke to deleted S1"
        );
    }

    // 8. Delayed snapshot older than an ACK'd mutation (`v59` after ACK'd `v60` pause) MUST be
    //    rejected, AND host membership removal (`host_ids: ["other-host"]`) or empty `host_ids: []`
    //    MUST remove local access & cancel work without aborting unrelated snapshot items!
    let t_stale_ack = create_thread(&core, "Delayed snapshot after ACK pause")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        70,
        &[super::DirectorySnapshotShare {
            id: "srv-70".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_stale_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 70,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.set_writes_paused("srv-70", true)?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_stale_ack)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_stale_ack,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(72),
                revoked_version: None,
            }),
            "pause",
        )?);
    }
    // Delayed v71 unpaused snapshot MUST NOT undo the ACK'd v72 pause!
    let _ = super::apply_directory_reconciliation(
        &core,
        71,
        &[super::DirectorySnapshotShare {
            id: "srv-70".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_stale_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 71,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share("srv-70")?
            .unwrap()
            .writes_paused,
        "delayed v71 snapshot must not undo ACK'd v72 pause"
    );

    // Host removal (`host_ids: ["other-host"]`) AND empty `host_ids: []` revoke local access
    // without aborting unrelated shares in the same snapshot!
    let t_other_host = create_thread(&core, "Other host share thread")?;
    let t_empty_hosts = create_thread(&core, "Empty hosts share thread")?;
    let t_valid_host = create_thread(&core, "Valid host sibling thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        73,
        &[
            super::DirectorySnapshotShare {
                id: "srv-70".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_stale_ack.clone(),
                host_ids: vec!["other-host".into()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Write,
                writes_paused: false,
                version: 73,
                created_at_ms: now,
                updated_at_ms: now,
            },
            super::DirectorySnapshotShare {
                id: "srv-other".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_other_host.clone(),
                host_ids: vec!["other-host".into()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 73,
                created_at_ms: now,
                updated_at_ms: now,
            },
            super::DirectorySnapshotShare {
                id: "srv-empty".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_empty_hosts.clone(),
                host_ids: vec![],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 73,
                created_at_ms: now,
                updated_at_ms: now,
            },
            super::DirectorySnapshotShare {
                id: "srv-valid".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_valid_host.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 73,
                created_at_ms: now,
                updated_at_ms: now,
            },
        ],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(
            db.get_share("srv-70")?.is_none(),
            "removing local host from host_ids must revoke local access"
        );
        assert!(
            db.get_share("srv-other")?.is_none(),
            "other-host share must not be imported locally"
        );
        assert!(
            db.get_share("srv-empty")?.is_none(),
            "empty host_ids must grant no local access"
        );
        assert!(
            db.get_share("srv-valid")?.is_some(),
            "empty host_ids must not abort unrelated shares in same snapshot"
        );
    }

    // 9. Pending upsert with `[this_host, host-b]` intersected with remote snapshot removing `host-b`
    //    MUST drop `host-b` from local `host_ids` before advancing `pending_expected_version`!
    let t_host_int = create_thread(&core, "Pending host intersection thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        74,
        &[super::DirectorySnapshotShare {
            id: "srv-74".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_host_int.clone(),
            host_ids: vec![core.state.host.clone(), "host-b".into()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 74,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_share(UpsertShareInput {
        id: Some("srv-74".into()),
        target_kind: ShareTargetKind::Thread,
        target_id: t_host_int.clone(),
        host_ids: vec![core.state.host.clone(), "host-b".into()],
        audience_kind: AudienceKind::Org,
        permission: SharePermission::Read,
        writes_paused: false,
        acl: vec![],
    })?;
    let _ = super::apply_directory_reconciliation(
        &core,
        75,
        &[super::DirectorySnapshotShare {
            id: "srv-74".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_host_int.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 75,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db.get_share("srv-74")?.unwrap();
        assert_eq!(
            s.host_ids,
            vec![core.state.host.clone()],
            "removing host-b remotely must be intersected into pending local share so flush never restores host-b"
        );
        assert_eq!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_host_int)?
                .unwrap()
                .expected_version,
            Some(75)
        );
    }

    // 10. Lost create ACK -> local Org -> Peers conversion -> snapshot supplies real Coordinator
    //     server ID (`srv-lost-ack`) while preserving local Peers policy so revoke converges!
    Ok(())
}

#[tokio::test]
async fn directory_snapshot_pause_acks_and_stale_snapshots() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let now = chrono::Utc::now().timestamp_millis();
    let staff = super::ExternalCallerIdentity::hosted_staff(
        SecretKey::generate().public().to_string(),
        "bob@example.com",
        "example.com",
        Some("example.com"),
    );

    // 11. Delayed revoke ACK (v79) arriving after recreated local upsert ACK (v78) MUST STILL
    //     let the subsequent v79 tombstone snapshot delete the recreated local share!
    let t_del_rev = create_thread(&core, "Delayed revoke ACK tombstone thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s1 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_rev.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let g1 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_del_rev)?
            .unwrap()
            .pending_gen;
        assert!(db.claim_directory_publish(ShareTargetKind::Thread, &t_del_rev, g1)?);
        let _ = db.revoke_share(&s1.id)?;
        let g_rev = db
            .directory_pending_state(ShareTargetKind::Thread, &t_del_rev)?
            .unwrap()
            .pending_gen;
        // Recreate locally and ACK upsert at v78, then earlier DELETE completes late at v79!
        let _s2 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_rev.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let g2 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_del_rev)?
            .unwrap()
            .pending_gen;
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_del_rev,
            g2,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-78".into()),
                version: Some(78),
                revoked_version: None,
            }),
            "upsert",
        )?;
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_del_rev,
            g_rev,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: None,
                revoked_version: Some(79),
            }),
            "revoke",
        )?;
    }
    let applied_79 = super::apply_directory_reconciliation(
        &core,
        79,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_rev.clone(),
            revoked_version: 79,
            revoked_at_ms: now,
        }],
    )
    .await?;
    assert!(applied_79.changed);
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share_by_target(ShareTargetKind::Thread, &t_del_rev)?
            .is_none(),
        "v79 tombstone snapshot must still revoke recreated local share even when delayed DELETE ACK already recorded revoked_remote_version=79"
    );

    // 12. Absence cleanup MUST NOT delete a recreated share whose observed ACK version (`v82`)
    //     is newer than a delayed `v81` snapshot!
    let t_abs = create_thread(&core, "Absence cleanup newer ACK thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        80,
        &[super::DirectorySnapshotShare {
            id: "srv-80".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_abs.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 80,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.revoke_share("srv-80")?;
        let _ = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_abs.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_abs)?
            .unwrap()
            .pending_gen;
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_abs,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-82".into()),
                version: Some(82),
                revoked_version: None,
            }),
            "upsert",
        )?;
    }
    // Delayed v81 snapshot arrives with no active share for t_abs -> MUST NOT delete the v82 share!
    let _ = super::apply_directory_reconciliation(
        &core,
        81,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_abs.clone(),
            revoked_version: 81,
            revoked_at_ms: now,
        }],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share_by_target(ShareTargetKind::Thread, &t_abs)?
            .is_some(),
        "delayed v81 absence cleanup must not delete a share already ACK'd at v82"
    );

    // 13. Pre-upgrade / rollback-created untracked non-Peers share MUST enter sync queue cleanly!
    let t_pre = create_thread(&core, "Pre-upgrade untracked share thread")?;
    {
        let raw = rusqlite::Connection::open(super::db_path(dir.path()))?;
        raw.execute(
            "INSERT INTO team_shares(id,target_kind,target_id,host_ids_json,audience_kind,permission,writes_paused,version,created_at_ms,updated_at_ms) VALUES('pre-upg-1','thread',?1,?2,'org','read',0,99,?3,?3)",
            rusqlite::params![&t_pre, serde_json::to_string(&vec![&core.state.host])?, now],
        )?;
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.enqueue_untracked_directory_shares()?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_pre)?
            .expect("pre-upgrade Org share must be enqueued for sync");
        assert_eq!(p.pending_kind, "upsert");
        assert_eq!(p.expected_version, None);
    }

    // 14. Pause-only ACK while ACL upsert is pending MUST NOT advance `pending_expected_version`,
    //     rollback ACL narrowing behind a pending pause MUST promote to `upsert`,
    //     unchanged already-applied snapshot MUST NOT overwrite a pending unpause,
    //     and repeated already-applied tombstone MUST NOT erase an intentional offline pending re-share!
    let t_r11 = create_thread(
        &core,
        "Pause ACK + rollback behind pause + unpause + reshare",
    )?;
    let _ = super::apply_directory_reconciliation(
        &core,
        85,
        &[super::DirectorySnapshotShare {
            id: "srv-85".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_r11.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 85,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    // Pending unpause -> unchanged v85 snapshot arrives -> MUST keep writes_paused = false!
    TeamSharingDb::open(dir.path(), &core.state.host)?.set_writes_paused("srv-85", false)?;
    let _ = super::apply_directory_reconciliation(
        &core,
        85,
        &[super::DirectorySnapshotShare {
            id: "srv-85".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_r11.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 85,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert!(
        !TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share("srv-85")?
            .unwrap()
            .writes_paused,
        "unchanged v85 snapshot must not overwrite pending local unpause"
    );

    // Rollback narrowing behind a pending pause -> newer v86 snapshot arrives -> promotes to `upsert`!
    {
        let raw = rusqlite::Connection::open(super::db_path(dir.path()))?;
        raw.execute(
            "DELETE FROM team_share_acl WHERE share_id='srv-85' AND recipient_id='bob@example.com'",
            [],
        )?;
        raw.execute(
            "UPDATE team_shares SET version=version+1 WHERE id='srv-85'",
            [],
        )?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        86,
        &[super::DirectorySnapshotShare {
            id: "srv-85".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_r11.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 86,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_r11)?
            .unwrap();
        assert_eq!(
            p.pending_kind, "upsert",
            "rollback ACL narrowing behind pending pause must promote to full upsert"
        );
        // Delayed pause ACK from an older generation (`gen - 1`) at v87 MUST NOT advance
        // pending upsert `expected_version` past 86!
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_r11,
            p.pending_gen - 1,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(87),
                revoked_version: None,
            }),
            "pause",
        )?;
        assert_eq!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_r11)?
                .unwrap()
                .expected_version,
            Some(86),
            "pause ACK (even from an older generation) must not advance pending upsert expected_version"
        );
    }

    // 15. Skipped snapshot older than ACK'd v92 MUST withhold `applied_version` at v90!
    let t_withhold = create_thread(&core, "Withhold applied_version on skipped snapshot")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        90,
        &[super::DirectorySnapshotShare {
            id: "srv-90".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_withhold.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 90,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.set_writes_paused("srv-90", true)?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_withhold)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_withhold,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(92),
                revoked_version: None,
            }),
            "pause",
        )?);
    }
    let applied_pre = TeamSharingDb::open_if_exists_read_only(dir.path())?
        .unwrap()
        .applied_version()?;
    let _ = super::apply_directory_reconciliation(
        &core,
        91,
        &[super::DirectorySnapshotShare {
            id: "srv-90".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_withhold.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 91,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    // Applying the exact same delayed unpaused v91 snapshot a SECOND time MUST STILL preserve
    // the newer ACK'd v92 write pause (never overwriting `writes_paused` back to `false`)!
    let _ = super::apply_directory_reconciliation(
        &core,
        91,
        &[super::DirectorySnapshotShare {
            id: "srv-90".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_withhold.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 91,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    assert_eq!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .applied_version()?,
        applied_pre,
        "in-flight v91 snapshot older than ACK'd v92 must withhold applied_version"
    );
    {
        // Even with omitted (`None`) or cached (`Some(90)`) minimum version, Bob's v91 removal MUST
        // be enforced immediately while preserving the newer ACK'd v92 write pause!
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db.get_share("srv-90")?.unwrap();
        assert!(s.writes_paused, "newer ACK'd v92 pause must remain intact");
        assert_eq!(s.acl.len(), 1);
        assert_eq!(s.acl[0].id, "alice@example.com");
        for min_v in [None, Some(90)] {
            assert!(
                super::evaluate_share_access(
                    &core.state.reader.lock(),
                    &db,
                    &core.state.config.lock().team_sharing,
                    super::ShareAccessRequest {
                        caller: &staff,
                        share_id: "srv-90",
                        target_thread_id: &t_withhold,
                        mode: super::ExternalAccessMode::Read,
                        min_share_set_version: min_v,
                    },
                )?
                .is_err(),
                "Bob must be denied immediately for min_ver={min_v:?} after v91 snapshot arrives"
            );
        }
    }

    // 15b. Removing THIS host from `host_ids` while host B remains during a pending pause MUST
    //      remove local access WITHOUT converting the pending pause into a global Coordinator revoke!
    let t_host_rm = create_thread(&core, "Local host removal during pending pause")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        92,
        &[super::DirectorySnapshotShare {
            id: "srv-hostrm".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_host_rm.clone(),
            host_ids: vec![core.state.host.clone(), "host-b".into()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 92,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    TeamSharingDb::open(dir.path(), &core.state.host)?.set_writes_paused("srv-hostrm", true)?;
    let _ = super::apply_directory_reconciliation(
        &core,
        93,
        &[super::DirectorySnapshotShare {
            id: "srv-hostrm".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_host_rm.clone(),
            host_ids: vec!["host-b".into()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 93,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(db.get_share("srv-hostrm")?.is_none());
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_host_rm)?
                .is_none(),
            "removing this host while host-b stays must clear pending pause rather than queuing global Revoke"
        );
    }

    // 16. Pausing right after a rollback-written ACL narrowing MUST detect rollback & promote to `upsert`!
    let t_rb_pause = create_thread(&core, "Pause after rollback ACL narrowing")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        93,
        &[super::DirectorySnapshotShare {
            id: "srv-93".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_rb_pause.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 93,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let raw = rusqlite::Connection::open(super::db_path(dir.path()))?;
        raw.execute(
            "DELETE FROM team_share_acl WHERE share_id='srv-93' AND recipient_id='bob@example.com'",
            [],
        )?;
        raw.execute(
            "UPDATE team_shares SET version=version+1 WHERE id='srv-93'",
            [],
        )?;
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.set_writes_paused("srv-93", true)?;
        assert_eq!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_rb_pause)?
                .unwrap()
                .pending_kind,
            "upsert",
            "pause_if after rollback ACL edit must promote pending_kind to full upsert"
        );
    }

    // 17. Matching-generation revoke ACK (v95) + offline re-share -> subsequent v95 tombstone MUST
    //     preserve the intentional re-share!
    let t_ack_del = create_thread(&core, "ACK'd delete followed by offline reshare")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        94,
        &[super::DirectorySnapshotShare {
            id: "srv-94".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_ack_del.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 94,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.revoke_share("srv-94")?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_ack_del)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_ack_del,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: None,
                revoked_version: Some(95),
            }),
            "revoke",
        )?);
        let _ = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_ack_del.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        95,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_ack_del.clone(),
            revoked_version: 95,
            revoked_at_ms: now,
        }],
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share_by_target(ShareTargetKind::Thread, &t_ack_del)?
            .is_some(),
        "v95 tombstone for an already-ACK'd local deletion must not erase a deliberate subsequent re-share"
    );

    // Repeated already-applied tombstone (v90) MUST NOT erase an intentional offline pending re-share!
    let t_reshare_retry = create_thread(&core, "Repeated tombstone preserves pending reshare")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        90,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_reshare_retry.clone(),
            revoked_version: 90,
            revoked_at_ms: now,
        }],
    )
    .await?;
    TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_share(UpsertShareInput {
        id: None,
        target_kind: ShareTargetKind::Thread,
        target_id: t_reshare_retry.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Org,
        permission: SharePermission::Read,
        writes_paused: false,
        acl: vec![],
    })?;
    let _ = super::apply_directory_reconciliation(
        &core,
        90,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_reshare_retry.clone(),
            revoked_version: 90,
            revoked_at_ms: now,
        }],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(
            db.get_share_by_target(ShareTargetKind::Thread, &t_reshare_retry)?
                .is_some(),
            "repeated already-applied v90 tombstone must not delete intentional offline pending re-share"
        );
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_reshare_retry)?
            .expect("pending re-share retry must stay queued");
        assert_eq!(p.expected_version, Some(90));
    }

    // 18. Subsequent local ACL upsert AFTER a pause-only ACK (`v98` on top of reconciled `v96`)
    //     MUST derive `expected_version = Some(96)` (from reconciled `policy_version`), NEVER `Some(98)`,
    //     so unseen remote ACL removals at v97 trigger 409 conflict & reconciliation!
    let t_pbase = create_thread(&core, "Pause ACK does not authorize unseen ACL overwrite")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        96,
        &[super::DirectorySnapshotShare {
            id: "srv-96".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_pbase.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 96,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.set_writes_paused("srv-96", true)?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_pbase)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_pbase,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(98),
                revoked_version: None,
            }),
            "pause",
        )?);
        let _ = db.upsert_share(UpsertShareInput {
            id: Some("srv-96".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_pbase.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: true,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "bob@example.com".into(),
                },
            ],
        })?;
        assert_eq!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_pbase)?
                .unwrap()
                .expected_version,
            Some(96),
            "subsequent upsert after pause-only ACK at v98 must base expected_version on reconciled v96, not v98"
        );
    }

    // 19. Share recreated during rollback after a remote revocation (v99) MUST enter the sync
    //     queue on `enqueue_untracked_directory_shares` with `expected_version = Some(99)`!
    let t_rb_recreate = create_thread(&core, "Rollback recreate after remote revoke")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        99,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_rb_recreate.clone(),
            revoked_version: 99,
            revoked_at_ms: now,
        }],
    )
    .await?;
    {
        let raw = rusqlite::Connection::open(super::db_path(dir.path()))?;
        let next_v: i64 = raw.query_row(
            "SELECT CAST(value AS INTEGER)+1 FROM team_meta WHERE key='share_set_version'",
            [],
            |r| r.get(0),
        )?;
        raw.execute(
            "INSERT INTO team_shares(id,target_kind,target_id,host_ids_json,audience_kind,permission,writes_paused,version,created_at_ms,updated_at_ms) VALUES('rb-recreate-1','thread',?1,?2,'org','read',0,?3,?4,?4)",
            rusqlite::params![&t_rb_recreate, serde_json::to_string(&vec![&core.state.host])?, next_v, now],
        )?;
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.enqueue_untracked_directory_shares()?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_rb_recreate)?
            .expect("rollback-recreated share over remote tombstone must be enqueued");
        assert_eq!(p.pending_kind, "upsert");
        assert_eq!(p.expected_version, Some(99));
    }

    // 20. Delayed host-removal snapshot (`v101` removing this host after ACK'd `v102` pause)
    //     MUST record `synced_local_version` so `enqueue_untracked_directory_shares` does NOT
    //     misread it as a rollback global revoke; AND a genuine rollback revocation while a
    //     pause is pending MUST supersede the pending pause with `revoke`!
    let t_stale_hrm = create_thread(&core, "Delayed host removal after pause ACK")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        100,
        &[super::DirectorySnapshotShare {
            id: "srv-100".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_stale_hrm.clone(),
            host_ids: vec![core.state.host.clone(), "host-b".into()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 100,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.set_writes_paused("srv-100", true)?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_stale_hrm)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_stale_hrm,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(102),
                revoked_version: None,
            }),
            "pause",
        )?);
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        101,
        &[super::DirectorySnapshotShare {
            id: "srv-100".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_stale_hrm.clone(),
            host_ids: vec!["host-b".into()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 101,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.enqueue_untracked_directory_shares()?;
        assert!(db.get_share("srv-100")?.is_none());
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_stale_hrm)?
                .is_none(),
            "delayed host-removal tombstone must NOT trigger global DELETE for host-b"
        );
    }

    let t_rb_over_pend = create_thread(&core, "Rollback revoke supersedes pending pause")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        103,
        &[super::DirectorySnapshotShare {
            id: "srv-103".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_rb_over_pend.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 103,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        TeamSharingDb::open(dir.path(), &core.state.host)?.set_writes_paused("srv-103", true)?;
        let raw = rusqlite::Connection::open(super::db_path(dir.path()))?;
        let next_v: i64 = raw.query_row(
            "SELECT CAST(value AS INTEGER)+1 FROM team_meta WHERE key='share_set_version'",
            [],
            |r| r.get(0),
        )?;
        raw.execute("DELETE FROM team_shares WHERE id='srv-103'", [])?;
        raw.execute(
            "INSERT OR REPLACE INTO team_share_revocations(target_kind,target_id,revoked_version,revoked_at_ms) VALUES('thread',?1,?2,?3)",
            rusqlite::params![&t_rb_over_pend, next_v, now],
        )?;
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.enqueue_untracked_directory_shares()?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_rb_over_pend)?
            .unwrap();
        assert_eq!(
            p.pending_kind, "revoke",
            "rollback revocation must supersede an older pending pause"
        );
    }

    // 21. Obsolete v104 Org snapshot arriving AFTER an ACK'd v105 Emails upsert MUST be skipped
    //     (never revoking the valid v105 Emails share!), AND running the legacy pre-3b-2a
    //     `clear_history_preserving_identity` SQL sequence MUST wipe `directory_share_versions` via trigger!
    let t_obs = create_thread(&core, "Obsolete snapshot after full upsert ACK")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        104,
        &[super::DirectorySnapshotShare {
            id: "srv-104".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_obs.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 104,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.upsert_share(UpsertShareInput {
            id: Some("srv-104".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_obs.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "alice@example.com".into(),
            }],
        })?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_obs)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_obs,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-104".into()),
                version: Some(105),
                revoked_version: None,
            }),
            "upsert",
        )?);
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        104,
        &[super::DirectorySnapshotShare {
            id: "srv-104".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_obs.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 104,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db
            .get_share("srv-104")?
            .expect("obsolete v104 Org snapshot must not revoke ACK'd v105 Emails share");
        assert_eq!(s.audience_kind, AudienceKind::Emails);
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_obs)?
                .is_none()
        );
    }

    // Legacy pre-3b-2a history reset sequence (which does not know `directory_share_versions`)
    // MUST still wipe every row from `directory_share_versions` via the `team_meta` trigger!
    {
        let dir_rst = tempfile::tempdir()?;
        let core_rst = core_at(dir_rst.path())?;
        let t_rst = create_thread(&core_rst, "Legacy reset trigger thread")?;
        let _ = super::apply_directory_reconciliation(
            &core_rst,
            10,
            &[super::DirectorySnapshotShare {
                id: "srv-rst".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_rst,
                host_ids: vec![core_rst.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 10,
                created_at_ms: now,
                updated_at_ms: now,
            }],
            &[],
        )
        .await?;
        let raw = rusqlite::Connection::open(super::db_path(dir_rst.path()))?;
        raw.execute_batch(
            "DELETE FROM team_share_acl; DELETE FROM team_shares; DELETE FROM team_share_revocations; DELETE FROM remote_routes; DELETE FROM remote_request_routes; DELETE FROM team_reply_outbox; DELETE FROM share_activity; DELETE FROM team_meta;",
        )?;
        let leftover: i64 =
            raw.query_row("SELECT count(*) FROM directory_share_versions", [], |r| {
                r.get(0)
            })?;
        assert_eq!(
            leftover, 0,
            "legacy pre-3b-2a history clear must empty directory_share_versions via trigger"
        );
    }

    // 22. Delayed empty-ACL snapshot (`v111`) arriving while full upsert is pending + pause ACK'd at `v112`
    //     MUST delete local share, clear pending upsert, and let subsequent authoritative `v112` snapshot
    //     advance `applied_version` cleanly!
    let t_stale_emp = create_thread(&core, "Delayed empty ACL after pause ACK")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        110,
        &[super::DirectorySnapshotShare {
            id: "srv-110".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_stale_emp.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 110,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.upsert_share(UpsertShareInput {
            id: Some("srv-110".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_stale_emp.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "alice@example.com".into(),
            }],
        })?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_stale_emp)?
            .unwrap()
            .pending_gen;
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_stale_emp,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(112),
                revoked_version: None,
            }),
            "pause",
        )?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        111,
        &[super::DirectorySnapshotShare {
            id: "srv-110".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_stale_emp.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 111,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    let _ = super::apply_directory_reconciliation(
        &core,
        112,
        &[super::DirectorySnapshotShare {
            id: "srv-110".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_stale_emp.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 112,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(db.get_share("srv-110")?.is_none());
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_stale_emp)?
                .is_none(),
            "delayed empty-ACL removal followed by authoritative v112 snapshot must clear pending state"
        );
        assert_eq!(db.applied_version()?, 112);
    }

    // 23. Delayed snapshot (`v114` replacing Alice with Bob) arriving after a pause-only ACK (`v115`)
    //     with NO pending local ACL edit MUST fail closed locally WITHOUT queuing a global Revoke,
    //     so the subsequent `v115` snapshot installs Bob's valid paused share cleanly!
    let t_rep = create_thread(&core, "Delayed disjoint ACL after pause ACK")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        113,
        &[super::DirectorySnapshotShare {
            id: "srv-113".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_rep.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 113,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.set_writes_paused("srv-113", true)?;
        let g = db
            .directory_pending_state(ShareTargetKind::Thread, &t_rep)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_rep,
            g,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(115),
                revoked_version: None,
            }),
            "pause",
        )?);
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        114,
        &[super::DirectorySnapshotShare {
            id: "srv-113".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_rep.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 114,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(db.get_share("srv-113")?.is_none());
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_rep)?
                .is_none(),
            "delayed v114 snapshot with no local ACL edit must NOT manufacture a global Revoke"
        );
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        115,
        &[super::DirectorySnapshotShare {
            id: "srv-113".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_rep.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 115,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db
            .get_share("srv-113")?
            .expect("v115 must restore Bob's valid paused share");
        assert!(s.writes_paused);
        assert_eq!(s.acl.len(), 1);
        assert_eq!(s.acl[0].id, "bob@example.com");
    }

    // 24. Pending local pause (no local ACL edit) + newer remote snapshot replacing Alice with Bob
    //     MUST adopt Bob's read access while preserving `writes_paused=true` and `pending_kind='pause'`
    //     — NEVER manufacturing a global Coordinator `Revoke`!
    let t_p_rep = create_thread(&core, "Pending pause + remote ACL replacement")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        116,
        &[super::DirectorySnapshotShare {
            id: "srv-116".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_p_rep.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 116,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    TeamSharingDb::open(dir.path(), &core.state.host)?.set_writes_paused("srv-116", true)?;
    let _ = super::apply_directory_reconciliation(
        &core,
        117,
        &[super::DirectorySnapshotShare {
            id: "srv-116".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_p_rep.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 117,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db
            .get_share("srv-116")?
            .expect("pending pause must not delete share when remote replaces Alice with Bob");
        assert!(s.writes_paused, "local write pause must be preserved");
        assert_eq!(s.acl.len(), 1);
        assert_eq!(s.acl[0].id, "bob@example.com");
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p_rep)?
            .expect("pending pause must remain queued");
        assert_eq!(p.pending_kind, "pause");
        assert_eq!(p.expected_version, Some(117));
    }

    // 25. Single reconciliation that resolves the last pending change (removing this host from
    //     pending share A and introducing share B) MUST advance `applied_version` immediately so
    //     callers of B do not hit `StaleShareVersion`!
    let t_res_a = create_thread(&core, "Resolve pending host-removal thread A")?;
    let t_res_b = create_thread(&core, "Freshly introduced thread B")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        120,
        &[super::DirectorySnapshotShare {
            id: "srv-120".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_res_a.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 120,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    // Make A locally pending via an unsynced edit.
    TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_share(UpsertShareInput {
        id: Some("srv-120".into()),
        target_kind: ShareTargetKind::Thread,
        target_id: t_res_a.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Org,
        permission: SharePermission::Read,
        writes_paused: false,
        acl: vec![],
    })?;
    // One authoritative snapshot removes this host from A and introduces B at v=121.
    let _ = super::apply_directory_reconciliation(
        &core,
        121,
        &[
            super::DirectorySnapshotShare {
                id: "srv-120".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_res_a.clone(),
                host_ids: vec!["other-host".into()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Write,
                writes_paused: false,
                version: 121,
                created_at_ms: now,
                updated_at_ms: now,
            },
            super::DirectorySnapshotShare {
                id: "srv-121".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_res_b.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 121,
                created_at_ms: now,
                updated_at_ms: now,
            },
        ],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(db.get_share("srv-120")?.is_none());
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_res_a)?
                .is_none(),
            "authoritative host removal must clear A's pending state"
        );
        assert_eq!(
            db.applied_version()?,
            121,
            "freshness must advance immediately once the last pending change is resolved"
        );
        let ok = super::evaluate_share_access(
            &core.state.reader.lock(),
            &db,
            &core.state.config.lock().team_sharing,
            super::ShareAccessRequest {
                caller: &staff,
                share_id: "srv-121",
                target_thread_id: &t_res_b,
                mode: super::ExternalAccessMode::Read,
                min_share_set_version: Some(121),
            },
        )?;
        assert!(
            ok.is_ok(),
            "callers for share B must not receive StaleShareVersion after A resolves"
        );
    }
    Ok(())
}

#[tokio::test]
async fn directory_snapshot_self_pause_reshare_and_history_clear_regressions() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let now = chrono::Utc::now().timestamp_millis();

    // P2-1: Publish v5 (Read, a@x) -> pause ACK'd at v6 -> user edits to (Write, a@x + b@x)
    // before next snapshot -> v6 snapshot arrives with identical base policy digest -> user's
    // newer edit MUST be preserved and rebased to expected_version=6 (not overwritten by conflict!).
    let t_p1 = create_thread(&core, "Edit after own pause ACK thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_p1.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "a@example.com".into(),
            }],
        })?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p1)?
            .unwrap();
        db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_p1,
            p.pending_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-p1".into()),
                version: Some(5),
                revoked_version: None,
            }),
            "upsert",
        )?;
        db.set_writes_paused(&s.id, true)?;
        let pp = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p1)?
            .unwrap();
        db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_p1,
            pp.pending_gen,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(6),
                revoked_version: None,
            }),
            "pause",
        )?;
        // User edits to Write + adds b@example.com before v6 snapshot arrives.
        db.upsert_share(UpsertShareInput {
            id: Some(s.id.clone()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_p1.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "a@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "b@example.com".into(),
                },
            ],
        })?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        6,
        &[super::DirectorySnapshotShare {
            id: "srv-p1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_p1.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["a@example.com".into()],
            permission: SharePermission::Read,
            writes_paused: true,
            version: 6,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db
            .get_share_by_target(ShareTargetKind::Thread, &t_p1)?
            .expect("share must survive own pause snapshot");
        assert_eq!(s.permission, SharePermission::Write);
        assert!(
            !s.writes_paused,
            "E1: unpausing and adding b@x after our own v6 pause ACK must preserve writes_paused=false"
        );
        assert_eq!(
            s.acl.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["a@example.com", "b@example.com"]
        );
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p1)?
            .expect("pending edit must remain queued");
        assert_eq!(p.pending_kind, "upsert");
        assert_eq!(p.expected_version, Some(6));
    }

    // E2: publish v5 -> pause ACK'd at v6 -> set_writes_paused(false) -> add b@x -> v6 snapshot
    // arrives -> MUST preserve BOTH writes_paused=false AND [a@x, b@x]!
    let t_e2 = create_thread(&core, "Unpause then edit after own pause ACK thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_e2.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "a@example.com".into(),
            }],
        })?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_e2)?
            .unwrap();
        db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_e2,
            p.pending_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-e2".into()),
                version: Some(5),
                revoked_version: None,
            }),
            "upsert",
        )?;
        db.set_writes_paused(&s.id, true)?;
        let pp = db
            .directory_pending_state(ShareTargetKind::Thread, &t_e2)?
            .unwrap();
        db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_e2,
            pp.pending_gen,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(6),
                revoked_version: None,
            }),
            "pause",
        )?;
        db.set_writes_paused(&s.id, false)?;
        db.upsert_share(UpsertShareInput {
            id: Some(s.id.clone()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_e2.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "a@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "b@example.com".into(),
                },
            ],
        })?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        6,
        &[super::DirectorySnapshotShare {
            id: "srv-e2".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_e2.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["a@example.com".into()],
            permission: SharePermission::Read,
            writes_paused: true,
            version: 6,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db
            .get_share_by_target(ShareTargetKind::Thread, &t_e2)?
            .unwrap();
        assert!(
            !s.writes_paused,
            "E2: set_writes_paused(false) then edit after own v6 pause ACK must stay unpaused"
        );
        assert_eq!(
            s.acl.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["a@example.com", "b@example.com"]
        );
    }

    // P2-2: Publish v5 -> pause ACK'd at v7 -> user unpauses offline (pending_kind="pause",
    // writes_paused=false) -> v7 snapshot arrives with identical base policy digest -> local
    // unpause MUST be preserved (NOT overwritten back to writes_paused=true!).
    let t_p2 = create_thread(&core, "Pending unpause after own pause ACK thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_p2.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "a@example.com".into(),
            }],
        })?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p2)?
            .unwrap();
        db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_p2,
            p.pending_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-p2".into()),
                version: Some(5),
                revoked_version: None,
            }),
            "upsert",
        )?;
        db.set_writes_paused(&s.id, true)?;
        let pp = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p2)?
            .unwrap();
        db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_p2,
            pp.pending_gen,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(7),
                revoked_version: None,
            }),
            "pause",
        )?;
        // User unpauses locally while offline.
        db.set_writes_paused(&s.id, false)?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        7,
        &[super::DirectorySnapshotShare {
            id: "srv-p2".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_p2.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["a@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 7,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db
            .get_share_by_target(ShareTargetKind::Thread, &t_p2)?
            .unwrap();
        assert!(
            !s.writes_paused,
            "pending local unpause must NOT be undone by snapshot of our own v7 pause"
        );
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p2)?
            .expect("pending unpause must stay queued");
        assert_eq!(p.pending_kind, "pause");
        assert_eq!(p.expected_version, Some(7));
    }
    // Contrast: if remote ALSO changed ACL (added mallory) at v8 while unpause was pending,
    // fail-closed MUST adopt the new ACL, keep writes_paused=true, and clear the stale unpause!
    let _ = super::apply_directory_reconciliation(
        &core,
        8,
        &[super::DirectorySnapshotShare {
            id: "srv-p2".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_p2.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["a@example.com".into(), "mallory@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 8,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db.get_share("srv-p2")?.unwrap();
        assert!(
            s.writes_paused,
            "unseen remote ACL change must fail-closed paused"
        );
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_p2)?
                .is_none(),
            "stale unpause matching remote paused state must be cleared"
        );
    }

    // P1 emergency-pause guard: at v10, queue local pause (gen 1) then local unpause (gen 2,
    // expected_version=10) BEFORE receiving ACKs; another host emergency-pauses at v11 and our
    // delayed gen 1 pause ACKs at v12 -> v12 snapshot MUST NOT rebase the stale gen-2 unpause
    // past v11/v12! Emergency pause MUST win fail-closed and clear the stale unpause!
    let t_emerg = create_thread(&core, "Emergency pause beats stale unpause thread")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        10,
        &[super::DirectorySnapshotShare {
            id: "srv-emerg".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_emerg.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 10,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // Gen 1: local pause (in-flight).
        db.set_writes_paused("srv-emerg", true)?;
        let gen1 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_emerg)?
            .unwrap()
            .pending_gen;
        // Gen 2: local unpause queued before Gen 1's ACK arrives (authorized only at v10!).
        db.set_writes_paused("srv-emerg", false)?;
        // Another host paused at v11; Gen 1 delayed pause ACK arrives at v12!
        assert!(!db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_emerg,
            gen1,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(12),
                revoked_version: None,
            }),
            "pause",
        )?);
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        12,
        &[super::DirectorySnapshotShare {
            id: "srv-emerg".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_emerg.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 12,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db.get_share("srv-emerg")?.unwrap();
        assert!(
            s.writes_paused,
            "stale unpause authorized only at v10 must NOT override v11/v12 emergency pause"
        );
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_emerg)?
                .is_none(),
            "stale unpause superseded by v12 pause must be cleared"
        );
    }

    // Delayed pause ACK arriving AFTER a newer paused ACL edit (v10 Alice -> pause gen 1 ->
    // add Bob while keeping writes_paused=true gen 2 -> delayed gen 1 pause ACK at v11 ->
    // v11 Alice snapshot) MUST preserve Bob and rebase expected_version=11!
    let t_del_p = create_thread(&core, "Delayed pause ACK preserves paused Bob edit")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        10,
        &[super::DirectorySnapshotShare {
            id: "srv-del-p".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_p.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 10,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // Gen 1: pause.
        db.set_writes_paused("srv-del-p", true)?;
        let gen1 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_del_p)?
            .unwrap()
            .pending_gen;
        // Gen 2: add Bob while keeping writes_paused=true before Gen 1's ACK arrives.
        db.upsert_share(UpsertShareInput {
            id: Some("srv-del-p".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_p.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: true,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "bob@example.com".into(),
                },
            ],
        })?;
        // Gen 1's delayed pause ACK arrives at v11!
        assert!(!db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_del_p,
            gen1,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(11),
                revoked_version: None,
            }),
            "pause",
        )?);
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        11,
        &[super::DirectorySnapshotShare {
            id: "srv-del-p".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_p.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 11,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db.get_share("srv-del-p")?.unwrap();
        assert!(s.writes_paused);
        assert_eq!(
            s.acl.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["alice@example.com", "bob@example.com"],
            "delayed pause ACK must retain policy digest so v11 snapshot preserves Bob"
        );
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_del_p)?
            .unwrap();
        assert_eq!(p.expected_version, Some(11));
    }

    // Out-of-order pause-then-upsert ACKs: at v10 (Alice), upsert adding Bob commits at v11
    // and pause commits at v12; if pause v12 ACK arrives FIRST and upsert v11 ACK arrives SECOND,
    // `policy_version` and `policy_digest` MUST still advance to v11 (Alice+Bob) so a subsequent
    // local edit adding Carol survives the v12 snapshot!
    let t_ooo = create_thread(&core, "Out-of-order pause v12 then upsert v11 ACK")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        10,
        &[super::DirectorySnapshotShare {
            id: "srv-ooo".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_ooo.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 10,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // Gen 1: local pause queued first.
        db.set_writes_paused("srv-ooo", true)?;
        let pause_gen = db
            .directory_pending_state(ShareTargetKind::Thread, &t_ooo)?
            .unwrap()
            .pending_gen;
        // Gen 2: upsert adding Bob queued next.
        db.upsert_share(UpsertShareInput {
            id: Some("srv-ooo".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_ooo.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "bob@example.com".into(),
                },
            ],
        })?;
        let upsert_gen = db
            .directory_pending_state(ShareTargetKind::Thread, &t_ooo)?
            .unwrap()
            .pending_gen;
        // Pause ACK (`pause_gen`) at v12 arrives FIRST (out of order via concurrent sends).
        assert!(!db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_ooo,
            pause_gen,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(12),
                revoked_version: None,
            }),
            "pause",
        )?);
        // Upsert ACK (`upsert_gen`) at v11 arrives SECOND!
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_ooo,
            upsert_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-ooo".into()),
                version: Some(11),
                revoked_version: None,
            }),
            "upsert",
        )?);
        // User adds Carol before v12 snapshot arrives.
        db.upsert_share(UpsertShareInput {
            id: Some("srv-ooo".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_ooo.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: true,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "bob@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "carol@example.com".into(),
                },
            ],
        })?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        12,
        &[super::DirectorySnapshotShare {
            id: "srv-ooo".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_ooo.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 12,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db.get_share("srv-ooo")?.unwrap();
        assert_eq!(
            s.acl.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["alice@example.com", "bob@example.com", "carol@example.com"],
            "v11 upsert ACK arriving after v12 pause ACK must preserve Alice+Bob policy so Carol survives v12 snapshot"
        );
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_ooo)?
            .unwrap();
        assert_eq!(p.expected_version, Some(12));
    }

    // P2-3 + fail-closed revocation safety: Publish v5 -> local revoke (ACK lost) -> user
    // re-shares thread (pending upsert) -> snapshot brings remote revocation v6 -> reconciliation
    // MUST fail closed (never auto-republish over an unverified remote revocation!) AND MUST
    // surface the conflict to the user via `revoked_pending_targets` + a Needs-you notice rather
    // than discarding the user's share silently!
    let t_p3 = create_thread(&core, "Lost revoke ACK then reshare thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_p3.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p3)?
            .unwrap();
        db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_p3,
            p.pending_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-p3".into()),
                version: Some(5),
                revoked_version: None,
            }),
            "upsert",
        )?;
        db.revoke_share(&s.id)?;
        db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_p3.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
    }
    let rev_applied = super::apply_directory_reconciliation(
        &core,
        9,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_p3.clone(),
            revoked_version: 6,
            revoked_at_ms: now,
        }],
    )
    .await?;
    assert_eq!(
        rev_applied.revoked_pending_targets,
        vec![(ShareTargetKind::Thread, t_p3.clone())],
        "conflict between pending local upsert and remote revocation must be reported explicitly"
    );
    assert!(
        core.state
            .notices
            .lock()
            .iter()
            .any(|n| n.title.contains("revocation")
                && n.text.contains("Lost revoke ACK then reshare thread")),
        "user must receive a Needs-you notice when a remote revocation drops a pending share"
    );
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .get_share_by_target(ShareTargetKind::Thread, &t_p3)?
            .is_none(),
        "remote revocation v6 must always fail closed instead of auto-republishing"
    );

    // Unpublished local re-share after an applied remote revocation: revoking it BEFORE
    // publication MUST cancel cleanly locally (no stuck 404 revoke for an uncreated local UUID),
    // while revoking AFTER `claim_directory_publish` (in-flight create) STILL queues a revoke!
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // t_p3 now has applied remote revocation v6. Re-share offline and cancel before publish!
        let unpub = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_p3.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        db.revoke_share(&unpub.id)?;
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_p3)?
                .is_none(),
            "revoking an unpublished re-share over an applied revocation must cancel locally"
        );
        // Contrast: re-share again, CLAIM publication (in-flight create), then revoke -> MUST queue revoke!
        let claimed_re = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_p3.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let p_re = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p3)?
            .unwrap();
        assert!(db.claim_directory_publish(ShareTargetKind::Thread, &t_p3, p_re.pending_gen)?);
        db.revoke_share(&claimed_re.id)?;
        let p_after = db
            .directory_pending_state(ShareTargetKind::Thread, &t_p3)?
            .expect("revoking a claimed in-flight re-share must still queue a remote revoke");
        assert_eq!(p_after.pending_kind, "revoke");
        assert!(p_after.remote_share_id.is_empty());
    }

    // Obsolete v12 upsert ACK arriving AFTER a v13 revocation snapshot MUST NOT restore
    // `ever_published=1`; a subsequent unpublished re-share + cancel must still clear locally!
    let t_obs = create_thread(&core, "Obsolete ACK after revocation snapshot thread")?;
    let obs_gen = {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_obs.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_obs)?
            .unwrap();
        assert!(db.claim_directory_publish(ShareTargetKind::Thread, &t_obs, p.pending_gen)?);
        p.pending_gen
    };
    let _ = super::apply_directory_reconciliation(
        &core,
        13,
        &[],
        &[super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: t_obs.clone(),
            revoked_version: 13,
            revoked_at_ms: now,
        }],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // Delayed v12 upsert ACK arrives AFTER v13 revocation snapshot!
        assert!(!db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_obs,
            obs_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-obs-12".into()),
                version: Some(12),
                revoked_version: None,
            }),
            "upsert",
        )?);
        // Subsequent unpublished re-share + immediate cancel MUST cancel locally (ever_published stayed 0!).
        let s2 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_obs.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        db.revoke_share(&s2.id)?;
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_obs)?
                .is_none(),
            "obsolete upsert ACK after v13 revocation must NOT leave ever_published=1"
        );
    }

    // P1 overlapping-snapshot race: create + claim publish + local revoke while create is in
    // flight -> an EARLIER empty snapshot arrives and clears the unconfirmed revoke ->
    //  (a) if the late create ACK then arrives (`srv-race-1`, v18), `ack_directory_local_pending`
    //      MUST immediately re-arm `pending_kind='revoke'` for `srv-race-1`!
    //  (b) even if the late create ACK was ALSO lost and a later snapshot brings `srv-race-2`
    //      (v19), reconciliation MUST block re-import and queue `pending_kind='revoke'` for `srv-race-2`!
    let t_race_ack = create_thread(&core, "Overlapping empty snapshot then late create ACK")?;
    let t_race_snap = create_thread(&core, "Overlapping empty snapshot then lost ACK snapshot")?;
    let race_ack_gen = {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s1 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_race_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let g1 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_race_ack)?
            .unwrap()
            .pending_gen;
        assert!(db.claim_directory_publish(ShareTargetKind::Thread, &t_race_ack, g1)?);
        db.revoke_share(&s1.id)?;

        let s2 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_race_snap.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let g2 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_race_snap)?
            .unwrap()
            .pending_gen;
        assert!(db.claim_directory_publish(ShareTargetKind::Thread, &t_race_snap, g2)?);
        db.revoke_share(&s2.id)?;
        g1
    };
    // Earlier empty snapshot S0 arrives at v17 (clears both unconfirmed revokes).
    let _ = super::apply_directory_reconciliation(&core, 17, &[], &[]).await?;
    // (a) Late create ACK arrives for t_race_ack -> MUST re-arm pending revoke for `srv-race-1`!
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_race_ack,
            race_ack_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-race-1".into()),
                version: Some(18),
                revoked_version: None,
            }),
            "upsert",
        )?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_race_ack)?
            .expect("late create ACK after local revoke + overlapping empty snapshot MUST re-arm pending revoke");
        assert_eq!(p.pending_kind, "revoke");
        assert_eq!(p.remote_share_id, "srv-race-1");
    }
    // (b) Later snapshot S1 brings BOTH `srv-race-1` (v18) and `srv-race-2` (v19, lost ACK) ->
    // NEITHER may be re-imported, and BOTH must keep pending remote revokes!
    let _ = super::apply_directory_reconciliation(
        &core,
        19,
        &[
            super::DirectorySnapshotShare {
                id: "srv-race-1".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_race_ack.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 18,
                created_at_ms: now,
                updated_at_ms: now,
            },
            super::DirectorySnapshotShare {
                id: "srv-race-2".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: t_race_snap.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: vec![],
                permission: SharePermission::Read,
                writes_paused: false,
                version: 19,
                created_at_ms: now,
                updated_at_ms: now,
            },
        ],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(
            db.get_share_by_target(ShareTargetKind::Thread, &t_race_ack)?
                .is_none()
        );
        assert!(
            db.get_share_by_target(ShareTargetKind::Thread, &t_race_snap)?
                .is_none()
        );
        let p2 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_race_snap)?
            .expect("subsequent snapshot after lost ACK + overlapping empty snapshot MUST queue revoke, never re-import");
        assert_eq!(p2.pending_kind, "revoke");
        assert_eq!(p2.remote_share_id, "srv-race-2");
    }

    // Delayed pause ACK arriving AFTER host-removal reconciliation (`[this_host, host-b]` -> `[host-b]`)
    // MUST NOT queue a global remote revoke that would delete Host B's share on the Coordinator!
    let t_host_rem = create_thread(&core, "Delayed ACK after host removal preserves Host B")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        14,
        &[super::DirectorySnapshotShare {
            id: "srv-host-ab".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_host_rem.clone(),
            host_ids: vec![core.state.host.clone(), "host-b".into()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: false,
            version: 14,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    let pause_gen = {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.set_writes_paused("srv-host-ab", true)?;
        db.directory_pending_state(ShareTargetKind::Thread, &t_host_rem)?
            .unwrap()
            .pending_gen
    };
    // v16 snapshot removes this host while keeping host-b.
    let _ = super::apply_directory_reconciliation(
        &core,
        16,
        &[super::DirectorySnapshotShare {
            id: "srv-host-ab".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_host_rem.clone(),
            host_ids: vec!["host-b".into()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Write,
            writes_paused: true,
            version: 16,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // Delayed v15 pause ACK arrives after host removal -> MUST NOT queue a global revoke!
        assert!(!db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_host_rem,
            pause_gen,
            Some(&super::DirectoryMutationAck {
                share_id: None,
                version: Some(15),
                revoked_version: None,
            }),
            "pause",
        )?);
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_host_rem)?
                .is_none(),
            "delayed ACK after host-removal reconciliation must NEVER queue a global revoke for Host B"
        );
    }

    // Pit Crew P1 regression: create/claim -> revoke -> overlapping empty snapshot -> recreate ->
    // cancel before publish -> late original create ACK -> snapshot MUST still re-arm remote revoke
    // and NEVER re-import the revoked share!
    let t_repeat = create_thread(&core, "Repeated create/cancel preserves earlier claim")?;
    let orig_gen = {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        let s1 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_repeat.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let g1 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_repeat)?
            .unwrap()
            .pending_gen;
        assert!(db.claim_directory_publish(ShareTargetKind::Thread, &t_repeat, g1)?);
        db.revoke_share(&s1.id)?;
        g1
    };
    // Overlapping earlier empty snapshot clears unconfirmed revoke (`cleared_unconfirmed_revoke = 1`).
    let _ = super::apply_directory_reconciliation(&core, 17, &[], &[]).await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // User recreates and cancels locally before publish.
        let s2 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_repeat.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        db.revoke_share(&s2.id)?;
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_repeat)?
                .is_none(),
            "unpublished second share cancel must not queue a bogus 404 revoke"
        );
        // Late original create ACK arrives -> MUST still re-arm pending revoke for `srv-repeat-orig`!
        let _ = db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_repeat,
            orig_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-repeat-orig".into()),
                version: Some(18),
                revoked_version: None,
            }),
            "upsert",
        )?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_repeat)?
            .expect(
                "late original create ACK after recreate/cancel MUST still re-arm remote revoke",
            );
        assert_eq!(p.pending_kind, "revoke");
        assert_eq!(p.remote_share_id, "srv-repeat-orig");
    }
    // Subsequent snapshot carrying `srv-repeat-orig` MUST NOT restore access!
    let _ = super::apply_directory_reconciliation(
        &core,
        19,
        &[super::DirectorySnapshotShare {
            id: "srv-repeat-orig".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_repeat.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: vec![],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 18,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        assert!(
            db.get_share_by_target(ShareTargetKind::Thread, &t_repeat)?
                .is_none(),
            "subsequent snapshot after recreate/cancel + original create ACK must never restore revoked share"
        );
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_repeat)?
            .unwrap();
        assert_eq!(p.pending_kind, "revoke");
        assert_eq!(p.remote_share_id, "srv-repeat-orig");
    }

    // Delayed Gen-1 Upsert ACK (AND pause-promoted Gen-2 Upsert ACK!) arriving after a newer
    // local edit (`Carol`) MUST retain the acknowledged generation's submitted policy digest so
    // the resulting snapshot preserves Carol instead of intersecting Carol away!
    let t_del_ack = create_thread(&core, "Delayed pause-promoted ACK preserves Gen-3 edit")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        11,
        &[super::DirectorySnapshotShare {
            id: "srv-del".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 11,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // Gen 1: add Bob.
        db.upsert_share(UpsertShareInput {
            id: Some("srv-del".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "bob@example.com".into(),
                },
            ],
        })?;
        // Gen 2: pause promotes the pending upsert (advancing pending_gen while keeping Alice+Bob policy!).
        db.set_writes_paused("srv-del", true)?;
        let gen2 = db
            .directory_pending_state(ShareTargetKind::Thread, &t_del_ack)?
            .unwrap()
            .pending_gen;
        // Gen 3: add Carol before Gen 2's ACK arrives.
        db.upsert_share(UpsertShareInput {
            id: Some("srv-del".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "bob@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "carol@example.com".into(),
                },
            ],
        })?;
        // Gen 2's delayed ACK arrives at v12!
        assert!(!db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_del_ack,
            gen2,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-del".into()),
                version: Some(12),
                revoked_version: None,
            }),
            "upsert",
        )?);
    }
    // Snapshot for Gen 2 (v12: Alice + Bob, paused) arrives -> MUST preserve Gen 3's Carol!
    let _ = super::apply_directory_reconciliation(
        &core,
        12,
        &[super::DirectorySnapshotShare {
            id: "srv-del".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_del_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Read,
            writes_paused: true,
            version: 12,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db.get_share("srv-del")?.unwrap();
        assert_eq!(
            s.acl.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["alice@example.com", "bob@example.com", "carol@example.com"],
            "pause-promoted Gen-2 delayed ACK must retain Gen-2 digest so v12 snapshot preserves Gen-3's Carol"
        );
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &t_del_ack)?
            .unwrap();
        assert_eq!(p.expected_version, Some(12));
    }

    // Reconciliation intersection creating a new pending upsert generation MUST record the
    // intersected policy digest so publishing it -> adding Carol -> receiving its snapshot
    // recognizes the acknowledged policy and preserves Carol!
    let t_int = create_thread(&core, "Intersection gen preserves subsequent Carol edit")?;
    let _ = super::apply_directory_reconciliation(
        &core,
        14,
        &[super::DirectorySnapshotShare {
            id: "srv-int".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_int.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into(), "bob@example.com".into()],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 14,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    // Locally remove Carol-like/extra? Narrow locally to Alice + Dave while remote removes Dave/Bob -> intersection = Alice only!
    TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_share(UpsertShareInput {
        id: Some("srv-int".into()),
        target_kind: ShareTargetKind::Thread,
        target_id: t_int.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Emails,
        permission: SharePermission::Read,
        writes_paused: false,
        acl: vec![
            super::AclRecipient {
                kind: RecipientKind::Email,
                id: "alice@example.com".into(),
            },
            super::AclRecipient {
                kind: RecipientKind::Email,
                id: "bob@example.com".into(),
            },
            super::AclRecipient {
                kind: RecipientKind::Email,
                id: "dave@example.com".into(),
            },
        ],
    })?;
    let _ = super::apply_directory_reconciliation(
        &core,
        15,
        &[super::DirectorySnapshotShare {
            id: "srv-int".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_int.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 15,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        // Intersected generation (Alice only) is ACK'd at v16, then user adds Carol before v16 snapshot arrives!
        let int_gen = db
            .directory_pending_state(ShareTargetKind::Thread, &t_int)?
            .unwrap()
            .pending_gen;
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &t_int,
            int_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-int".into()),
                version: Some(16),
                revoked_version: None,
            }),
            "upsert",
        )?);
        db.upsert_share(UpsertShareInput {
            id: Some("srv-int".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_int.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "carol@example.com".into(),
                },
            ],
        })?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        16,
        &[super::DirectorySnapshotShare {
            id: "srv-int".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_int.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            emails: vec!["alice@example.com".into()],
            permission: SharePermission::Read,
            writes_paused: false,
            version: 16,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db.get_share("srv-int")?.unwrap();
        assert_eq!(
            s.acl.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["alice@example.com", "carol@example.com"],
            "reconciliation-intersected generation must preserve policy digest so Carol survives v16 snapshot"
        );
    }

    // P2 advisory follow-up: enable `PRAGMA recursive_triggers = ON` on the
    // `TeamSharingDb` connection itself, prove ordinary `team_meta` upserts (`write_meta`) NEVER
    // fire the cleanup triggers, and prove deleting `host_id` DOES fire BOTH
    // `dir_share_versions_clear_on_reset` and `hosted_peer_relays_clear_on_reset`!
    let t_trig = create_thread(&core, "Recursive triggers safety thread")?;
    let t_trig2 = create_thread(&core, "Recursive triggers second thread")?;
    {
        let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.exec_batch_for_test("PRAGMA recursive_triggers = ON;")?;
        db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_trig.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        let dummy_peer = SecretKey::generate().public().to_string();
        db.upsert_hosted_peer_relays(&dummy_peer, &["https://relay.example/".into()])?;
        // A second share upsert calls `write_meta('share_set_version', ...)` ON THIS SAME CONNECTION
        // with `recursive_triggers = ON`; it MUST NOT wipe `directory_share_versions` or `hosted_peer_relays`!
        db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_trig2.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_trig)?
                .is_some(),
            "updating team_meta via write_meta with recursive_triggers=ON must never fire AFTER DELETE trigger"
        );
        assert_eq!(
            db.hosted_peer_relays(&dummy_peer)?,
            vec!["https://relay.example/".to_owned()]
        );
        // Deleting `host_id` on this connection MUST fire BOTH cleanup triggers!
        db.exec_batch_for_test(&format!(
            "DELETE FROM team_meta WHERE key = 'host_id'; INSERT INTO team_meta(key, value) VALUES('host_id', '{}');",
            core.state.host
        ))?;
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_trig)?
                .is_none(),
            "deleting host_id must fire dir_share_versions_clear_on_reset"
        );
        assert!(
            db.hosted_peer_relays(&dummy_peer)?.is_empty(),
            "deleting host_id must fire hosted_peer_relays_clear_on_reset"
        );
    }

    // `clear_history_preserving_identity` wipes all shares and directory tracking rows
    // cleanly while preserving host identity (Coordinator-side revocation on history clear
    // ships in PR 3b-2c alongside the HTTP directory client).
    super::on_clear_local_history(dir.path(), true)?;
    assert!(
        !TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .has_any_shares()?
    );
    Ok(())
}

#[tokio::test]
async fn directory_rpcs_default_off_org_to_peers_revoke_and_pending_mutation_flush() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let root = dir.path().to_path_buf();
    let revokes = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let upserts = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let fail_mut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let lost_ack_upsert = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fail_sync = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let block_mut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut_entered = Arc::new(tokio::sync::Notify::new());
    let mut_release = Arc::new(tokio::sync::Notify::new());
    let syncs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server_shares = Arc::new(parking_lot::Mutex::new(std::collections::BTreeMap::<
        String,
        super::DirectorySnapshotShare,
    >::new()));
    let server_ver = Arc::new(std::sync::atomic::AtomicI64::new(41));
    let next_srv_id = Arc::new(std::sync::atomic::AtomicUsize::new(1));

    struct MockDir {
        root: std::path::PathBuf,
        revokes: Arc<parking_lot::Mutex<Vec<String>>>,
        upserts: Arc<parking_lot::Mutex<Vec<String>>>,
        fail_mut: Arc<std::sync::atomic::AtomicBool>,
        lost_ack_upsert: Arc<std::sync::atomic::AtomicBool>,
        fail_sync: Arc<std::sync::atomic::AtomicBool>,
        block_mut: Arc<std::sync::atomic::AtomicBool>,
        mut_entered: Arc<tokio::sync::Notify>,
        mut_release: Arc<tokio::sync::Notify>,
        syncs: Arc<std::sync::atomic::AtomicUsize>,
        server_shares: Arc<
            parking_lot::Mutex<std::collections::BTreeMap<String, super::DirectorySnapshotShare>>,
        >,
        server_ver: Arc<std::sync::atomic::AtomicI64>,
        next_srv_id: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl super::TeamDirectory for MockDir {
        fn id(&self) -> &'static str {
            "mock-dir-3b2a"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.root
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn sync_share_mutation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            op: super::DirectoryShareMutation,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<super::DirectoryMutationAck>>>
        {
            let fail = self.fail_mut.load(Ordering::SeqCst);
            let lost_ack = self.lost_ack_upsert.load(Ordering::SeqCst);
            let block = self.block_mut.load(Ordering::SeqCst);
            let entered = self.mut_entered.clone();
            let release = self.mut_release.clone();
            let upserts = self.upserts.clone();
            let revokes = self.revokes.clone();
            let server_shares = self.server_shares.clone();
            let server_ver = self.server_ver.clone();
            let next_srv_id = self.next_srv_id.clone();
            Box::pin(async move {
                if block {
                    entered.notify_one();
                    release.notified().await;
                }
                if fail && !lost_ack {
                    return Err(anyhow::anyhow!("offline"));
                }
                let ack = match op {
                    super::DirectoryShareMutation::Upsert {
                        share,
                        expected_version,
                        ..
                    } => {
                        let mut srv = server_shares.lock();
                        let existing = srv.values().find(|s| {
                            s.target_kind == share.target_kind && s.target_id == share.target_id
                        });
                        if let Some(ex) = existing
                            && expected_version != Some(ex.version)
                        {
                            return Err(anyhow::anyhow!(
                                "409 conflict: expected {:?}, server at {}",
                                expected_version,
                                ex.version
                            ));
                        }
                        let ver = server_ver.fetch_add(1, Ordering::SeqCst) + 1;
                        let sid = existing.map(|s| s.id.clone()).unwrap_or_else(|| {
                            let n = next_srv_id.fetch_add(1, Ordering::SeqCst);
                            format!("srv-share-{n}")
                        });
                        let now = chrono::Utc::now().timestamp_millis();
                        srv.insert(
                            sid.clone(),
                            super::DirectorySnapshotShare {
                                id: sid.clone(),
                                target_kind: share.target_kind,
                                target_id: share.target_id.clone(),
                                host_ids: share.host_ids.clone(),
                                audience_kind: share.audience_kind,
                                emails: share.acl.iter().map(|r| r.id.clone()).collect(),
                                permission: share.permission,
                                writes_paused: share.writes_paused,
                                version: ver,
                                created_at_ms: now,
                                updated_at_ms: now,
                            },
                        );
                        drop(srv);
                        upserts.lock().push(share.target_id);
                        if lost_ack {
                            return Err(anyhow::anyhow!("lost create ack"));
                        }
                        Some(super::DirectoryMutationAck {
                            share_id: Some(sid),
                            version: Some(ver),
                            revoked_version: None,
                        })
                    }
                    super::DirectoryShareMutation::Pause {
                        share_id,
                        writes_paused,
                        expected_version,
                    } => {
                        let mut srv = server_shares.lock();
                        let Some(entry) = srv.get_mut(&share_id) else {
                            return Err(anyhow::anyhow!("404 share not found: {share_id}"));
                        };
                        if !writes_paused && expected_version != Some(entry.version) {
                            return Err(anyhow::anyhow!(
                                "409 conflict: unpause expected {:?}, server at {}",
                                expected_version,
                                entry.version
                            ));
                        }
                        let ver = server_ver.fetch_add(1, Ordering::SeqCst) + 1;
                        entry.writes_paused = writes_paused;
                        entry.version = ver;
                        Some(super::DirectoryMutationAck {
                            share_id: None,
                            version: Some(ver),
                            revoked_version: None,
                        })
                    }
                    super::DirectoryShareMutation::Revoke { share_id } => {
                        if fail {
                            return Err(anyhow::anyhow!("offline"));
                        }
                        let mut srv = server_shares.lock();
                        if srv.remove(&share_id).is_none() {
                            return Err(anyhow::anyhow!("404 share not found: {share_id}"));
                        }
                        let ver = server_ver.fetch_add(1, Ordering::SeqCst) + 1;
                        revokes.lock().push(share_id);
                        Some(super::DirectoryMutationAck {
                            share_id: None,
                            version: None,
                            revoked_version: Some(ver),
                        })
                    }
                };
                Ok(ack)
            })
        }
        fn sync_now<'a>(
            &'a self,
            core: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<super::DirectorySyncStatus>> {
            self.syncs.fetch_add(1, Ordering::SeqCst);
            if self.fail_sync.load(Ordering::SeqCst) {
                return Box::pin(async { Err(anyhow::anyhow!("directory sync down")) });
            }
            let ver = self.server_ver.load(Ordering::SeqCst);
            let live: Vec<super::DirectorySnapshotShare> =
                self.server_shares.lock().values().cloned().collect();
            Box::pin(async move {
                super::apply_directory_reconciliation(core, ver, &live, &[]).await?;
                Ok(self.status(core))
            })
        }
    }
    struct MockMod(Arc<MockDir>);
    impl crate::modules::ExtensionModule for MockMod {
        fn id(&self) -> &'static str {
            "mock-dir-3b2a-mod"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }
    let _ = crate::modules::register(Arc::new(MockMod(Arc::new(MockDir {
        root: root.clone(),
        revokes: revokes.clone(),
        upserts: upserts.clone(),
        fail_mut: fail_mut.clone(),
        lost_ack_upsert: lost_ack_upsert.clone(),
        fail_sync: fail_sync.clone(),
        block_mut: block_mut.clone(),
        mut_entered: mut_entered.clone(),
        mut_release: mut_release.clone(),
        syncs: syncs.clone(),
        server_shares: server_shares.clone(),
        server_ver: server_ver.clone(),
        next_srv_id: next_srv_id.clone(),
    }))));

    let wait_pending = |root: &std::path::Path, tid: &str, want_pending: bool| {
        let root = root.to_path_buf();
        let tid = tid.to_owned();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let is_p = TeamSharingDb::open_if_exists_read_only(&root)?
                    .and_then(|db| {
                        db.directory_pending_state(ShareTargetKind::Thread, &tid)
                            .ok()
                            .flatten()
                    })
                    .is_some();
                if is_p == want_pending {
                    return Ok::<(), anyhow::Error>(());
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for pending={want_pending} on {tid}"
                );
                tokio::task::yield_now().await;
            }
        }
    };

    // Default OFF: status reports disabled, sync refused, zero directory calls.
    let st_off = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.directory.status".into(),
            params: json!({}),
        },
        None,
    )
    .await?;
    assert_eq!(st_off["hostedDirectoryEnabled"], false);
    assert!(
        handle_in(
            &core,
            Actor::User,
            Request::Backend {
                method: "team.directory.sync".into(),
                params: json!({}),
            },
            None,
        )
        .await
        .is_err()
    );
    assert_eq!(syncs.load(Ordering::SeqCst), 0);

    // P2-4: Enable + simulate a HUNG Coordinator -> `upsert_live` MUST return immediately without
    // awaiting the network, then release the gate and wait for background ACK to settle!
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    block_mut.store(true, Ordering::SeqCst);
    let t = create_thread(&core, "Switch thread")?;
    let org_share = tokio::time::timeout(
        Duration::from_secs(5),
        rpcs::upsert_live(
            &core,
            None,
            UpsertShareInput {
                id: None,
                target_kind: ShareTargetKind::Thread,
                target_id: t.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                permission: SharePermission::Read,
                writes_paused: false,
                acl: vec![],
            },
            None,
        ),
    )
    .await
    .expect("upsert_live must NOT wait on a hung Coordinator")?
    .0;
    // Wait for background task to enter MockDir, then release it and wait for ACK!
    tokio::time::timeout(Duration::from_secs(2), mut_entered.notified())
        .await
        .expect("background publish must reach MockDir");
    block_mut.store(false, Ordering::SeqCst);
    mut_release.notify_one();
    wait_pending(dir.path(), &t, false).await?;

    // Revoking while offline marks pending, then `team.directory.sync` flushes Revoke!
    fail_mut.store(true, Ordering::SeqCst);
    let _ = rpcs::revoke_live(&core, &org_share.id).await?;
    assert!(revokes.lock().is_empty());
    assert!(
        !TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .list_pending_directory_sync()?
            .is_empty()
    );

    // P2-2: Explicit `team.directory.sync` MUST return Err (and increment `directory_sync_err`,
    // NOT `directory_sync_ok`) when flushing a pending mutation fails even if `sync_now` succeeds!
    let ok_before_fail_flush = super::shared_metrics(dir.path())
        .snapshot()
        .directory_sync_ok;
    let err_before_fail_flush = super::shared_metrics(dir.path())
        .snapshot()
        .directory_sync_err;
    assert!(
        handle_in(
            &core,
            Actor::User,
            Request::Backend {
                method: "team.directory.sync".into(),
                params: json!({}),
            },
            None,
        )
        .await
        .is_err(),
        "team.directory.sync must fail when pending revoke publication fails even if sync_now succeeds"
    );
    assert_eq!(
        super::shared_metrics(dir.path())
            .snapshot()
            .directory_sync_ok,
        ok_before_fail_flush,
        "failed mutation flush must NOT increment directory_sync_ok"
    );
    assert!(
        super::shared_metrics(dir.path())
            .snapshot()
            .directory_sync_err
            > err_before_fail_flush,
        "failed mutation flush must increment directory_sync_err"
    );

    fail_mut.store(false, Ordering::SeqCst);
    let synced = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.directory.sync".into(),
            params: json!({}),
        },
        None,
    )
    .await?;
    assert!(
        synced["directories"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["id"] == "mock-dir-3b2a")
    );
    // Revoke MUST address the Coordinator's authoritative server-generated ID (`srv-share-1`),
    // NOT the local UUID (`org_share.id`)!
    assert_eq!(revokes.lock().as_slice(), &["srv-share-1".to_owned()]);
    // P3-2: Verify `directory_sync_ok` incremented for every available directory and
    // `directory_sync_err` increments on failure!
    let ok_count = synced["directories"].as_array().unwrap().len() as u64;
    assert!(ok_count >= 1);
    assert_eq!(
        super::shared_metrics(dir.path())
            .snapshot()
            .directory_sync_ok,
        ok_before_fail_flush + ok_count
    );
    let err_before_sync_down = super::shared_metrics(dir.path())
        .snapshot()
        .directory_sync_err;
    fail_sync.store(true, Ordering::SeqCst);
    assert!(
        handle_in(
            &core,
            Actor::User,
            Request::Backend {
                method: "team.directory.sync".into(),
                params: json!({}),
            },
            None,
        )
        .await
        .is_err()
    );
    assert_eq!(
        super::shared_metrics(dir.path())
            .snapshot()
            .directory_sync_err,
        err_before_sync_down + 1
    );
    fail_sync.store(false, Ordering::SeqCst);

    // Failed publication claim MUST prevent outbound publish so never-published shortcut on
    // subsequent revocation stays truthful; once a durable claim succeeds, a lost create ACK
    // STILL forces a remote revoke on subsequent revocation!
    let upserts_before = upserts.lock().len();
    let revokes_before = revokes.lock().len();
    {
        let raw = rusqlite::Connection::open(dir.path().join(super::db::DB_FILE))?;
        raw.execute_batch(
            "CREATE TRIGGER test_fail_claim BEFORE UPDATE OF ever_published ON directory_share_versions WHEN NEW.ever_published=1 BEGIN SELECT RAISE(ABORT,'injected claim failure'); END;",
        )?;
    }
    let t_claim = create_thread(&core, "Failed claim thread")?;
    let claimed_share = rpcs::upsert_live(
        &core,
        None,
        UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_claim.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        },
        None,
    )
    .await?
    .0;
    assert!(
        handle_in(
            &core,
            Actor::User,
            Request::Backend {
                method: "team.directory.sync".into(),
                params: json!({}),
            },
            None,
        )
        .await
        .is_err(),
        "team.directory.sync must propagate durable publish claim failure"
    );
    assert_eq!(
        upserts.lock().len(),
        upserts_before,
        "claim_directory_publish failure must prevent outbound publish on both upsert_live and sync"
    );
    // Revoke while `test_fail_claim` is still active (revoke never sets `ever_published=1`),
    // so any late background task cannot race past the trigger: because nothing was ever
    // published, the never-published shortcut clears pending state with zero remote revokes.
    let _ = rpcs::revoke_live(&core, &claimed_share.id).await?;
    {
        let raw = rusqlite::Connection::open(dir.path().join(super::db::DB_FILE))?;
        raw.execute_batch("DROP TRIGGER test_fail_claim;")?;
    }
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .directory_pending_state(ShareTargetKind::Thread, &t_claim)?
            .is_none(),
        "unclaimed share revocation must take never-published shortcut"
    );
    assert_eq!(revokes.lock().len(), revokes_before);

    // Case A: Claimed first publish FAILS before reaching Coordinator (never stored on server)
    // -> revoke -> `team.directory.sync` confirms absence via `/shares/mine` and clears cleanly
    // with ZERO 404 delete loops!
    fail_mut.store(true, Ordering::SeqCst);
    block_mut.store(true, Ordering::SeqCst);
    let revokes_before_failed_create = revokes.lock().len();
    let t_failed_create = create_thread(&core, "Failed first create recovery thread")?;
    let failed_share = rpcs::upsert_live(
        &core,
        None,
        UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_failed_create.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        },
        None,
    )
    .await?
    .0;
    tokio::time::timeout(Duration::from_secs(2), mut_entered.notified())
        .await
        .expect("durable claim must precede MockDir entry");
    block_mut.store(false, Ordering::SeqCst);
    mut_release.notify_one();
    let _ = rpcs::revoke_live(&core, &failed_share.id).await?;
    fail_mut.store(false, Ordering::SeqCst);
    let _ = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.directory.sync".into(),
            params: json!({}),
        },
        None,
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .directory_pending_state(ShareTargetKind::Thread, &t_failed_create)?
            .is_none(),
        "authoritative snapshot confirming absent first create must clear pending revoke without 404"
    );
    assert_eq!(revokes.lock().len(), revokes_before_failed_create);

    // Case B: Claimed first publish SUCCEEDS on Coordinator (allocated server ID `srv-share-*`)
    // with LOST create ACK -> revoke -> `team.directory.sync` discovers real server ID via
    // `/shares/mine` and flushes `Revoke(srv-share-*)` cleanly in the same sync!
    lost_ack_upsert.store(true, Ordering::SeqCst);
    block_mut.store(true, Ordering::SeqCst);
    let t_lost_ack = create_thread(&core, "Durable claim lost ACK thread")?;
    let lost_share = rpcs::upsert_live(
        &core,
        None,
        UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_lost_ack.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        },
        None,
    )
    .await?
    .0;
    tokio::time::timeout(Duration::from_secs(2), mut_entered.notified())
        .await
        .expect("durable claim must precede MockDir entry");
    block_mut.store(false, Ordering::SeqCst);
    mut_release.notify_one();
    let _ = rpcs::revoke_live(&core, &lost_share.id).await?;
    let p_rev = TeamSharingDb::open_if_exists_read_only(dir.path())?
        .unwrap()
        .directory_pending_state(ShareTargetKind::Thread, &t_lost_ack)?
        .expect("durably claimed share with lost create ACK must keep pending revoke");
    assert_eq!(p_rev.pending_kind, "revoke");
    assert!(p_rev.remote_share_id.is_empty());
    lost_ack_upsert.store(false, Ordering::SeqCst);
    let _ = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.directory.sync".into(),
            params: json!({}),
        },
        None,
    )
    .await?;
    assert!(
        revokes
            .lock()
            .last()
            .is_some_and(|id| id.starts_with("srv-share-")),
        "lost-ACK revoke must discover and delete the Coordinator's server-generated ID"
    );
    assert!(
        server_shares.lock().is_empty(),
        "Coordinator must have zero leaked shares after lost-ACK revoke sync"
    );
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir.path())?
            .unwrap()
            .directory_pending_state(ShareTargetKind::Thread, &t_lost_ack)?
            .is_none()
    );

    // P3 serialization guard: rapid create + immediate revoke on the same target MUST execute
    // serially (never letting Revoke overtake an in-flight Upsert to the Coordinator!).
    block_mut.store(true, Ordering::SeqCst);
    let revokes_before_serial = revokes.lock().len();
    let t_serial = create_thread(&core, "Serialized create then revoke thread")?;
    let serial_share = rpcs::upsert_live(
        &core,
        None,
        UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_serial.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        },
        None,
    )
    .await?
    .0;
    // Wait until Upsert has acquired the per-target lock and entered MockDir.
    tokio::time::timeout(Duration::from_secs(2), mut_entered.notified())
        .await
        .expect("serial upsert must enter MockDir first");
    // Revoke immediately while Upsert is still in flight!
    let _ = rpcs::revoke_live(&core, &serial_share.id).await?;
    // Revoke MUST NOT have entered MockDir yet because per-target lock serializes it behind Upsert!
    tokio::task::yield_now().await;
    assert_eq!(
        revokes.lock().len(),
        revokes_before_serial,
        "revoke must wait behind in-flight upsert on the same target"
    );
    // Release Upsert -> ACK records server ID -> THEN Revoke runs and deletes that exact server ID!
    block_mut.store(false, Ordering::SeqCst);
    mut_release.notify_one();
    wait_pending(dir.path(), &t_serial, false).await?;
    assert_eq!(
        revokes.lock().len(),
        revokes_before_serial + 1,
        "revoke must run strictly after upsert finishes"
    );
    assert!(
        revokes
            .lock()
            .last()
            .is_some_and(|id| id.starts_with("srv-share-")),
        "serialized revoke must address the server ID returned by the completed upsert"
    );
    assert!(server_shares.lock().is_empty());

    // End-to-end 409 conflict -> reconcile -> automatic retry through `team.directory.sync`:
    // Publish Emails share [alice, bob, carol], simulate another host removing carol on server
    // (bumping server version), locally remove bob (stale expected_version -> 409), then call
    // `team.directory.sync` -> Pass 1 hits 409, `sync_now` intersects to [alice] and rebases
    // `expected_version`, Pass 2 retries and converges server + local to [alice]!
    let t_cas = create_thread(&core, "End-to-end 409 CAS conflict retry thread")?;
    let cas_share = rpcs::upsert_live(
        &core,
        None,
        UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_cas.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "bob@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "carol@example.com".into(),
                },
            ],
        },
        None,
    )
    .await?
    .0;
    wait_pending(dir.path(), &t_cas, false).await?;
    // Simulate remote edit on Coordinator removing carol and bumping server version!
    {
        let mut srv = server_shares.lock();
        let entry = srv
            .values_mut()
            .find(|s| s.target_id == t_cas)
            .expect("CAS share must be live on MockDir");
        entry.emails = vec!["alice@example.com".into(), "bob@example.com".into()];
        entry.version = server_ver.fetch_add(1, Ordering::SeqCst) + 1;
    }
    // Local edit removes bob while offline/stale (expected_version is now behind server -> 409!).
    fail_mut.store(true, Ordering::SeqCst);
    let _ = rpcs::upsert_live(
        &core,
        None,
        UpsertShareInput {
            id: Some(cas_share.id.clone()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_cas.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "alice@example.com".into(),
                },
                super::AclRecipient {
                    kind: RecipientKind::Email,
                    id: "carol@example.com".into(),
                },
            ],
        },
        None,
    )
    .await?;
    fail_mut.store(false, Ordering::SeqCst);
    // One `team.directory.sync` call hits 409 on Pass 1, reconciles intersection [alice], and
    // converges on Pass 2 with 200 OK!
    let _ = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.directory.sync".into(),
            params: json!({}),
        },
        None,
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let s = db
            .get_share_by_target(ShareTargetKind::Thread, &t_cas)?
            .unwrap();
        assert_eq!(
            s.acl.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["alice@example.com"]
        );
        assert!(
            db.directory_pending_state(ShareTargetKind::Thread, &t_cas)?
                .is_none()
        );
        let srv = server_shares.lock();
        let srv_s = srv.values().find(|s| s.target_id == t_cas).unwrap();
        assert_eq!(srv_s.emails, vec!["alice@example.com".to_owned()]);
        // Post-Pass-2 reconciliation MUST already have aligned `team_shares.id` and `applied_version`
        // with the Coordinator so an external read with the server's share ID and version succeeds
        // IMMEDIATELY after this single `team.directory.sync` call!
        assert_eq!(s.id, srv_s.id);
        assert!(db.applied_version()? >= srv_s.version);
        let staff_alice = super::ExternalCallerIdentity::hosted_staff(
            SecretKey::generate().public().to_string(),
            "alice@example.com",
            "example.com",
            Some("example.com"),
        );
        let auth = super::evaluate_share_access(
            &core.state.reader.lock(),
            &db,
            &core.state.config.lock().team_sharing,
            super::ShareAccessRequest {
                caller: &staff_alice,
                share_id: &srv_s.id,
                target_thread_id: &t_cas,
                mode: super::ExternalAccessMode::Read,
                min_share_set_version: Some(srv_s.version),
            },
        )?;
        assert!(
            auth.is_ok(),
            "external read with server share_id & version must succeed immediately after one sync"
        );
    }

    // Lost create ACK recovery -> edit -> ONE `team.directory.sync` -> external read using the
    // Coordinator's server-generated share ID & version MUST succeed immediately!
    lost_ack_upsert.store(true, Ordering::SeqCst);
    block_mut.store(true, Ordering::SeqCst);
    let t_lost_read = create_thread(&core, "Lost create ACK recovery then external read")?;
    let local_lost = rpcs::upsert_live(
        &core,
        None,
        UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_lost_read.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "alice@example.com".into(),
            }],
        },
        None,
    )
    .await?
    .0;
    tokio::time::timeout(Duration::from_secs(2), mut_entered.notified())
        .await
        .expect("lost-ack create must enter MockDir");
    block_mut.store(false, Ordering::SeqCst);
    mut_release.notify_one();
    // Wait briefly for the lost-ack error to finish and release the per-target lock, then edit!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server_shares
        .lock()
        .values()
        .all(|s| s.target_id != t_lost_read)
    {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    lost_ack_upsert.store(false, Ordering::SeqCst);
    fail_mut.store(true, Ordering::SeqCst);
    let _ = rpcs::upsert_live(
        &core,
        None,
        UpsertShareInput {
            id: Some(local_lost.id.clone()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_lost_read.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "alice@example.com".into(),
            }],
        },
        None,
    )
    .await?;
    fail_mut.store(false, Ordering::SeqCst);
    // Single `team.directory.sync`: Pass 1 hits 409, sync_now rebases, Pass 2 publishes Write,
    // post-Pass-2 sync_now aligns local `team_shares.id` and `applied_version`!
    let _ = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.directory.sync".into(),
            params: json!({}),
        },
        None,
    )
    .await?;
    {
        let srv = server_shares.lock();
        let srv_s = srv.values().find(|s| s.target_id == t_lost_read).unwrap();
        let db = TeamSharingDb::open_if_exists_read_only(dir.path())?.unwrap();
        let local = db
            .get_share_by_target(ShareTargetKind::Thread, &t_lost_read)?
            .unwrap();
        assert_eq!(local.id, srv_s.id);
        assert!(db.applied_version()? >= srv_s.version);
        let staff_alice = super::ExternalCallerIdentity::hosted_staff(
            SecretKey::generate().public().to_string(),
            "alice@example.com",
            "example.com",
            Some("example.com"),
        );
        assert!(
            super::evaluate_share_access(
                &core.state.reader.lock(),
                &db,
                &core.state.config.lock().team_sharing,
                super::ShareAccessRequest {
                    caller: &staff_alice,
                    share_id: &srv_s.id,
                    target_thread_id: &t_lost_read,
                    mode: super::ExternalAccessMode::Read,
                    min_share_set_version: Some(srv_s.version),
                },
            )?
            .is_ok(),
            "external read with Coordinator server share_id & version MUST succeed after one sync"
        );
    }

    // Discovery-only TeamDirectory (default `sync_share_mutation` returning `Ok(None)`) MUST NOT
    // silently clear `local_pending` when no publishing provider is available!
    let dir_ro = tempfile::tempdir()?;
    let core_ro = core_at(dir_ro.path())?;
    struct DiscoveryOnlyDir(std::path::PathBuf);
    impl super::TeamDirectory for DiscoveryOnlyDir {
        fn id(&self) -> &'static str {
            "mock-discovery-only-3b2a"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.0
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(vec![]) })
        }
    }
    struct DiscoveryOnlyMod(Arc<DiscoveryOnlyDir>);
    impl crate::modules::ExtensionModule for DiscoveryOnlyMod {
        fn id(&self) -> &'static str {
            "mock-discovery-only-3b2a-mod"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }
    let _ = crate::modules::register(Arc::new(DiscoveryOnlyMod(Arc::new(DiscoveryOnlyDir(
        dir_ro.path().to_path_buf(),
    )))));
    core_ro
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let t_ro = create_thread(&core_ro, "Discovery-only pending thread")?;
    let _ = rpcs::upsert_live(
        &core_ro,
        None,
        UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_ro.clone(),
            host_ids: vec![core_ro.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        },
        None,
    )
    .await?;
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir_ro.path())?
            .unwrap()
            .directory_pending_state(ShareTargetKind::Thread, &t_ro)?
            .is_some(),
        "discovery-only provider returning Ok(None) must never clear local_pending"
    );
    Ok(())
}

fn test_ed25519_jwks_and_signer() -> (jsonwebtoken::EncodingKey, String, serde_json::Value) {
    use base64::Engine as _;
    const PKCS8_PREFIX: [u8; 16] = [
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    let sk = SecretKey::generate();
    let mut der = Vec::with_capacity(48);
    der.extend_from_slice(&PKCS8_PREFIX);
    der.extend_from_slice(&sk.to_bytes());
    let x = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sk.public().as_bytes());
    let kid = "test-kid-1".to_owned();
    let jwks = json!({
        "keys": [{ "kty": "OKP", "crv": "Ed25519", "kid": kid, "x": x }]
    });
    (jsonwebtoken::EncodingKey::from_ed_der(&der), kid, jwks)
}

#[expect(clippy::too_many_arguments, reason = "explicit JWT test claim builder")]
fn sign_test_attest(
    enc: &jsonwebtoken::EncodingKey,
    kid: &str,
    typ: &str,
    iss: &str,
    aud: &str,
    email: &str,
    domain: &str,
    ep: &str,
    exp: i64,
    nbf: Option<i64>,
) -> String {
    let mut hdr = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
    hdr.typ = Some(typ.to_owned());
    hdr.kid = Some(kid.to_owned());
    let mut claims = json!({
        "iss": iss,
        "aud": aud,
        "sub": "sub-user-1",
        "owner_subject": "sub-user-1",
        "session_id": "sess-1",
        "email": email,
        "company_domain": domain,
        "endpoint_id": ep,
        "iat": exp - 900,
        "exp": exp,
        "jti": "jti-1",
    });
    if let Some(nbf) = nbf {
        claims["nbf"] = json!(nbf);
    }
    jsonwebtoken::encode(&hdr, &claims, enc).expect("encode test attest jwt")
}

#[test]
fn endpoint_proof_ed25519_and_attestation_jwt_verification_reject_invalid_tokens() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let (ep_hex, sig_hex) =
        super::sign_endpoint_proof(dir.path(), "host-a", "owner-1", "sess-1", now_ms)?;
    assert_eq!(ep_hex.len(), 64);
    assert_eq!(sig_hex.len(), 128);
    let ep: super::EndpointId = ep_hex.parse()?;
    let mut sig_bytes = [0u8; 64];
    hex::decode_to_slice(&sig_hex, &mut sig_bytes)?;
    let msg = format!("river-pilot-team-host-v1\nowner-1\nsess-1\nhost-a\n{ep_hex}\n{now_ms}");
    let sig = river_pilot_net::iroh::Signature::from_bytes(&sig_bytes);
    ep.verify(msg.as_bytes(), &sig)
        .expect("Ed25519 host proof must verify strictly against EndpointId");
    assert!(
        super::sign_endpoint_proof(dir.path(), "host-a", "bad\nsub", "sess-1", now_ms).is_err()
    );
    assert!(super::sign_endpoint_proof(dir.path(), "", "owner-1", "sess-1", now_ms).is_err());

    let (enc, kid, jwks) = test_ed25519_jwks_and_signer();
    let iss = "https://directory.example/team";
    let now_s = chrono::Utc::now().timestamp();
    let ok_tok = sign_test_attest(
        &enc,
        &kid,
        "river-pilot-team-attest+jwt",
        iss,
        "river-pilot-team-v1",
        "bob@example.com",
        "example.com",
        &ep_hex,
        now_s + 600,
        None,
    );
    let verified =
        super::verify_team_attest_jwt(&ok_tok, &jwks, &[iss], &ep_hex, Some("example.com"), now_s)?;
    assert!(verified.caller.verified_org);
    assert_eq!(verified.caller.email.as_deref(), Some("bob@example.com"));

    let cross_domain =
        super::verify_team_attest_jwt(&ok_tok, &jwks, &[iss], &ep_hex, Some("other.com"), now_s)?;
    assert!(!cross_domain.caller.verified_org);

    // Empty allowed_issuers, expired, future nbf, wrong endpoint, wrong aud, wrong typ, wrong iss, unknown kid, tampered.
    assert!(
        super::verify_team_attest_jwt(&ok_tok, &jwks, &[], &ep_hex, Some("example.com"), now_s)
            .is_err()
    );
    let expired = sign_test_attest(
        &enc,
        &kid,
        "river-pilot-team-attest+jwt",
        iss,
        "river-pilot-team-v1",
        "bob@example.com",
        "example.com",
        &ep_hex,
        now_s - 1,
        None,
    );
    let exp_err =
        super::verify_team_attest_jwt(&expired, &jwks, &[iss], &ep_hex, Some("example.com"), now_s)
            .unwrap_err();
    assert!(
        exp_err.is::<super::TeamAttestationExpired>(),
        "valid signature + matching endpoint expired token must return typed TeamAttestationExpired, got: {exp_err}"
    );
    let exp_wrong_ep = super::verify_team_attest_jwt(
        &expired,
        &jwks,
        &[iss],
        &"00".repeat(32),
        Some("example.com"),
        now_s,
    )
    .unwrap_err();
    assert!(
        !exp_wrong_ep.is::<super::TeamAttestationExpired>(),
        "expired token bound to a DIFFERENT endpoint must NOT be classified as TeamAttestationExpired"
    );
    let future_nbf = sign_test_attest(
        &enc,
        &kid,
        "river-pilot-team-attest+jwt",
        iss,
        "river-pilot-team-v1",
        "bob@example.com",
        "example.com",
        &ep_hex,
        now_s + 600,
        Some(now_s + 120),
    );
    assert!(
        super::verify_team_attest_jwt(
            &future_nbf,
            &jwks,
            &[iss],
            &ep_hex,
            Some("example.com"),
            now_s
        )
        .is_err()
    );
    let other_ep = SecretKey::generate().public().to_string();
    assert!(
        super::verify_team_attest_jwt(
            &ok_tok,
            &jwks,
            &[iss],
            &other_ep,
            Some("example.com"),
            now_s
        )
        .is_err()
    );
    let wrong_aud = sign_test_attest(
        &enc,
        &kid,
        "river-pilot-team-attest+jwt",
        iss,
        "wrong-service-aud",
        "bob@example.com",
        "example.com",
        &ep_hex,
        now_s + 600,
        None,
    );
    assert!(
        super::verify_team_attest_jwt(
            &wrong_aud,
            &jwks,
            &[iss],
            &ep_hex,
            Some("example.com"),
            now_s
        )
        .is_err()
    );
    let wrong_typ = sign_test_attest(
        &enc,
        &kid,
        "at+jwt",
        iss,
        "river-pilot-team-v1",
        "bob@example.com",
        "example.com",
        &ep_hex,
        now_s + 600,
        None,
    );
    assert!(
        super::verify_team_attest_jwt(
            &wrong_typ,
            &jwks,
            &[iss],
            &ep_hex,
            Some("example.com"),
            now_s
        )
        .is_err()
    );
    assert!(
        super::verify_team_attest_jwt(
            &ok_tok,
            &jwks,
            &["https://evil.example/river-pilot"],
            &ep_hex,
            Some("example.com"),
            now_s,
        )
        .is_err()
    );
    let unknown_kid = sign_test_attest(
        &enc,
        "unknown-kid",
        "river-pilot-team-attest+jwt",
        iss,
        "river-pilot-team-v1",
        "bob@example.com",
        "example.com",
        &ep_hex,
        now_s + 600,
        None,
    );
    assert!(
        super::verify_team_attest_jwt(
            &unknown_kid,
            &jwks,
            &[iss],
            &ep_hex,
            Some("example.com"),
            now_s,
        )
        .unwrap_err()
        .to_string()
        .contains("Unknown attestation kid")
    );
    let mut tampered = ok_tok.clone();
    tampered.push('A');
    assert!(
        super::verify_team_attest_jwt(
            &tampered,
            &jwks,
            &[iss],
            &ep_hex,
            Some("example.com"),
            now_s
        )
        .is_err()
    );
    // Well-formed JWT signed by a different Ed25519 key under the SAME `kid`!
    let (other_enc, _, _) = test_ed25519_jwks_and_signer();
    let wrong_key_same_kid = sign_test_attest(
        &other_enc,
        &kid,
        "river-pilot-team-attest+jwt",
        iss,
        "river-pilot-team-v1",
        "bob@example.com",
        "example.com",
        &ep_hex,
        now_s + 600,
        None,
    );
    assert!(
        super::verify_team_attest_jwt(
            &wrong_key_same_kid,
            &jwks,
            &[iss],
            &ep_hex,
            Some("example.com"),
            now_s,
        )
        .is_err()
    );
    // Excessive attestation lifetime (> 1 hour) must be rejected.
    let too_long = sign_test_attest(
        &enc,
        &kid,
        "river-pilot-team-attest+jwt",
        iss,
        "river-pilot-team-v1",
        "bob@example.com",
        "example.com",
        &ep_hex,
        now_s + 7200,
        None,
    );
    assert!(
        super::verify_team_attest_jwt(
            &too_long,
            &jwks,
            &[iss],
            &ep_hex,
            Some("example.com"),
            now_s
        )
        .unwrap_err()
        .to_string()
        .contains("lifetime")
    );
    Ok(())
}

fn test_daemon_transport(
    c: &crate::app::Core,
    dialer_fn: Arc<dyn Fn() -> Option<river_pilot_net::Dialer> + Send + Sync>,
) -> Arc<IrohTeamTransport> {
    let lease = Arc::new(move || dialer_fn().map(crate::phone_endpoint::TeamDialLease::standalone));
    IrohTeamTransport::with_lease_options(
        c.state.root.clone(),
        c.state.host.clone(),
        Some(c.clone()),
        lease,
        super::OUTBOUND_IDLE_TTL,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn hosted_attestation_p2p_roundtrip_pool_rotation_warp_discovery_and_uv10_fence() -> Result<()>
{
    let dir_a = tempfile::tempdir()?;
    let dir_b = tempfile::tempdir()?;
    let core_a = core_at(dir_a.path())?;
    let core_b = core_at(dir_b.path())?;
    let root_a = dir_a.path().to_path_buf();
    let root_b = dir_b.path().to_path_buf();

    let (enc, kid, jwks) = test_ed25519_jwks_and_signer();
    let iss = "https://directory.example/team";
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    struct MockHostedDir {
        root_a: std::path::PathBuf,
        root_b: std::path::PathBuf,
        enc: Arc<jsonwebtoken::EncodingKey>,
        kid: String,
        jwks: serde_json::Value,
        calls: Arc<std::sync::atomic::AtomicUsize>,
        host_for_alice: parking_lot::Mutex<Option<super::DirectoryHost>>,
        listed_shares: parking_lot::Mutex<Vec<super::DirectoryShare>>,
        fail_mint: std::sync::atomic::AtomicBool,
        mint_email: parking_lot::Mutex<String>,
        mint_exp_offset: std::sync::atomic::AtomicI64,
    }
    impl super::TeamDirectory for MockHostedDir {
        fn id(&self) -> &'static str {
            "mock-hosted-3b2b"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            (core.state.root == self.root_a || core.state.root == self.root_b)
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let out = self.listed_shares.lock().clone();
            Box::pin(async move { Ok(out) })
        }
        fn resolve_owner_hosts<'a>(
            &'a self,
            _: &'a crate::app::Core,
            owner: &'a str,
            _: Option<&'a str>,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryHost>>> {
            let out = if owner == "owner-alice" {
                self.host_for_alice.lock().clone().into_iter().collect()
            } else {
                vec![]
            };
            Box::pin(async move { Ok(out) })
        }
        fn mint_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            ep: super::EndpointId,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<String>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_mint.load(Ordering::SeqCst) {
                return Box::pin(async { Err(anyhow::anyhow!("coordinator temporarily offline")) });
            }
            let email = self.mint_email.lock().clone();
            let offset = self.mint_exp_offset.load(Ordering::SeqCst);
            let tok = sign_test_attest(
                &self.enc,
                &self.kid,
                "river-pilot-team-attest+jwt",
                "https://directory.example/team",
                "river-pilot-team-v1",
                &email,
                "example.com",
                &ep.to_string(),
                chrono::Utc::now().timestamp() + offset,
                None,
            );
            Box::pin(async move { Ok(Some(tok)) })
        }
        fn verify_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            remote: super::EndpointId,
            token: &'a str,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<super::VerifiedAttestation>>>
        {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let res = super::verify_team_attest_jwt(
                token,
                &self.jwks,
                &["https://directory.example/team"],
                &remote.to_string(),
                Some("example.com"),
                chrono::Utc::now().timestamp(),
            )
            .ok();
            Box::pin(async move { Ok(res) })
        }
    }
    struct MockHostedMod(Arc<MockHostedDir>);
    impl crate::modules::ExtensionModule for MockHostedMod {
        fn id(&self) -> &'static str {
            "mock-hosted-3b2b-mod"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }
    let dir_impl = Arc::new(MockHostedDir {
        root_a: root_a.clone(),
        root_b: root_b.clone(),
        enc: Arc::new(enc),
        kid: kid.clone(),
        jwks: jwks.clone(),
        calls: calls.clone(),
        host_for_alice: parking_lot::Mutex::new(None),
        listed_shares: parking_lot::Mutex::new(Vec::new()),
        fail_mint: std::sync::atomic::AtomicBool::new(false),
        mint_email: parking_lot::Mutex::new("bob@example.com".into()),
        mint_exp_offset: std::sync::atomic::AtomicI64::new(600),
    });
    let _ = crate::modules::register(Arc::new(MockHostedMod(dir_impl.clone())));

    // 1. Default OFF: `hosted_directory_enabled == false`, `team_iroh_wanted == false`,
    //    and zero calls reach the directory; inbound attested Hello is rejected.
    assert!(!super::team_iroh_wanted(&core_a));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let key_a = crate::iroh_key::load_or_create(dir_a.path(), &core_a.state.host)?;
    let key_b = crate::iroh_key::load_or_create(dir_b.path(), &core_b.state.host)?;
    let ep_a = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_a.bytes()))
            .protocol(TeamProtocol::for_core(&core_a)),
    )
    .await?;
    let ep_b = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_b.bytes()))
            .protocol(TeamProtocol::for_core(&core_b)),
    )
    .await?;
    let bob_tok = sign_test_attest(
        &dir_impl.enc,
        &kid,
        "river-pilot-team-attest+jwt",
        iss,
        "river-pilot-team-v1",
        "bob@example.com",
        "example.com",
        &ep_b.id().to_string(),
        chrono::Utc::now().timestamp() + 600,
        None,
    );
    {
        let conn_off = timeout(
            WAIT,
            ep_b.dialer().connect(
                river_pilot_net::iroh::EndpointAddr::new(ep_a.id())
                    .with_ip_addr(ep_addr_str(&ep_a).parse()?),
                TEAM_ALPN,
            ),
        )
        .await
        .expect("connect off timed out")?;
        let (mut s, mut r) = timeout(WAIT, conn_off.open_bi()).await.expect("open_bi")?;
        write_frame(
            &mut s,
            &TeamRequest::Hello {
                version: TEAM_WIRE_VERSION,
                host_id: Some(core_b.state.host.clone()),
                attestation: Some(bob_tok.clone()),
                relays: vec!["https://relay.example/".into()],
            },
        )
        .await?;
        let resp: TeamResponse = read_frame(&mut r).await?;
        assert!(matches!(resp, TeamResponse::Error { ref code, .. } if code == "revoked"));
        assert!(shared_metrics(dir_a.path()).snapshot().attestation_rejected >= 1);
    }

    // 2. Pre-3b-2b read-only DB compatibility: `hosted_peer_relays` returns empty Vec cleanly
    //    when opening an older DB lacking the `hosted_peer_relays` table.
    {
        let pre_dir = tempfile::tempdir()?;
        let pre_db = TeamSharingDb::open(pre_dir.path(), "pre-host")?;
        pre_db.exec_batch_for_test("DROP TABLE hosted_peer_relays;")?;
        drop(pre_db);
        let ro = TeamSharingDb::open_if_exists_read_only(pre_dir.path())?.unwrap();
        assert!(ro.hosted_peer_relays(&ep_b.id().to_string())?.is_empty());
    }

    // 3. Opt in on Alice and Bob (NO `team-peers.toml` entry on either side):
    //    Bob presents real EdDSA JWT + relays in Hello, reads Alice's Org share, and Alice
    //    persists Bob's relay hints durably in `hosted_peer_relays`.
    core_a
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    core_b
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    assert!(super::team_iroh_wanted(&core_a));

    let t1 = create_thread(&core_a, "Company roadmap thread")?;
    let share = {
        let mut db = TeamSharingDb::open(dir_a.path(), &core_a.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t1.clone(),
            host_ids: vec![core_a.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        db.set_applied_version(s.version)?;
        s
    };

    let conn = timeout(
        WAIT,
        ep_b.dialer().connect(
            river_pilot_net::iroh::EndpointAddr::new(ep_a.id())
                .with_ip_addr(ep_addr_str(&ep_a).parse()?),
            TEAM_ALPN,
        ),
    )
    .await
    .expect("connect timed out")?;
    let trusted_relay = river_pilot_net::iroh::defaults::prod::default_relay_map()
        .urls::<Vec<_>>()
        .into_iter()
        .next()
        .unwrap()
        .to_string();
    let (mut s, mut r) = timeout(WAIT, conn.open_bi()).await.expect("open_bi 1")?;
    write_frame(
        &mut s,
        &TeamRequest::Hello {
            version: TEAM_WIRE_VERSION,
            host_id: Some(core_b.state.host.clone()),
            attestation: Some(bob_tok.clone()),
            // Only relays in this daemon's own trusted relay map may be persisted (zero SSRF/DNS rebinding).
            relays: vec![
                "https://attacker.example/".into(),
                "https://1.1.1.1/".into(),
                "https://127.0.0.1/".into(),
                "https://[::ffff:127.0.0.1]/".into(),
                "https://localhost/".into(),
                trusted_relay.clone(),
            ],
        },
    )
    .await?;
    let ack: TeamResponse = read_frame(&mut r).await?;
    assert!(matches!(
        ack,
        TeamResponse::HelloAck {
            supports_reply_delivery: true,
            ..
        }
    ));
    assert!(shared_metrics(dir_a.path()).snapshot().attestation_verified >= 1);
    assert_eq!(
        TeamSharingDb::open_if_exists_read_only(dir_a.path())?
            .unwrap()
            .hosted_peer_relays(&ep_b.id().to_string())?,
        vec![trusted_relay]
    );

    // Hosted live-connection cap: unpaired hosted connections are bounded to
    // TEAM_CONNECTIONS_PER_ID (4) live slots per endpoint (with `conn` holding slot 1,
    // 3 more succeed and the 5th is rejected BEFORE welcome with `busy` / `CloseCode::RETRY`).
    let mut cap_conns = Vec::new();
    for i in 0..(river_pilot_net::admission::TEAM_CONNECTIONS_PER_ID - 1) {
        let c = timeout(
            WAIT,
            ep_b.dialer().connect(
                river_pilot_net::iroh::EndpointAddr::new(ep_a.id())
                    .with_ip_addr(ep_addr_str(&ep_a).parse()?),
                TEAM_ALPN,
            ),
        )
        .await
        .expect("cap connect timed out")?;
        let (mut cs, mut cr) = timeout(WAIT, c.open_bi()).await.expect("cap open_bi")?;
        write_frame(
            &mut cs,
            &TeamRequest::Hello {
                version: TEAM_WIRE_VERSION,
                host_id: Some(core_b.state.host.clone()),
                attestation: Some(bob_tok.clone()),
                relays: vec![],
            },
        )
        .await?;
        let ca: TeamResponse = timeout(WAIT, read_frame(&mut cr))
            .await
            .expect("cap ack timed out")?;
        assert!(
            matches!(ca, TeamResponse::HelloAck { .. }),
            "slot {} must be admitted, got {ca:?}",
            i + 2
        );
        cap_conns.push(c);
    }
    {
        let c_over = timeout(
            WAIT,
            ep_b.dialer().connect(
                river_pilot_net::iroh::EndpointAddr::new(ep_a.id())
                    .with_ip_addr(ep_addr_str(&ep_a).parse()?),
                TEAM_ALPN,
            ),
        )
        .await
        .expect("over-cap connect timed out")?;
        let (mut cs, mut cr) = timeout(WAIT, c_over.open_bi())
            .await
            .expect("over-cap open_bi")?;
        write_frame(
            &mut cs,
            &TeamRequest::Hello {
                version: TEAM_WIRE_VERSION,
                host_id: Some(core_b.state.host.clone()),
                attestation: Some(bob_tok),
                relays: vec![],
            },
        )
        .await?;
        let over_resp: TeamResponse = timeout(WAIT, read_frame(&mut cr))
            .await
            .expect("over-cap resp timed out")?;
        assert!(
            matches!(over_resp, TeamResponse::Error { ref code, .. } if code == "busy"),
            "5th concurrent hosted connection must be rejected with busy, got {over_resp:?}"
        );
        assert!(
            shared_metrics(dir_a.path())
                .snapshot()
                .connections_refused_busy
                >= 1
        );
    }
    for c in cap_conns {
        Close::new(river_pilot_net::CloseCode::CANCELLED, "release cap slot").apply(&c);
    }

    let (mut s2, mut r2) = timeout(WAIT, conn.open_bi()).await.expect("open_bi 2")?;
    write_frame(
        &mut s2,
        &TeamRequest::ReadThread {
            share_id: share.id.clone(),
            thread_id: t1.clone(),
            view: ThreadView::Records,
            before: None,
            min_share_set_version: Some(share.version),
        },
    )
    .await?;
    assert!(matches!(
        read_frame::<_, TeamResponse>(&mut r2).await?,
        TeamResponse::Thread(_)
    ));

    // 4. Live kill-switch: disabling `hosted_directory_enabled` immediately rejects the next RPC!
    core_a
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = false;
    let (mut s3, mut r3) = timeout(WAIT, conn.open_bi()).await.expect("open_bi 3")?;
    let _ = write_frame(
        &mut s3,
        &TeamRequest::ListWarpThreads {
            share_id: "any-share".into(),
            min_share_set_version: None,
        },
    )
    .await;
    let closed_or_err = read_frame::<_, TeamResponse>(&mut r3).await;
    assert!(
        closed_or_err.is_err()
            || matches!(closed_or_err, Ok(TeamResponse::Error { ref code, .. }) if code == "revoked")
    );

    // 5. Full client-path E2E: hosted Warp `team_share(op=list)` discovery -> `dir:` routes ->
    //    attestation rotation closes stale pooled conn -> `try_read_ext_thread` &
    //    `try_send_ext_warp(Request)` -> `user_version = 10` on both hosts -> transient mint
    //    outage retries without dropping -> hosted reply delivers and lowers both fences!
    core_a
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let warp_a = core_a
        .state
        .store
        .lock()
        .create_warp("Hosted Roadmap Warp")?;
    let wt_a = create_thread(&core_a, "Hosted Warp Member Thread")?;
    {
        let st = core_a.state.store.lock();
        let mut th = st.thread(&wt_a)?;
        th.warp = Some(warp_a.id.clone());
        th.queue_paused = true;
        st.save_thread(&th)?;
    }
    let warp_share = rpcs::upsert_live(
        &core_a,
        None,
        UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Warp,
            target_id: warp_a.id.clone(),
            host_ids: vec![core_a.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "bob@example.com".into(),
            }],
        },
        None,
    )
    .await?
    .0;
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .set_applied_version(warp_share.version)?;

    let dialer_b = ep_b.dialer();
    let tr_b = test_daemon_transport(&core_b, Arc::new(move || Some(dialer_b.clone())));
    set_external_transport(Some(core_b.state.host.clone()), Some(tr_b.clone()));
    // Multi-host failover: primary host is offline/absent from active host set, while
    // secondary permitted host `core_a.state.host` is active -> both warp discovery and
    // subsequent reads/sends MUST resolve and succeed via the active permitted host
    // (also verifies uppercase endpoint_id normalization!).
    let dir_warp_share = super::DirectoryShare {
        share_id: warp_share.id.clone(),
        owner_id: "owner-alice".into(),
        target_kind: ShareTargetKind::Warp,
        target_id: warp_a.id.clone(),
        title: "Hosted Roadmap Warp".into(),
        summary: None,
        audience_kind: Some(AudienceKind::Emails),
        host_ids: vec!["host-offline-primary".into(), core_a.state.host.clone()],
        permission: SharePermission::Write,
        version: warp_share.version,
    };
    *dir_impl.host_for_alice.lock() = Some(super::DirectoryHost {
        host_id: core_a.state.host.clone(),
        host_name: core_a.state.host.clone(),
        endpoint_id: ep_a.id().to_string().to_ascii_uppercase(),
        relays: vec![],
        addrs: vec![ep_addr_str(&ep_a)],
        applied_version: warp_share.version,
        last_seen_at_ms: chrono::Utc::now().timestamp_millis(),
    });
    *dir_impl.listed_shares.lock() = vec![dir_warp_share.clone()];

    // Warp discovery caches member thread route under `dir:mock-hosted-3b2b`.
    let members = tr_b
        .discover_hosted_share_threads(
            &dir_warp_share,
            "dir:mock-hosted-3b2b",
            tokio::time::Instant::now() + WAIT,
        )
        .await?
        .threads;
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].id, wt_a);

    let caller_b = create_thread(&core_b, "Bob hosted caller")?;
    let read_req = crate::records::ReadThread {
        id: Some(wt_a.clone()),
        view: Some(ThreadView::Records),
        before: None,
        query: None,
    };
    let ext_read = try_read_ext_thread(&core_b, &caller_b, &wt_a, &read_req)
        .await?
        .expect("hosted dir: thread route must resolve after warp discovery");
    assert_eq!(ext_read["external"], true);

    // Definitive rejection cleanup: sending `WarpSend(Request)` to Alice's READ-ONLY
    // hosted thread `t1` returns `permission_denied` and MUST remove the pending route AND
    // lower Bob's `user_version` back to 2 (never wedging moves/rollback for 24 h)!
    {
        let exp = chrono::Utc::now().timestamp_millis() + 600_000;
        TeamSharingDb::open(dir_b.path(), &core_b.state.host)?.upsert_remote_routes_batch(&[
            super::RemoteRoute {
                namespace: "dir:mock-hosted-3b2b".into(),
                root_share_id: share.id.clone(),
                version: share.version,
                object_kind: "thread".into(),
                object_id: t1.clone(),
                owner_id: "owner-alice".into(),
                host_id: core_a.state.host.clone(),
                expires_at_ms: exp,
            },
        ])?;
        let ro_err = try_send_ext_warp(
            &core_b,
            &caller_b,
            &t1,
            crate::warps::SendKind::Request,
            "Write request to read-only hosted share",
        )
        .await;
        assert!(
            ro_err.is_err(),
            "WarpSend(Request) against read-only hosted share must fail"
        );
        let uv_b_after_refusal: i64 =
            core_b
                .state
                .store
                .lock()
                .conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert_eq!(
            uv_b_after_refusal, 2,
            "definitive remote refusal must immediately clear pending_hosted route and uv=10 fence"
        );
        assert!(
            super::blocking_move_state(dir_b.path())?.is_empty(),
            "definitive remote refusal must leave zero blocking move state"
        );
    }

    // Attestation rotation / account switch MUST NOT reuse Bob's pooled connection!
    // Switch minted email to `carol@example.com` (not in ACL) -> fresh Hello binds Carol and is denied!
    *dir_impl.mint_email.lock() = "carol@example.com".into();
    dir_impl.mint_exp_offset.store(601, Ordering::SeqCst);
    let rotated_err = try_read_ext_thread(&core_b, &caller_b, &wt_a, &read_req).await;
    assert!(
        rotated_err.is_err(),
        "rotating attestation to unauthorized identity must never reuse stale pooled connection"
    );
    // Restore Bob's identity -> fresh Hello binds Bob and succeeds!
    *dir_impl.mint_email.lock() = "bob@example.com".into();
    dir_impl.mint_exp_offset.store(602, Ordering::SeqCst);

    let sent = try_send_ext_warp(
        &core_b,
        &caller_b,
        &wt_a,
        crate::warps::SendKind::Request,
        "Hosted warp request from Bob",
    )
    .await?
    .expect("hosted WarpSend(Request) resolved");
    assert_eq!(sent["external"], true);

    let uv = |c: &crate::app::Core| -> Result<i64> {
        Ok(c.state
            .store
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?)
    };
    assert_eq!(uv(&core_a)?, 10, "Alice executing hosted turn holds uv=10");
    assert_eq!(
        uv(&core_b)?,
        10,
        "Bob awaiting pending_hosted route holds uv=10"
    );
    assert!(
        super::blocking_move_state(dir_b.path())?
            .iter()
            .any(|s| s.contains("pending hosted")),
        "blocking_move_state must report pending_hosted route"
    );

    // Settle on Alice -> transient attestation outage MUST NOT drop outbox row!
    {
        let mut st = core_a.state.store.lock();
        let q = st.queued(Some(&wt_a))?.into_iter().next().unwrap();
        st.claim_queued(&wt_a, Some(&q.id))?;
        st.event(&json!({"kind": "modelItem", "threadId": wt_a, "item": {"type": "message", "id": q.id, "role": "user", "content": [{"type": "input_text", "text": q.prompt}]}}))?;
        st.event(&json!({"kind": "status", "threadId": wt_a, "status": "running", "turn": true}))?;
        let at = st.now()?;
        st.event(&json!({"kind": "item", "threadId": wt_a, "item": {"id": "hosted-rep-1", "threadId": wt_a, "kind": "assistant", "state": "complete", "text": "Hosted reply from Alice", "at": at}}))?;
        st.complete_requests(&wt_a, crate::model::Status::Idle, None)?;
    }
    assert_eq!(uv(&core_a)?, 10);

    // Also install a loopback hint for Bob in Alice's `hosted_peer_relays` / direct address by
    // seeding Bob's endpoint listener on `ep_b` (with Alice's transport dialing Bob's socket addr).
    dir_impl.fail_mint.store(true, Ordering::SeqCst);
    let dialer_a = ep_a.dialer();
    let tr_a = test_daemon_transport(&core_a, Arc::new(move || Some(dialer_a.clone())));
    let delivered_during_outage = super::flush_reply_outbox_with(&core_a, &tr_a).await?;
    assert_eq!(delivered_during_outage, 0);
    assert_eq!(
        uv(&core_a)?,
        10,
        "transient attestation outage must preserve hosted reply outbox & uv=10"
    );

    // Recover Coordinator, first verifying that attestation expiry BETWEEN the initial `on_rpc`
    // check and blocking dispatch returns `attestation_expired` (TransientError, NOT PermanentReject)
    // and preserves Alice's outbox row & `uv=10` for retry with a fresh token!
    dir_impl.fail_mint.store(false, Ordering::SeqCst);
    super::iroh_transport::HOSTED_PEER_TEST_ADDRS.lock().insert(
        (dir_a.path().to_path_buf(), ep_b.id()),
        vec![ep_addr_str(&ep_b)],
    );
    dir_impl.mint_exp_offset.store(2, Ordering::SeqCst);
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .exec_batch_for_test("UPDATE team_reply_outbox SET next_retry_ms = 0;")?;
    {
        let (hit, go) = super::arm_welcome_gate("before_rpc_dispatch", &core_b.state.host);
        let (ca, ta) = (core_a.clone(), tr_a.clone());
        let flush_fut = tokio::spawn(async move { super::flush_reply_outbox_with(&ca, &ta).await });
        timeout(WAIT, hit.notified())
            .await
            .expect("before_rpc_dispatch gate must fire during DeliverResult");
        tokio::time::sleep(Duration::from_millis(2200)).await;
        go.notify_one();
        let delivered_on_expiry = timeout(WAIT, flush_fut)
            .await
            .expect("flush expiry timed out")??;
        assert_eq!(
            delivered_on_expiry, 0,
            "mid-RPC attestation expiry must return TransientError without delivering"
        );
    }
    assert!(
        !TeamSharingDb::open_if_exists_read_only(dir_a.path())?
            .unwrap()
            .due_replies(i64::MAX)?
            .is_empty(),
        "mid-RPC attestation expiry must preserve Alice team_reply_outbox for retry"
    );
    assert_eq!(
        uv(&core_a)?,
        10,
        "mid-RPC attestation expiry must keep Alice uv=10 until reply delivers"
    );

    // Now mint a fresh 600s token and exercise the REAL `flush_reply_outbox_with(&core_a, &tr_a)`
    // end-to-end delivery path over QUIC, proving BOTH Alice's outbox cleanup + `uv: 10 -> 8`
    // AND Bob's reply receipt + `uv: 10 -> 2`!
    dir_impl.mint_exp_offset.store(600, Ordering::SeqCst);
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .exec_batch_for_test("UPDATE team_reply_outbox SET next_retry_ms = 0;")?;
    let delivered_after_recovery = super::flush_reply_outbox_with(&core_a, &tr_a).await?;
    assert_eq!(
        delivered_after_recovery, 1,
        "flush_reply_outbox_with must deliver hosted reply after Coordinator recovery"
    );
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir_a.path())?
            .unwrap()
            .due_replies(i64::MAX)?
            .is_empty(),
        "Alice team_reply_outbox must be empty after hosted delivery"
    );
    assert_eq!(
        uv(&core_a)?,
        8,
        "delivering hosted reply must lower Alice user_version from 10 to 8 (active share fence)"
    );
    assert_eq!(
        uv(&core_b)?,
        2,
        "delivering final pending_hosted route must drop Bob user_version from 10 to 2"
    );
    let deadline = tokio::time::Instant::now() + WAIT;
    while core_b.state.store.lock().has_pending_peers(&caller_b)? {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        format!("{:?}", core_b.state.store.lock().history(&caller_b)?)
            .contains("Hosted reply from Alice"),
        "Bob caller thread must receive the delivered hosted reply text"
    );
    assert!(
        super::blocking_move_state(dir_b.path())?.is_empty(),
        "Bob blocking_move_state must be empty after hosted reply delivery"
    );

    // 6. Deleted caller thread on `DeliverResult` MUST STILL lower `HOSTED_OUTBOUND_FENCE_TASK`!
    let alice_tok = sign_test_attest(
        &dir_impl.enc,
        &kid,
        "river-pilot-team-attest+jwt",
        iss,
        "river-pilot-team-v1",
        "alice@example.com",
        "example.com",
        &ep_a.id().to_string(),
        chrono::Utc::now().timestamp() + 600,
        None,
    );
    let caller_b2 = create_thread(&core_b, "Bob deleted caller")?;
    let sent2 = try_send_ext_warp(
        &core_b,
        &caller_b2,
        &wt_a,
        crate::warps::SendKind::Request,
        "Second hosted warp request",
    )
    .await?
    .expect("second hosted WarpSend(Request)");
    assert_eq!(uv(&core_b)?, 10);
    core_b.state.store.lock().delete_thread(&caller_b2)?;
    let req_id_2 = sent2["requestId"].as_str().unwrap().to_owned();
    {
        let c_ab2 = timeout(
            WAIT,
            ep_a.dialer().connect(
                river_pilot_net::iroh::EndpointAddr::new(ep_b.id())
                    .with_ip_addr(ep_addr_str(&ep_b).parse()?),
                TEAM_ALPN,
            ),
        )
        .await
        .expect("connect A->B 2 timed out")?;
        let (mut hs, mut hr) = timeout(WAIT, c_ab2.open_bi()).await.expect("open_bi 2")?;
        write_frame(
            &mut hs,
            &TeamRequest::Hello {
                version: TEAM_WIRE_VERSION,
                host_id: Some(core_a.state.host.clone()),
                attestation: Some(alice_tok),
                relays: vec![],
            },
        )
        .await?;
        assert!(matches!(
            timeout(WAIT, read_frame::<_, TeamResponse>(&mut hr))
                .await
                .expect("read HelloAck A->B 2 timed out")?,
            TeamResponse::HelloAck { .. }
        ));
        let (mut ds, mut dr) = timeout(WAIT, c_ab2.open_bi())
            .await
            .expect("deliver bi 2")?;
        write_frame(
            &mut ds,
            &TeamRequest::DeliverResult {
                request_id: req_id_2.clone(),
                share_id: warp_share.id.clone(),
                thread_id: wt_a.clone(),
                payload: json!({
                    "externalRequestId": req_id_2,
                    "shareId": warp_share.id,
                    "threadId": wt_a,
                    "failed": false,
                    "text": "Late reply for deleted thread",
                    "truncated": false
                }),
            },
        )
        .await?;
        assert!(matches!(
            timeout(WAIT, read_frame::<_, TeamResponse>(&mut dr))
                .await
                .expect("read ResultDelivered 2 timed out")?,
            TeamResponse::ResultDelivered
        ));
        Close::new(river_pilot_net::CloseCode::CANCELLED, "done 2").apply(&c_ab2);
    }
    assert_eq!(
        uv(&core_b)?,
        2,
        "DeliverResult hitting Deleted caller thread must still lower HOSTED_OUTBOUND_FENCE_TASK to uv=2"
    );

    super::iroh_transport::HOSTED_PEER_TEST_ADDRS
        .lock()
        .remove(&(dir_a.path().to_path_buf(), ep_b.id()));
    set_external_transport(Some(core_b.state.host.clone()), None);
    tr_b.clear();
    tr_a.clear();
    ep_b.shut(Close::restarting()).await;
    ep_a.shut(Close::restarting()).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn hosted_multi_host_warp_aggregation_stale_failover_internal_route_preserve_and_uv9_uv10_compat()
-> Result<()> {
    // Isolate process-wide `SHARED_WORKSPACES` registration: sub-case 5h
    // restarts `Core` while `team-sharing.sqlite` is unreadable, which makes
    // `seed_sandboxed_workspaces_from_conn` register known workspaces
    // conservatively and would otherwise trigger 15 s risky-git-config probes
    // in sibling tests running in the same `cargo test` process.
    if !super::tests::run_isolated_shared_ws_test(
        "team_sharing::iroh_transport_tests::hosted_multi_host_warp_aggregation_stale_failover_internal_route_preserve_and_uv9_uv10_compat",
        "RIVER_PILOT_TEST_HOSTED_MULTI_HOST_CHILD",
    )
    .await?
    {
        return Ok(());
    }
    // 1. Old/new `Hello` wire compatibility: pre-3b-2b JSON omits `attestation`/`relays`, and
    //    OSS `Hello` serializes identically without those keys.
    let legacy_hello: TeamRequest =
        serde_json::from_str(r#"{"op":"hello","version":1,"host_id":"legacy-host"}"#)?;
    assert!(matches!(
        legacy_hello,
        TeamRequest::Hello {
            version: 1,
            ref host_id,
            attestation: None,
            ref relays,
        } if host_id.as_deref() == Some("legacy-host") && relays.is_empty()
    ));
    let oss_json = serde_json::to_value(TeamRequest::Hello {
        version: TEAM_WIRE_VERSION,
        host_id: Some("oss-host".into()),
        attestation: None,
        relays: Vec::new(),
    })?;
    assert_eq!(oss_json["op"], "hello");
    assert!(oss_json.get("attestation").is_none());
    assert!(oss_json.get("relays").is_none());

    // 2. Rollback reader capped at `2..=9` vs paired-peer `uv == 9` and hosted `uv == 10`.
    {
        let dir_uv = tempfile::tempdir()?;
        let core_uv = core_at(dir_uv.path())?;
        let t = create_thread(&core_uv, "Fence compat thread")?;
        let uv = |c: &crate::app::Core| -> Result<i64> {
            Ok(c.state
                .store
                .lock()
                .conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))?)
        };
        let oss_caller = super::ExternalCallerIdentity::peer("peer-oss-only");
        let c_oss = crate::delegation::Caller::external_team(&oss_caller, "s-oss", "req-oss");
        core_uv.state.store.lock().enqueue_request(
            &t,
            "oss prompt".into(),
            vec![],
            vec![],
            c_oss,
            None,
        )?;
        assert_eq!(
            uv(&core_uv)?,
            9,
            "paired-peer-only external caller must stay at user_version=9 for 3b-1c rollback"
        );
        let hosted_caller = super::ExternalCallerIdentity::hosted_staff(
            "peer-hosted",
            "bob@example.com",
            "example.com",
            Some("example.com"),
        );
        let c_hosted =
            crate::delegation::Caller::external_team(&hosted_caller, "s-hosted", "req-hosted");
        core_uv.state.store.lock().enqueue_request(
            &t,
            "hosted prompt".into(),
            vec![],
            vec![],
            c_hosted,
            None,
        )?;
        let v = uv(&core_uv)?;
        assert_eq!(v, 10, "hosted external caller must raise user_version=10");
    }

    // 3. Multi-host setup: two real hosted daemons (h1 & h2) + caller Bob + an `internal` responder.
    let dir_h1 = tempfile::tempdir()?;
    let dir_h2 = tempfile::tempdir()?;
    let dir_bob = tempfile::tempdir()?;
    let core_h1 = core_at(dir_h1.path())?;
    let core_h2 = core_at(dir_h2.path())?;
    let core_bob = core_at(dir_bob.path())?;
    for c in [&core_h1, &core_h2, &core_bob] {
        c.state.config.lock().team_sharing.hosted_directory_enabled = true;
    }

    let (enc, kid, jwks) = test_ed25519_jwks_and_signer();
    let (r1, r2, rb) = (
        dir_h1.path().to_path_buf(),
        dir_h2.path().to_path_buf(),
        dir_bob.path().to_path_buf(),
    );

    struct MultiHostMockDir {
        roots: Vec<std::path::PathBuf>,
        enc: Arc<jsonwebtoken::EncodingKey>,
        kid: String,
        jwks: serde_json::Value,
        hosts: parking_lot::Mutex<Vec<super::DirectoryHost>>,
        shares: parking_lot::Mutex<Vec<super::DirectoryShare>>,
        dialed_warps: parking_lot::Mutex<Vec<String>>,
    }
    impl super::TeamDirectory for MultiHostMockDir {
        fn id(&self) -> &'static str {
            "mock-multihost-3b2b"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            self.roots.contains(&core.state.root)
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            let out = self.shares.lock().clone();
            Box::pin(async move { Ok(out) })
        }
        fn resolve_owner_hosts<'a>(
            &'a self,
            _: &'a crate::app::Core,
            owner: &'a str,
            host_filter: Option<&'a str>,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryHost>>> {
            if let Some(w) = owner.strip_prefix("warp-owner-") {
                self.dialed_warps.lock().push(w.to_owned());
                return Box::pin(async { Ok(vec![]) });
            }
            let out: Vec<_> = self
                .hosts
                .lock()
                .iter()
                .filter(|h| host_filter.is_none_or(|f| h.host_id == f))
                .cloned()
                .collect();
            Box::pin(async move { Ok(out) })
        }
        fn mint_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            ep: super::EndpointId,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<String>>> {
            let tok = sign_test_attest(
                &self.enc,
                &self.kid,
                "river-pilot-team-attest+jwt",
                "https://directory.example/team",
                "river-pilot-team-v1",
                "bob@example.com",
                "example.com",
                &ep.to_string(),
                chrono::Utc::now().timestamp() + 600,
                None,
            );
            Box::pin(async move { Ok(Some(tok)) })
        }
        fn verify_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            remote: super::EndpointId,
            token: &'a str,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<super::VerifiedAttestation>>>
        {
            let res = super::verify_team_attest_jwt(
                token,
                &self.jwks,
                &["https://directory.example/team"],
                &remote.to_string(),
                Some("example.com"),
                chrono::Utc::now().timestamp(),
            )
            .ok();
            Box::pin(async move { Ok(res) })
        }
    }
    struct MultiHostMod(Arc<MultiHostMockDir>);
    impl crate::modules::ExtensionModule for MultiHostMod {
        fn id(&self) -> &'static str {
            "mock-multihost-3b2b-mod"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }
    let mdir = Arc::new(MultiHostMockDir {
        roots: vec![r1, r2, rb],
        enc: Arc::new(enc),
        kid,
        jwks,
        hosts: parking_lot::Mutex::new(Vec::new()),
        shares: parking_lot::Mutex::new(Vec::new()),
        dialed_warps: parking_lot::Mutex::new(Vec::new()),
    });
    let _ = crate::modules::register(Arc::new(MultiHostMod(mdir.clone())));

    let key_h1 = crate::iroh_key::load_or_create(dir_h1.path(), &core_h1.state.host)?;
    let key_h2 = crate::iroh_key::load_or_create(dir_h2.path(), &core_h2.state.host)?;
    let key_bob = crate::iroh_key::load_or_create(dir_bob.path(), &core_bob.state.host)?;
    let ep_h1 = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_h1.bytes()))
            .protocol(TeamProtocol::for_core(&core_h1)),
    )
    .await?;
    let ep_h2 = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_h2.bytes()))
            .protocol(TeamProtocol::for_core(&core_h2)),
    )
    .await?;
    let ep_bob = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_bob.bytes()))
            .protocol(TeamProtocol::for_core(&core_bob)),
    )
    .await?;

    // Shared warp with identical warp ID on h1 and h2, owning `t_h1` on h1 and `t_h2` on h2!
    let shared_warp = core_h1.state.store.lock().create_warp("Multi-host Warp")?;
    let shared_wid = shared_warp.id.clone();
    core_h2.state.store.lock().save_warp(&shared_warp)?;
    let t_h1 = create_thread(&core_h1, "Thread owned by H1")?;
    let t_h2 = create_thread(&core_h2, "Thread owned by H2")?;
    for (c, tid) in [(&core_h1, &t_h1), (&core_h2, &t_h2)] {
        let st = c.state.store.lock();
        let mut th = st.thread(tid)?;
        th.warp = Some(shared_wid.clone());
        th.queue_paused = true;
        st.save_thread(&th)?;
    }
    let share_id = "multi-host-warp-share-1".to_owned();
    let host_pair = vec![core_h1.state.host.clone(), core_h2.state.host.clone()];
    // Put share at version 2 on both DBs, but leave h1's `applied_version = 1` (stale!)
    // while h2 has `applied_version = 2` (fresh!).
    for (c, root, applied) in [
        (&core_h1, dir_h1.path(), 1i64),
        (&core_h2, dir_h2.path(), 2i64),
    ] {
        let mut db = TeamSharingDb::open(root, &c.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: Some(share_id.clone()),
            target_kind: ShareTargetKind::Warp,
            target_id: shared_wid.clone(),
            host_ids: host_pair.clone(),
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
        let s2 = db.upsert_share(UpsertShareInput {
            id: Some(s.id),
            target_kind: ShareTargetKind::Warp,
            target_id: shared_wid.clone(),
            host_ids: host_pair.clone(),
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
        assert_eq!(s2.version, 2);
        db.set_applied_version(applied)?;
    }

    let now_ms = chrono::Utc::now().timestamp_millis();
    // Directory reports BOTH hosts as `applied_version = 2` so h1 is dialed first and returns
    // `version_stale` -> ReadThread & WarpSend MUST fall over to h2!
    *mdir.hosts.lock() = vec![
        super::DirectoryHost {
            host_id: core_h1.state.host.clone(),
            host_name: "h1".into(),
            endpoint_id: ep_h1.id().to_string(),
            relays: vec![],
            addrs: vec![ep_addr_str(&ep_h1)],
            applied_version: 2,
            last_seen_at_ms: now_ms,
        },
        super::DirectoryHost {
            host_id: core_h2.state.host.clone(),
            host_name: "h2".into(),
            endpoint_id: ep_h2.id().to_string(),
            relays: vec![],
            addrs: vec![ep_addr_str(&ep_h2)],
            applied_version: 2,
            last_seen_at_ms: now_ms,
        },
    ];

    let d_bob = ep_bob.dialer();
    let tr_bob = test_daemon_transport(&core_bob, Arc::new(move || Some(d_bob.clone())));
    super::iroh_transport::TRANSPORTS.lock().insert(
        (dir_bob.path().to_path_buf(), core_bob.state.host.clone()),
        tr_bob.clone(),
    );
    set_external_transport(Some(core_bob.state.host.clone()), Some(tr_bob.clone()));

    let route_t2 = super::RemoteRoute {
        namespace: "dir:mock-multihost-3b2b".into(),
        root_share_id: share_id.clone(),
        version: 2,
        object_kind: "thread".into(),
        object_id: t_h2.clone(),
        owner_id: "owner-multi".into(),
        host_id: super::encode_route_hosts(&host_pair),
        expires_at_ms: now_ms + 600_000,
    };
    let read_ok =
        super::ExternalTeamTransport::read_thread(&*tr_bob, &route_t2, ThreadView::Records, None)
            .await?;
    assert!(matches!(
        read_ok,
        super::ExternalReadThreadResponse::Records(_)
    ));

    let bob_caller = create_thread(&core_bob, "Bob failover caller")?;
    let send_ok = super::ExternalTeamTransport::warp_send(
        &*tr_bob,
        &route_t2,
        &bob_caller,
        "req-failover-1",
        super::ExternalContextKind::Request,
        "Failover past version_stale host",
    )
    .await?;
    assert_eq!(send_ok["requestId"], "req-failover-1");
    TeamSharingDb::open(dir_bob.path(), &core_bob.state.host)?
        .delete_request_route("req-failover-1")?;
    super::sync_active_shares_fence_at(dir_bob.path())?;

    // 4. Multi-host Warp member aggregation: sync h1 to applied_version = 2 -> discovering the
    //    warp across [h1, h2] MUST aggregate BOTH `t_h1` and `t_h2` and bind each route to its
    //    exact owning `host_id`!
    TeamSharingDb::open(dir_h1.path(), &core_h1.state.host)?.set_applied_version(2)?;
    let dir_warp = super::DirectoryShare {
        share_id: share_id.clone(),
        owner_id: "owner-multi".into(),
        target_kind: ShareTargetKind::Warp,
        target_id: shared_wid.clone(),
        title: "Multi-host Warp".into(),
        summary: None,
        audience_kind: Some(AudienceKind::Org),
        host_ids: host_pair.clone(),
        permission: SharePermission::Write,
        version: 2,
    };
    let members = tr_bob
        .discover_hosted_share_threads(
            &dir_warp,
            "dir:mock-multihost-3b2b",
            tokio::time::Instant::now() + WAIT,
        )
        .await?
        .threads;
    let ids: std::collections::HashSet<_> = members.iter().map(|t| t.id.as_str()).collect();
    assert!(ids.contains(t_h1.as_str()), "must include h1 thread");
    assert!(ids.contains(t_h2.as_str()), "must include h2 thread");
    {
        let db_bob = TeamSharingDb::open_if_exists_read_only(dir_bob.path())?.unwrap();
        let r_t1 = db_bob.active_remote_routes("thread", &t_h1, now_ms)?;
        let r_t2 = db_bob.active_remote_routes("thread", &t_h2, now_ms)?;
        assert_eq!(
            r_t1.first().expect("r_t1 route").host_id,
            core_h1.state.host
        );
        assert_eq!(
            r_t2.first().expect("r_t2 route").host_id,
            core_h2.state.host
        );
    }

    // 4a. Brief fallback past empty `Brief { brief: None }` + serving-host route caching:
    //     now BOTH h1 and h2 are fresh (applied_version = 2); attach a brief to `t_h2` on h2.
    //     Reading `t_h2` via `[h1, h2]` caches the brief route bound directly to `h2`, AND
    //     `read_brief` on a multi-host `[h1, h2]` route continues past h1's `Brief { None }`!
    let brief_h2_id = core_h2.state.store.lock().create_brief(
        &t_h2,
        json!({ "title": "H2 Hosted Brief", "summary": "brief summary", "text": "H2 brief body" }),
    )?["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let _ =
        super::ExternalTeamTransport::read_thread(&*tr_bob, &route_t2, ThreadView::Records, None)
            .await?;
    let cached_brief_routes = TeamSharingDb::open_if_exists_read_only(dir_bob.path())?
        .unwrap()
        .active_remote_routes("brief", &brief_h2_id, now_ms)?;
    assert_eq!(
        cached_brief_routes
            .first()
            .expect("cached brief route")
            .host_id,
        core_h2.state.host,
        "read_thread must cache discovered brief route bound to the exact serving host"
    );
    let multi_brief_route = super::RemoteRoute {
        object_kind: "brief".into(),
        object_id: brief_h2_id.clone(),
        ..route_t2.clone()
    };
    let fetched_brief =
        super::ExternalTeamTransport::read_brief(&*tr_bob, &multi_brief_route, &brief_h2_id)
            .await?
            .expect("read_brief must continue past fresh h1's Brief{None} and fetch from h2");
    assert_eq!(fetched_brief.text, "H2 brief body");

    // 4b. Partial host timeout inside discovery: Host 1 responds with `t_h1`, Host 2 hangs past
    //     deadline -> Host 1's thread is preserved & cached, `truncated == true`, and error reported!
    let hang_received = Arc::new(tokio::sync::Notify::new());
    let (hang_release_tx, hang_release_rx) = tokio::sync::watch::channel(false);
    struct HangingRpcProto {
        received: Arc<tokio::sync::Notify>,
        release: tokio::sync::watch::Receiver<bool>,
    }
    impl river_pilot_net::Protocol for HangingRpcProto {
        fn alpn(&self) -> &[u8] {
            TEAM_ALPN
        }
        fn knows(&self, _: &river_pilot_net::iroh::PublicKey) -> bool {
            false
        }
        fn serve(
            &self,
            conn: river_pilot_net::Unwelcomed,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>> {
            let received = Arc::clone(&self.received);
            let mut release = self.release.clone();
            Box::pin(async move {
                let Ok((mut tx, mut rx)) = conn.accept_stream().await else {
                    return;
                };
                let _: Result<serde_json::Value> = read_frame(&mut rx).await;
                let Ok(w) = conn.welcome("bob") else { return };
                let _ = write_frame(
                    &mut tx,
                    &TeamResponse::HelloAck {
                        version: TEAM_WIRE_VERSION,
                        host_id: "host-hang".into(),
                        share_set_version: 2,
                        supports_reply_delivery: true,
                    },
                )
                .await;
                if let Ok((_s, mut r)) = w.connection().accept_bi().await {
                    let _: Result<serde_json::Value> = read_frame(&mut r).await;
                    received.notify_one();
                    let _ = release.wait_for(|&done| done).await;
                }
            })
        }
    }
    let ep_hang = Endpoint::bind(loopback_options(SecretKey::generate()).protocol(Arc::new(
        HangingRpcProto {
            received: Arc::clone(&hang_received),
            release: hang_release_rx,
        },
    )))
    .await?;
    mdir.hosts.lock().push(super::DirectoryHost {
        host_id: "host-hang".into(),
        host_name: "host-hang".into(),
        endpoint_id: ep_hang.id().to_string(),
        relays: vec![],
        addrs: vec![ep_addr_str(&ep_hang)],
        applied_version: 2,
        last_seen_at_ms: now_ms,
    });
    // Stalled host FIRST, healthy host SECOND -> concurrent discovery still discovers Host 2's
    // thread `t_h1` without being starved by Host 1's timeout! Trigger `host-hang`'s timeout once
    // both `host-hang` has received its RPC and healthy `core_h1` has been folded, keeping `WAIT`
    // (10 s) as an outer safety cap so slow runners never race a tight wall-clock budget.
    let dir_warp_partial = super::DirectoryShare {
        host_ids: vec!["host-hang".into(), core_h1.state.host.clone()],
        ..dir_warp.clone()
    };
    let hang_timeout = super::iroh_transport::arm_discovery_host_timeout("host-hang");
    let h1_folded = Arc::new(tokio::sync::Notify::new());
    let h1_folded_cb = Arc::clone(&h1_folded);
    super::rpcs::TEST_HOOKS.lock().push((
        "after_discovery_host_ok",
        core_h1.state.host.clone(),
        Box::new(move || h1_folded_cb.notify_one()),
    ));
    let timeout_trigger = tokio::spawn({
        let hang_received = Arc::clone(&hang_received);
        let h1_folded = Arc::clone(&h1_folded);
        async move {
            hang_received.notified().await;
            h1_folded.notified().await;
            hang_timeout.notify_one();
        }
    });
    let partial_res = tr_bob
        .discover_hosted_share_threads(
            &dir_warp_partial,
            "dir:mock-multihost-3b2b",
            tokio::time::Instant::now() + WAIT,
        )
        .await;
    timeout_trigger.abort();
    let _ = hang_release_tx.send(true);
    let partial = partial_res?;
    assert!(
        partial.threads.iter().any(|t| t.id == t_h1),
        "healthy second host thread must survive stalled first host timing out"
    );
    assert!(
        partial.truncated,
        "timed-out second host must mark truncated"
    );
    assert!(
        partial
            .errors
            .iter()
            .any(|e| e.contains("host-hang") && e.contains("Share discovery timed out")),
        "timed-out host error must be recorded: {:?}",
        partial.errors
    );

    // 4c. Hosted Thread share descendant discovery: sharing parent thread discovers child thread
    //     and caches its serving-host route so recipients can read authorized descendants.
    let t_parent = create_thread(&core_h1, "Hosted Parent Thread")?;
    let t_child = create_thread(&core_h1, "Hosted Child Thread")?;
    {
        let st = core_h1.state.store.lock();
        let mut child = st.thread(&t_child)?;
        child.parent = Some(t_parent.clone());
        st.save_thread(&child)?;
    }
    let thread_share = {
        let mut db = TeamSharingDb::open(dir_h1.path(), &core_h1.state.host)?;
        let s = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_parent.clone(),
            host_ids: vec![core_h1.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
        })?;
        db.set_applied_version(s.version)?;
        s
    };
    if let Some(h1) = mdir
        .hosts
        .lock()
        .iter_mut()
        .find(|h| h.host_id == core_h1.state.host)
    {
        h1.applied_version = thread_share.version;
    }
    *mdir.shares.lock() = vec![super::DirectoryShare {
        share_id: thread_share.id.clone(),
        owner_id: "owner-multi".into(),
        target_kind: ShareTargetKind::Thread,
        target_id: t_parent.clone(),
        title: "Hosted Parent Thread".into(),
        summary: None,
        audience_kind: Some(AudienceKind::Org),
        host_ids: vec![core_h1.state.host.clone()],
        permission: SharePermission::Read,
        version: thread_share.version,
    }];
    let t_list = super::tool::execute_tool(
        &core_bob,
        &bob_caller,
        json!({"op": "list", "scope": "company"}),
    )
    .await?;
    assert!(
        t_list.to_string().contains(&thread_share.id),
        "listing hosted Thread share must return share metadata"
    );
    let t_members = super::tool::execute_tool(
        &core_bob,
        &bob_caller,
        json!({"op": "members", "id": thread_share.id}),
    )
    .await?;
    assert!(
        t_members.to_string().contains(&t_child),
        "op=members on hosted Thread share must discover its authorized descendant thread"
    );
    let child_read = try_read_ext_thread(
        &core_bob,
        &bob_caller,
        &t_child,
        &crate::records::ReadThread {
            id: Some(t_child.clone()),
            view: Some(ThreadView::Records),
            before: None,
            query: None,
        },
    )
    .await?
    .expect("descendant route cached from hosted Thread share must resolve");
    assert_eq!(child_read["external"], true);

    // 5. Ambiguous `"internal"` error on `WarpSend(Request)` MUST PRESERVE pending route & uv=10!
    let srv_int = RawTeamServer {
        handler: Arc::new(|req| match req["op"].as_str().unwrap_or("") {
            "hello" => json!({
                "kind": "helloAck",
                "version": TEAM_WIRE_VERSION,
                "host_id": "host-internal-err",
                "share_set_version": 2,
                "supports_reply_delivery": true
            }),
            _ => json!({
                "kind": "error",
                "code": "internal",
                "message": "post-enqueue emit failed"
            }),
        }),
    };
    let ep_int =
        Endpoint::bind(loopback_options(SecretKey::generate()).protocol(Arc::new(srv_int))).await?;
    mdir.hosts.lock().push(super::DirectoryHost {
        host_id: "host-internal-err".into(),
        host_name: "host-internal-err".into(),
        endpoint_id: ep_int.id().to_string(),
        relays: vec![],
        addrs: vec![ep_addr_str(&ep_int)],
        applied_version: 2,
        last_seen_at_ms: now_ms,
    });
    let route_int = super::RemoteRoute {
        namespace: "dir:mock-multihost-3b2b".into(),
        root_share_id: share_id.clone(),
        version: 2,
        object_kind: "thread".into(),
        object_id: "t-int".into(),
        owner_id: "owner-multi".into(),
        host_id: "host-internal-err".into(),
        expires_at_ms: now_ms + 600_000,
    };
    let int_err = super::ExternalTeamTransport::warp_send(
        &*tr_bob,
        &route_int,
        &bob_caller,
        "req-internal-preserve",
        super::ExternalContextKind::Request,
        "Ambiguous internal failure must preserve reply route",
    )
    .await;
    assert!(int_err.is_err());
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir_bob.path())?
            .unwrap()
            .get_request_route("req-internal-preserve")?
            .is_some(),
        "ambiguous `internal` error must NEVER delete pending_hosted reply route"
    );
    let uv_after_int: i64 =
        core_bob
            .state
            .store
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
    assert_eq!(uv_after_int, 10);

    // 5b. Ambiguous pooled retry: first `WarpSend(Request)` on a pooled connection loses its ACK
    //     (server closes connection without replying -> `rpc_checked` reconnects and retries), and
    //     the retry receives `writes_paused` -> route & uv=10 MUST be preserved because attempt 1
    //     may have already been accepted!
    struct DropFirstThenPausedProto(Arc<std::sync::atomic::AtomicUsize>);
    impl river_pilot_net::Protocol for DropFirstThenPausedProto {
        fn alpn(&self) -> &[u8] {
            TEAM_ALPN
        }
        fn knows(&self, _: &river_pilot_net::iroh::PublicKey) -> bool {
            false
        }
        fn serve(
            &self,
            conn: river_pilot_net::Unwelcomed,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>> {
            let calls = self.0.clone();
            Box::pin(async move {
                let Ok((mut tx, mut rx)) = conn.accept_stream().await else {
                    return;
                };
                let _: Result<serde_json::Value> = read_frame(&mut rx).await;
                let Ok(w) = conn.welcome("bob") else { return };
                let _ = write_frame(
                    &mut tx,
                    &TeamResponse::HelloAck {
                        version: TEAM_WIRE_VERSION,
                        host_id: "host-retry-ambig".into(),
                        share_set_version: 2,
                        supports_reply_delivery: true,
                    },
                )
                .await;
                if let Ok((mut s, mut r)) = w.connection().accept_bi().await {
                    let _: Result<serde_json::Value> = read_frame(&mut r).await;
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        // Drop ACK on attempt 1 -> forces pooled reconnect retry!
                        w.close(&Close::new(
                            river_pilot_net::CloseCode::CANCELLED,
                            "lost ack",
                        ));
                    } else {
                        let _ = write_frame(
                            &mut s,
                            &TeamResponse::Error {
                                code: "writes_paused".into(),
                                message: "paused after first attempt".into(),
                            },
                        )
                        .await;
                    }
                }
            })
        }
    }
    let retry_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let ep_ambig = Endpoint::bind(
        loopback_options(SecretKey::generate())
            .protocol(Arc::new(DropFirstThenPausedProto(retry_calls.clone()))),
    )
    .await?;
    mdir.hosts.lock().push(super::DirectoryHost {
        host_id: "host-retry-ambig".into(),
        host_name: "host-retry-ambig".into(),
        endpoint_id: ep_ambig.id().to_string(),
        relays: vec![],
        addrs: vec![ep_addr_str(&ep_ambig)],
        applied_version: 2,
        last_seen_at_ms: now_ms,
    });
    TeamSharingDb::open(dir_bob.path(), &core_bob.state.host)?
        .delete_request_route("req-internal-preserve")?;
    super::sync_active_shares_fence_at(dir_bob.path())?;
    let route_ambig = super::RemoteRoute {
        namespace: "dir:mock-multihost-3b2b".into(),
        root_share_id: share_id.clone(),
        version: 2,
        object_kind: "thread".into(),
        object_id: "t-ambig".into(),
        owner_id: "owner-multi".into(),
        host_id: "host-retry-ambig".into(),
        expires_at_ms: now_ms + 600_000,
    };
    let ambig_err = super::ExternalTeamTransport::warp_send(
        &*tr_bob,
        &route_ambig,
        &bob_caller,
        "req-retry-ambig",
        super::ExternalContextKind::Request,
        "Ambiguous pooled retry must preserve reply route",
    )
    .await;
    assert!(ambig_err.is_err());
    assert_eq!(retry_calls.load(Ordering::SeqCst), 2);
    assert!(
        TeamSharingDb::open_if_exists_read_only(dir_bob.path())?
            .unwrap()
            .get_request_route("req-retry-ambig")?
            .is_some(),
        "pre-acceptance refusal AFTER pooled retry must preserve pending_hosted route"
    );
    let uv_after_ambig: i64 =
        core_bob
            .state
            .store
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
    assert_eq!(uv_after_ambig, 10);

    // 5c. Independent hosted fence expiry while sharing is DISABLED and outbox worker stopped:
    //     disabling sharing + `clear_outbound_pool` must NOT stop expiry cleanup, and `user_version`
    //     must still drop from 10 back to 2 automatically once `deadline_ms` elapses!
    {
        TeamSharingDb::open(dir_bob.path(), &core_bob.state.host)?
            .delete_request_route("req-retry-ambig")?;
        super::sync_active_shares_fence_at(dir_bob.path())?;
        let exp_short = chrono::Utc::now().timestamp_millis() + 180;
        {
            let _g = super::rpcs::lock_share_mutations();
            super::set_hosted_outbound_fence_durable(&mut core_bob.state.store.lock(), true)?;
            TeamSharingDb::open(dir_bob.path(), &core_bob.state.host)?.upsert_request_route(
                &super::RemoteRequestRoute {
                    request_id: "req-expire-disabled".into(),
                    peer_id: ep_h2.id().to_string(),
                    caller_thread_id: bob_caller.clone(),
                    share_id: share_id.clone(),
                    deadline_ms: exp_short,
                    state: "pending_hosted".into(),
                },
            )?;
        }
        super::rpcs::sync_share_fence(&core_bob)?;
        // Disable Iroh sharing completely AND clear outbound pool / stop any reply worker BEFORE expiry!
        {
            let mut cfg = core_bob.state.config.lock();
            cfg.team_sharing.iroh_enabled = Some(false);
            cfg.team_sharing.hosted_directory_enabled = false;
        }
        super::clear_outbound_pool(dir_bob.path());
        let dl = tokio::time::Instant::now() + WAIT;
        loop {
            let v: i64 =
                core_bob
                    .state
                    .store
                    .lock()
                    .conn
                    .query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if v == 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < dl,
                "independent fence reaper did not lower user_version from {v} to 2 after disabling sharing"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // 5d. Post-fence DB open failure recovery: re-enable sharing, replace `team-sharing.sqlite`
    //     with a directory right before `warp_send(Request)` so `TeamSharingDb::open` fails AFTER
    //     raising `user_version = 10`; reaper must retry through the DB outage and lower `uv` back
    //     to 2 automatically as soon as `team-sharing.sqlite` is restored!
    {
        {
            let mut cfg = core_bob.state.config.lock();
            cfg.team_sharing.iroh_enabled = Some(true);
            cfg.team_sharing.hosted_directory_enabled = true;
        }
        let db_path = dir_bob.path().join("team-sharing.sqlite");
        let backup = dir_bob.path().join("team-sharing.sqlite.bak-fence");
        {
            let _g = super::rpcs::lock_share_mutations();
            let _ob = super::iroh_transport::lock_outbox_db();
            fs_err::rename(&db_path, &backup)?;
            fs_err::create_dir(&db_path)?;
        }
        let fail_res = super::ExternalTeamTransport::warp_send(
            &*tr_bob,
            &route_t2,
            &bob_caller,
            "req-db-open-fail",
            super::ExternalContextKind::Request,
            "Open failure after raising fence",
        )
        .await;
        assert!(
            fail_res.is_err(),
            "warp_send must fail when TeamSharingDb cannot open"
        );
        let v_raised: i64 =
            core_bob
                .state
                .store
                .lock()
                .conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert_eq!(v_raised, 10, "fence was raised before DB open failed");
        // Let reaper hit at least one DB open failure (`RetrySoon`) without parking indefinitely.
        tokio::time::sleep(Duration::from_millis(90)).await;
        {
            let _g = super::rpcs::lock_share_mutations();
            let _ob = super::iroh_transport::lock_outbox_db();
            fs_err::remove_dir(&db_path)?;
            fs_err::rename(&backup, &db_path)?;
        }
        let dl = tokio::time::Instant::now() + WAIT;
        loop {
            let v: i64 =
                core_bob
                    .state
                    .store
                    .lock()
                    .conn
                    .query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if v == 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < dl,
                "fence reaper did not recover user_version from {v} to 2 after DB outage cleared"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Re-register `tr_bob` in `TRANSPORTS` for step 6 (since step 5c called `clear_outbound_pool`).
        super::iroh_transport::TRANSPORTS.lock().insert(
            (dir_bob.path().to_path_buf(), core_bob.state.host.clone()),
            tr_bob.clone(),
        );
    }

    // 5f. Cancellation safety: aborting `warp_send(Request)` while its `spawn_blocking` closure
    //     is waiting on `SHARE_MUTATION_LOCK` (with no active reaper!) must STILL schedule the
    //     reaper from inside `spawn_blocking` when it raises `user_version = 10`, recovering back
    //     to `user_version = 2` once `team-sharing.sqlite` is openable!
    {
        // Wait for any previous reaper to exit `Idle`.
        tokio::time::sleep(Duration::from_millis(60)).await;
        let db_path = dir_bob.path().join("team-sharing.sqlite");
        let backup = dir_bob.path().join("team-sharing.sqlite.bak-cancel");
        let (tr_c, r_c, caller_c) = (tr_bob.clone(), route_t2.clone(), bob_caller.clone());
        // Hold `SHARE_MUTATION_LOCK` on a dedicated OS thread while spawning & aborting
        // `warp_send` so the outer async future is cancelled BEFORE `spawn_blocking` raises uv=10.
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || -> Result<()> {
            let _g = super::rpcs::lock_share_mutations();
            {
                let _ob = super::iroh_transport::lock_outbox_db();
                fs_err::rename(&db_path, &backup)?;
                fs_err::create_dir(&db_path)?;
            }
            let _ = locked_tx.send(());
            let _ = release_rx.recv();
            Ok(())
        });
        locked_rx.recv().unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        super::rpcs::TEST_HOOKS.lock().push((
            "before_save_pending_request_route_lock",
            "req-cancel-mid-save".into(),
            Box::new(move || {
                let _ = entered_tx.send(());
            }),
        ));
        let mut task = tokio::spawn(async move {
            super::ExternalTeamTransport::warp_send(
                &*tr_c,
                &r_c,
                &caller_c,
                "req-cancel-mid-save",
                super::ExternalContextKind::Request,
                "Cancelled mid save_pending_request_route",
            )
            .await
        });
        // Wait for the definite signal that `warp_send`'s `spawn_blocking` closure
        // has started and is about to park on `SHARE_MUTATION_LOCK`.
        tokio::time::timeout(WAIT, async {
            tokio::select! {
                res = entered_rx => {
                    res.expect("save_pending_request_route hook sender dropped");
                }
                early = &mut task => {
                    panic!("warp_send exited before reaching SHARE_MUTATION_LOCK: {early:?}");
                }
            }
        })
        .await
        .expect("timed out waiting for warp_send spawn_blocking to reach SHARE_MUTATION_LOCK");
        task.abort();
        let _ = task.await;
        let _ = release_tx.send(());
        holder.join().unwrap()?;
        let db_path = dir_bob.path().join("team-sharing.sqlite");
        let backup = dir_bob.path().join("team-sharing.sqlite.bak-cancel");
        // Wait for the orphaned `spawn_blocking` closure to finish raising `uv = 10`.
        let dl_raise = tokio::time::Instant::now() + WAIT;
        loop {
            let v: i64 =
                core_bob
                    .state
                    .store
                    .lock()
                    .conn
                    .query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if v == 10 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < dl_raise,
                "cancelled spawn_blocking did not raise user_version=10 (got {v})"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        // Restore `team-sharing.sqlite`: reaper scheduled inside the cancelled `spawn_blocking`
        // must automatically reconcile and drop `user_version` back to 2!
        {
            let _g = super::rpcs::lock_share_mutations();
            let _ob = super::iroh_transport::lock_outbox_db();
            fs_err::remove_dir(&db_path)?;
            fs_err::rename(&backup, &db_path)?;
        }
        let dl_drop = tokio::time::Instant::now() + WAIT;
        loop {
            let v: i64 =
                core_bob
                    .state
                    .store
                    .lock()
                    .conn
                    .query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if v == 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < dl_drop,
                "reaper scheduled inside cancelled spawn_blocking did not lower user_version from {v} to 2"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // 5h. Startup during a `team-sharing.sqlite` outage: `Core::new` -> `sync_share_fence` logs
    //     the DB read error and MUST STILL schedule fence recovery so once the DB recovers and
    //     the persisted `pending_hosted` route expires, `user_version` drops 10 -> 2 without
    //     requiring any new outbound request!
    {
        let dir_boot = tempfile::tempdir()?;
        let c1 = core_at(dir_boot.path())?;
        let boot_host = c1.state.host.clone();
        {
            let t_boot = create_thread(&c1, "Boot outage caller")?;
            let exp_short = chrono::Utc::now().timestamp_millis() + 180;
            let _g = super::rpcs::lock_share_mutations();
            super::set_hosted_outbound_fence_durable(&mut c1.state.store.lock(), true)?;
            TeamSharingDb::open(dir_boot.path(), &c1.state.host)?.upsert_request_route_durable(
                &super::RemoteRequestRoute {
                    request_id: "req-boot-outage".into(),
                    peer_id: ep_h2.id().to_string(),
                    caller_thread_id: t_boot,
                    share_id: share_id.clone(),
                    deadline_ms: exp_short,
                    state: "pending_hosted".into(),
                },
            )?;
        }
        let db_path = dir_boot.path().join("team-sharing.sqlite");
        let backup = dir_boot.path().join("team-sharing.sqlite.bak-boot");
        // Wait for `c1` to drop its store cleanly (`reopen_tests` invariant), then restart `Core`
        // while `team-sharing.sqlite` cannot be opened (`sync_share_fence` errors!).
        let c2 = crate::stop_all_tests::reopen_with(c1, || {
            fs_err::rename(&db_path, &backup)?;
            fs_err::create_dir(&db_path)?;
            core_at(dir_boot.path())
        })
        .await?;
        assert_eq!(c2.state.host, boot_host);
        let v_boot: i64 = c2
            .state
            .store
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert_eq!(v_boot, 10);
        // Let the startup-scheduled reaper hit RetrySoon during the outage, then restore the DB.
        tokio::time::sleep(Duration::from_millis(90)).await;
        {
            let _g = super::rpcs::lock_share_mutations();
            let _ob = super::iroh_transport::lock_outbox_db();
            fs_err::remove_dir(&db_path)?;
            fs_err::rename(&backup, &db_path)?;
        }
        let dl = tokio::time::Instant::now() + WAIT;
        loop {
            let v: i64 = c2
                .state
                .store
                .lock()
                .conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if v == 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < dl,
                "startup-error fence reaper did not clear user_version from {v} to 2 after DB recovery"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // 5e. Top-of-`on_rpc` already-expired attestation emits `attestation_expired` frame (not silent close)!
    {
        let short_exp = chrono::Utc::now().timestamp() + 2;
        let short_tok = sign_test_attest(
            &mdir.enc,
            &mdir.kid,
            "river-pilot-team-attest+jwt",
            "https://directory.example/team",
            "river-pilot-team-v1",
            "bob@example.com",
            "example.com",
            &ep_bob.id().to_string(),
            short_exp,
            None,
        );
        let c_exp = timeout(
            WAIT,
            ep_bob.dialer().connect(
                river_pilot_net::iroh::EndpointAddr::new(ep_h2.id())
                    .with_ip_addr(ep_addr_str(&ep_h2).parse()?),
                TEAM_ALPN,
            ),
        )
        .await
        .expect("connect short-ttl timed out")?;
        let (mut hs, mut hr) = timeout(WAIT, c_exp.open_bi())
            .await
            .expect("open_bi short")?;
        write_frame(
            &mut hs,
            &TeamRequest::Hello {
                version: TEAM_WIRE_VERSION,
                host_id: Some(core_bob.state.host.clone()),
                attestation: Some(short_tok),
                relays: vec![],
            },
        )
        .await?;
        assert!(matches!(
            timeout(WAIT, read_frame::<_, TeamResponse>(&mut hr))
                .await
                .expect("short HelloAck timed out")?,
            TeamResponse::HelloAck { .. }
        ));
        // Let the attestation expire BEFORE opening the RPC stream (hits top-of-`on_rpc` check!).
        while chrono::Utc::now().timestamp() < short_exp {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let (mut rs, mut rr) = timeout(WAIT, c_exp.open_bi()).await.expect("open_bi exp")?;
        write_frame(
            &mut rs,
            &TeamRequest::ReadThread {
                share_id: share_id.clone(),
                thread_id: t_h2.clone(),
                view: ThreadView::Records,
                before: None,
                min_share_set_version: Some(2),
            },
        )
        .await?;
        let exp_resp: TeamResponse = timeout(WAIT, read_frame(&mut rr))
            .await
            .expect("read attestation_expired timed out")?;
        assert!(
            matches!(exp_resp, TeamResponse::Error { ref code, .. } if code == "attestation_expired"),
            "already-expired connection must return attestation_expired frame, got {exp_resp:?}"
        );
    }

    // 6. >16 hosted shares (`scope: "all"`): share-only `op=list` returns all 18
    //    shares in one call with ZERO per-share P2P dials; targeted `op=members` dials ONLY warp 17!
    *mdir.shares.lock() = (0..18)
        .map(|i| super::DirectoryShare {
            share_id: format!("warp-share-{i:02}"),
            owner_id: format!("warp-owner-{i:02}"),
            target_kind: ShareTargetKind::Warp,
            target_id: format!("warp-id-{i:02}"),
            title: format!("Hosted Warp {i:02}"),
            summary: None,
            audience_kind: Some(AudienceKind::Org),
            host_ids: vec!["h-any".into()],
            permission: SharePermission::Read,
            version: 1,
        })
        .collect();
    let list1 = super::tool::execute_tool(
        &core_bob,
        &bob_caller,
        json!({"op": "list", "scope": "all"}),
    )
    .await?;
    assert_eq!(
        list1["shares"].as_array().unwrap().len(),
        18,
        "share-only list must return all 18 hosted shares in one call without a 16-dial cap"
    );
    assert_eq!(list1["truncated"], false);
    assert!(list1.get("nextCursor").is_none());
    let batch1 = std::mem::take(&mut *mdir.dialed_warps.lock());
    assert!(
        batch1.is_empty(),
        "op=list must perform zero P2P ListWarpThreads dials, got {batch1:?}"
    );
    let _m17 = super::tool::execute_tool(
        &core_bob,
        &bob_caller,
        json!({"op": "members", "id": "warp-share-17"}),
    )
    .await;
    let batch_q = std::mem::take(&mut *mdir.dialed_warps.lock());
    assert_eq!(
        batch_q,
        vec!["17"],
        "op=members(id=warp-share-17) must dial ONLY warp 17"
    );

    super::iroh_transport::TRANSPORTS
        .lock()
        .remove(&(dir_bob.path().to_path_buf(), core_bob.state.host.clone()));
    set_external_transport(Some(core_bob.state.host.clone()), None);
    tr_bob.clear();
    ep_ambig.shut(Close::restarting()).await;
    ep_hang.shut(Close::restarting()).await;
    ep_int.shut(Close::restarting()).await;
    ep_bob.shut(Close::restarting()).await;
    ep_h2.shut(Close::restarting()).await;
    ep_h1.shut(Close::restarting()).await;
    Ok(())
}

#[tokio::test]
async fn hosted_core_hardening_relay_tiebreak_expired_hello_and_outbox_toggle() -> Result<()> {
    // 1. Deterministic `hosted_peer_relays` eviction tiebreak (`updated_at_ms DESC, peer_id ASC`).
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let mut db = TeamSharingDb::open(dir.path(), &core.state.host)?;
    {
        let mut raw_conn = rusqlite::Connection::open(dir.path().join("team-sharing.sqlite"))?;
        let tx = raw_conn.transaction()?;
        for i in 0..260u32 {
            tx.execute(
                "INSERT INTO hosted_peer_relays(peer_id,relays_json,updated_at_ms) VALUES(?1,?2,?3)",
                rusqlite::params![
                    format!("peer-{i:04}"),
                    "[\"https://relay.example\"]",
                    1_000_000_i64
                ],
            )?;
        }
        tx.commit()?;
    }
    db.upsert_hosted_peer_relays("peer-0000", &["https://relay.example".into()])?;
    assert!(!db.hosted_peer_relays("peer-0000")?.is_empty());
    assert!(
        !db.hosted_peer_relays("peer-0001")?.is_empty(),
        "lowest peer_id tiebreak must survive same-ms prune"
    );
    assert!(
        db.hosted_peer_relays("peer-0259")?.is_empty(),
        "highest peer_id tiebreak must be pruned deterministically"
    );

    // 2. Handshake-time expired attestation JWT returns retryable `attestation_expired` frame
    //    (not `revoked`), and toggling `hosted_directory_enabled=false` keeps outbox replies retryable.
    struct ExpDir {
        root: std::path::PathBuf,
    }
    impl super::TeamDirectory for ExpDir {
        fn id(&self) -> &'static str {
            "mock-exp-3b2c1"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.root
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn verify_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: super::EndpointId,
            _: &'a str,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<super::VerifiedAttestation>>>
        {
            Box::pin(async { Err(anyhow::Error::new(super::TeamAttestationExpired)) })
        }
    }
    struct ExpMod(Arc<ExpDir>);
    impl crate::modules::ExtensionModule for ExpMod {
        fn id(&self) -> &'static str {
            "mock-exp-3b2c1-mod"
        }
        fn label(&self) -> &'static str {
            "Mock Exp 3b-2c-1"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let _ = crate::modules::register(Arc::new(ExpMod(Arc::new(ExpDir {
        root: dir.path().to_path_buf(),
    }))));
    let ep_srv = Endpoint::bind(
        loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core)),
    )
    .await?;
    let ep_cli = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let conn = timeout(
        WAIT,
        ep_cli.dialer().connect(
            river_pilot_net::iroh::EndpointAddr::new(ep_srv.id())
                .with_ip_addr(ep_addr_str(&ep_srv).parse()?),
            TEAM_ALPN,
        ),
    )
    .await
    .expect("connect timed out")?;
    let (mut s, mut r) = timeout(WAIT, conn.open_bi()).await.unwrap()?;
    write_frame(
        &mut s,
        &TeamRequest::Hello {
            version: TEAM_WIRE_VERSION,
            host_id: Some("cli".into()),
            attestation: Some("expired.jwt.sig".into()),
            relays: vec![],
        },
    )
    .await?;
    let resp: TeamResponse = timeout(WAIT, read_frame(&mut r)).await.unwrap()?;
    assert!(
        matches!(resp, TeamResponse::Error { ref code, .. } if code == "attestation_expired"),
        "expired handshake JWT must return attestation_expired, got {resp:?}"
    );
    let closed = timeout(WAIT, conn.closed()).await?;
    assert_eq!(
        river_pilot_net::CloseCode::of(&closed),
        Some(river_pilot_net::CloseCode::RETRY),
        "expired handshake JWT must close with CloseCode::RETRY"
    );
    assert_eq!(
        super::iroh_transport::map_remote_error("attestation_expired"),
        "Team attestation expired"
    );

    // 4. Outbox flush with `hosted_directory_enabled=false` keeps the reply row retryable (not deleted!).
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = false;
    let mut db_ob = TeamSharingDb::open(dir.path(), &core.state.host)?;
    db_ob.enqueue_reply(&super::TeamReplyOutboxEntry {
        request_id: "req-toggle-off".into(),
        peer_id: ep_cli.id().to_string(),
        payload_json: json!({
            "externalRequestId": "ext-toggle-off",
            "shareId": "srv-toggle",
            "threadId": "t-toggle",
            "callerEmail": "bob@example.com",
            "callerCompanyDomain": "example.com",
            "callerVerifiedOrg": true,
            "ok": true,
        })
        .to_string(),
        attempts: 0,
        next_retry_ms: 0,
        deadline_ms: chrono::Utc::now().timestamp_millis() + 600_000,
    })?;
    drop(db_ob);
    let dialer_srv = ep_srv.dialer();
    let tr = IrohTeamTransport::new(
        dir.path().to_path_buf(),
        core.state.host.clone(),
        Arc::new(move || Some(dialer_srv.clone())),
    );
    let _ = super::iroh_transport::flush_reply_outbox_with(&core, &tr).await?;
    let still_queued = TeamSharingDb::open(dir.path(), &core.state.host)?
        .due_replies(i64::MAX)?
        .into_iter()
        .any(|r| r.request_id == "req-toggle-off");
    assert!(
        still_queued,
        "temporarily disabling hosted directory must keep outbox replies retryable instead of deleting them"
    );
    // Turning OFF global team sharing (`iroh_enabled = Some(false)`) while
    // `hosted_directory_enabled == false` MUST permanently reject & drop queued hosted replies!
    TeamSharingDb::open(dir.path(), &core.state.host)?.mark_reply_attempt("req-toggle-off", 0)?;
    core.state.config.lock().team_sharing.iroh_enabled = Some(false);
    let _ = super::iroh_transport::flush_reply_outbox_with(&core, &tr).await?;
    let after_global_off = TeamSharingDb::open(dir.path(), &core.state.host)?
        .due_replies(i64::MAX)?
        .into_iter()
        .any(|r| r.request_id == "req-toggle-off");
    assert!(
        !after_global_off,
        "global kill switch (iroh_enabled=false) must permanently drop hosted outbox replies even when hosted_directory_enabled=false"
    );
    core.state.config.lock().team_sharing.iroh_enabled = None;

    // 5. Two-step `op=list` (share-level metadata only, zero per-share P2P dials) + on-demand
    //    single-owner `op=members` inspection, `limit`/`query` filtering, provider timeout
    //    isolation, stalled-peer resilience, 33-peer (>32) batch rotation, and cross-version compat.
    struct PageDir {
        id: &'static str,
        root: std::path::PathBuf,
        n_shares: usize,
        list_delay: Duration,
        dials: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl super::TeamDirectory for PageDir {
        fn id(&self) -> &'static str {
            self.id
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.root
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            let delay = self.list_delay;
            // Return shares in deliberately reversed order so tests prove deterministic sorting!
            let shares = (0..self.n_shares)
                .rev()
                .map(|i| super::DirectoryShare {
                    share_id: format!("{}-s-{i:02}", self.id),
                    owner_id: format!("{}-owner-{i:02}", self.id),
                    target_kind: ShareTargetKind::Warp,
                    target_id: format!("{}-w-{i:02}", self.id),
                    title: format!("{} warp {i:02}", self.id),
                    summary: None,
                    audience_kind: Some(AudienceKind::Org),
                    host_ids: vec!["h1".into()],
                    permission: SharePermission::Read,
                    version: 1,
                })
                .collect();
            Box::pin(async move {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                Ok(shares)
            })
        }
        fn resolve_owner_hosts<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: &'a str,
            _: Option<&'a str>,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryHost>>> {
            self.dials.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { Ok(vec![]) })
        }
    }
    struct PagePairMod(&'static str, Vec<Arc<PageDir>>);
    impl crate::modules::ExtensionModule for PagePairMod {
        fn id(&self) -> &'static str {
            self.0
        }
        fn label(&self) -> &'static str {
            "Mock Page 3b-2c-1"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            self.1
                .iter()
                .map(|d| d.clone() as Arc<dyn super::TeamDirectory>)
                .collect()
        }
    }
    let dir_pg = tempfile::tempdir()?;
    let core_pg = core_at(dir_pg.path())?;
    core_pg
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    // Create 1 local share + register Provider B BEFORE Provider A so deterministic sorting by
    // `dir.id()` + `share_id` is explicitly verified!
    let t_local = create_thread(&core_pg, "Local paginated thread")?;
    let _ = super::rpcs::upsert_live(
        &core_pg,
        None,
        super::UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_local,
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: vec![],
            host_ids: vec![core_pg.state.host.clone()],
        },
        None,
    )
    .await?;
    let dials_pg = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _ = crate::modules::register(Arc::new(PagePairMod(
        "mock-page-pair-3b2c1-mod",
        vec![
            Arc::new(PageDir {
                id: "page-b",
                root: dir_pg.path().to_path_buf(),
                n_shares: 18,
                list_delay: Duration::ZERO,
                dials: dials_pg.clone(),
            }),
            Arc::new(PageDir {
                id: "page-a",
                root: dir_pg.path().to_path_buf(),
                n_shares: 18,
                list_delay: Duration::ZERO,
                dials: dials_pg.clone(),
            }),
        ],
    )));
    let caller_pg = create_thread(&core_pg, "Pagination caller")?;

    // (a) Deterministic share-only listing with ZERO P2P dials: 1 local + 18 page-a + 18 page-b
    //     = all 37 shares returned cleanly in ONE call, identical across repeated invocations!
    dials_pg.store(0, std::sync::atomic::Ordering::SeqCst);
    let first_a =
        super::tool::execute_tool(&core_pg, &caller_pg, json!({"op": "list", "scope": "all"}))
            .await?;
    let first_b =
        super::tool::execute_tool(&core_pg, &caller_pg, json!({"op": "list", "scope": "all"}))
            .await?;
    assert_eq!(
        first_a["shares"], first_b["shares"],
        "repeated listings must be 100% deterministic"
    );
    let all_arr = first_a["shares"].as_array().unwrap();
    assert_eq!(
        all_arr.len(),
        37,
        "all 37 shares must return in one list call without a 16-dial cap"
    );
    assert_eq!(first_a["truncated"], false);
    assert!(all_arr[0].get("id").is_some());
    assert!(
        all_arr[1]["framedListing"]
            .as_str()
            .unwrap()
            .contains("page-a-s-00")
    );
    assert!(
        all_arr[18]["framedListing"]
            .as_str()
            .unwrap()
            .contains("page-a-s-17")
    );
    assert!(
        all_arr[19]["framedListing"]
            .as_str()
            .unwrap()
            .contains("page-b-s-00")
    );
    assert!(
        all_arr[36]["framedListing"]
            .as_str()
            .unwrap()
            .contains("page-b-s-17")
    );
    assert_eq!(
        dials_pg.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "op=list must perform zero per-share P2P dials"
    );

    // (b) `limit` truncation (`limit=10` returns deterministic first 10 with `truncated: true`)
    //     and `query` narrowing (`query="page-b-s-17"` returns exact match with `truncated: false`),
    //     all with zero P2P dials!
    let lim = super::tool::execute_tool(
        &core_pg,
        &caller_pg,
        json!({"op": "list", "scope": "all", "limit": 10}),
    )
    .await?;
    assert_eq!(lim["shares"].as_array().unwrap().len(), 10);
    assert_eq!(lim["truncated"], true);
    assert_eq!(lim["shares"].as_array().unwrap(), &all_arr[..10]);
    let q_only = super::tool::execute_tool(
        &core_pg,
        &caller_pg,
        json!({"op": "list", "scope": "company", "query": "page-b-s-17"}),
    )
    .await?;
    assert_eq!(q_only["shares"].as_array().unwrap().len(), 1);
    assert_eq!(q_only["truncated"], false);
    assert!(
        q_only["shares"][0]["framedListing"]
            .as_str()
            .unwrap()
            .contains("page-b-s-17")
    );
    assert_eq!(dials_pg.load(std::sync::atomic::Ordering::SeqCst), 0);

    // (d) Hanging Provider A on `list_shares` bounded by `dir_deadline` never blocks Provider B!
    let dir_hang = tempfile::tempdir()?;
    let core_hang = core_at(dir_hang.path())?;
    core_hang
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let dials_h = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _ = crate::modules::register(Arc::new(PagePairMod(
        "mock-page-hang-3b2c1-mod",
        vec![
            Arc::new(PageDir {
                id: "hang-a",
                root: dir_hang.path().to_path_buf(),
                n_shares: 8,
                list_delay: Duration::from_secs(10),
                dials: dials_h.clone(),
            }),
            Arc::new(PageDir {
                id: "hang-b",
                root: dir_hang.path().to_path_buf(),
                n_shares: 4,
                list_delay: Duration::ZERO,
                dials: dials_h.clone(),
            }),
        ],
    )));
    let caller_hang = create_thread(&core_hang, "Hang caller")?;
    let hang_resp = super::tool::execute_list_with_budget_for_test(
        &core_hang,
        &caller_hang,
        json!({"op": "list", "scope": "company"}),
        Duration::from_millis(1200),
    )
    .await?;
    assert_eq!(
        hang_resp["shares"].as_array().unwrap().len(),
        4,
        "Provider B's 4 shares must still be returned when Provider A hangs on list_shares"
    );
    assert_eq!(hang_resp["truncated"], true);

    let dir_cap40 = tempfile::tempdir()?;
    let core_cap40 = core_at(dir_cap40.path())?;
    let caller_cap40 = create_thread(&core_cap40, "Cap40 caller")?;
    let now_c40 = chrono::Utc::now().timestamp_millis();
    // Multi-host hosted share whose `"share"` root route expired while single-host `"thread"`
    // member rows for `h1` & `h2` are still live: `op=members` MUST NOT fall back to a single-host
    // `"thread"` row (which would dial only `h1` and prune `h2`'s threads); it requires `op=list`
    // rediscovery and leaves BOTH `h1` and `h2` cached routes intact!
    {
        let mut db = TeamSharingDb::open(dir_cap40.path(), &core_cap40.state.host)?;
        db.upsert_remote_routes_batch(&[
            RemoteRoute {
                namespace: "dir:mock-mh".into(),
                root_share_id: "mh-expired-root".into(),
                version: 1,
                object_kind: "share".into(),
                object_id: "mh-expired-root".into(),
                owner_id: "alice@example.com".into(),
                host_id: super::encode_route_hosts(&["h1".into(), "h2".into()]),
                expires_at_ms: now_c40 - 1_000,
            },
            RemoteRoute {
                namespace: "dir:mock-mh".into(),
                root_share_id: "mh-expired-root".into(),
                version: 1,
                object_kind: "thread".into(),
                object_id: "mh-th-h1".into(),
                owner_id: "alice@example.com".into(),
                host_id: "h1".into(),
                expires_at_ms: now_c40 + 600_000,
            },
            RemoteRoute {
                namespace: "dir:mock-mh".into(),
                root_share_id: "mh-expired-root".into(),
                version: 1,
                object_kind: "thread".into(),
                object_id: "mh-th-h2".into(),
                owner_id: "alice@example.com".into(),
                host_id: "h2".into(),
                expires_at_ms: now_c40 + 600_000,
            },
        ])?;
    }
    let exp_root_err = super::tool::execute_tool(
        &core_cap40,
        &caller_cap40,
        json!({"op": "members", "id": "mh-expired-root"}),
    )
    .await
    .expect_err("expired hosted share root route must require op=list rediscovery");
    assert!(
        exp_root_err
            .to_string()
            .contains("call team_share(op=\"list\") first")
    );
    let db_mh = TeamSharingDb::open_if_exists_read_only(dir_cap40.path())?.unwrap();
    assert!(
        !db_mh
            .active_remote_routes("thread", "mh-th-h1", now_c40)?
            .is_empty()
    );
    assert!(
        !db_mh
            .active_remote_routes("thread", "mh-th-h2", now_c40)?
            .is_empty()
    );
    drop(db_mh);
    // Multi-host hosted share `[mh-h1, mh-h2]` where `mh-h2` is offline/absent from
    // `resolve_owner_hosts`:
    // (1) When `mh-h1` returns non-truncated `[mh-h1-live]`, `op=members` MUST report
    //     `truncated=true` and `mh-h2` in `errors`, cache `mh-h1-live`, and PRESERVE
    //     `mh-h2`'s cached `mh-h2-cached`!
    // (2) When `mh-h1` returns `not_found` while `mh-h2` is absent, `op=members` errors
    //     WITHOUT deleting the share root or `mh-h2`'s cached route!
    let mh_h1_not_found = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mh_h1_flag = mh_h1_not_found.clone();
    let srv_mh_h1 = RawTeamServer {
        handler: Arc::new(move |req| match req["op"].as_str().unwrap_or("") {
            "hello" => json!({
                "kind": "helloAck",
                "version": TEAM_WIRE_VERSION,
                "host_id": "mh-h1",
                "share_set_version": 1,
                "supports_reply_delivery": true
            }),
            "listWarpThreads" => {
                if mh_h1_flag.load(std::sync::atomic::Ordering::SeqCst) {
                    json!({"kind": "error", "code": "not_found", "message": "missing on h1"})
                } else {
                    json!({
                        "kind": "warpThreads",
                        "version": 1,
                        "shareId": "mh-offline-share",
                        "shareSetVersion": 1,
                        "targetKind": "warp",
                        "targetId": "mh-w1",
                        "truncated": false,
                        "threads": [{
                            "id": "mh-h1-live",
                            "title": "H1 Live Thread",
                            "status": "idle",
                            "placement": "active",
                            "parent": null,
                            "warp": "mh-w1",
                            "updatedAt": "2026-12-20T00:00:00Z",
                            "permission": "read"
                        }]
                    })
                }
            }
            _ => json!({"kind": "error", "code": "bad_request", "message": "err"}),
        }),
    };
    let ep_mh_h1 =
        Endpoint::bind(loopback_options(SecretKey::generate()).protocol(Arc::new(srv_mh_h1)))
            .await?;
    let ep_mh_cli = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let dir_mh_off = tempfile::tempdir()?;
    let core_mh_off = core_at(dir_mh_off.path())?;
    core_mh_off
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    struct OfflineHostDir {
        root: std::path::PathBuf,
        h1_ep: river_pilot_net::EndpointId,
        h1_addr: String,
    }
    impl super::TeamDirectory for OfflineHostDir {
        fn id(&self) -> &'static str {
            "mock-mh-offline"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.root
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn resolve_owner_hosts<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: &'a str,
            _: Option<&'a str>,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryHost>>> {
            let (ep, addr) = (self.h1_ep.to_string(), self.h1_addr.clone());
            Box::pin(async move {
                Ok(vec![super::DirectoryHost {
                    host_id: "mh-h1".into(),
                    host_name: "mh-h1".into(),
                    endpoint_id: ep,
                    relays: vec![],
                    addrs: vec![addr],
                    applied_version: 1,
                    last_seen_at_ms: chrono::Utc::now().timestamp_millis(),
                }])
            })
        }
        fn mint_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: river_pilot_net::EndpointId,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<String>>> {
            Box::pin(async { Ok(Some("mock.attest.jwt".into())) })
        }
    }
    struct OfflineHostMod(Arc<OfflineHostDir>);
    impl crate::modules::ExtensionModule for OfflineHostMod {
        fn id(&self) -> &'static str {
            "mock-mh-offline-mod"
        }
        fn label(&self) -> &'static str {
            "Mock MH Offline"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }
    let _ = crate::modules::register(Arc::new(OfflineHostMod(Arc::new(OfflineHostDir {
        root: dir_mh_off.path().to_path_buf(),
        h1_ep: ep_mh_h1.id(),
        h1_addr: ep_addr_str(&ep_mh_h1),
    }))));
    let dialer_mh = ep_mh_cli.dialer();
    let tr_mh = test_daemon_transport(&core_mh_off, Arc::new(move || Some(dialer_mh.clone())));
    super::iroh_transport::TRANSPORTS.lock().insert(
        (
            dir_mh_off.path().to_path_buf(),
            core_mh_off.state.host.clone(),
        ),
        tr_mh.clone(),
    );
    let now_mh = chrono::Utc::now().timestamp_millis();
    {
        let mut db = TeamSharingDb::open(dir_mh_off.path(), &core_mh_off.state.host)?;
        db.upsert_remote_routes_batch(&[
            RemoteRoute {
                namespace: "dir:mock-mh-offline".into(),
                root_share_id: "mh-offline-share".into(),
                version: 1,
                object_kind: "share".into(),
                object_id: "mh-offline-share".into(),
                owner_id: "alice@example.com".into(),
                host_id: super::encode_route_hosts(&["mh-h1".into(), "mh-h2".into()]),
                expires_at_ms: now_mh + 600_000,
            },
            RemoteRoute {
                namespace: "dir:mock-mh-offline".into(),
                root_share_id: "mh-offline-share".into(),
                version: 1,
                object_kind: "thread".into(),
                object_id: "mh-h1-stale".into(),
                owner_id: "alice@example.com".into(),
                host_id: "mh-h1".into(),
                expires_at_ms: now_mh + 600_000,
            },
            RemoteRoute {
                namespace: "dir:mock-mh-offline".into(),
                root_share_id: "mh-offline-share".into(),
                version: 1,
                object_kind: "thread".into(),
                object_id: "mh-h2-cached".into(),
                owner_id: "alice@example.com".into(),
                host_id: "mh-h2".into(),
                expires_at_ms: now_mh + 600_000,
            },
        ])?;
    }
    let caller_mh = create_thread(&core_mh_off, "MH offline caller")?;
    let mh_res = super::tool::execute_tool(
        &core_mh_off,
        &caller_mh,
        json!({"op": "members", "id": "mh-offline-share"}),
    )
    .await?;
    assert_eq!(mh_res["truncated"], true);
    assert!(
        mh_res["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e.as_str().unwrap_or("").contains("mh-h2")),
        "missing allowed host mh-h2 must be reported in errors: {mh_res}"
    );
    let db_mh2 = TeamSharingDb::open_if_exists_read_only(dir_mh_off.path())?.unwrap();
    assert!(
        !db_mh2
            .active_remote_routes("thread", "mh-h1-live", now_mh)?
            .is_empty(),
        "live thread on mh-h1 must be cached"
    );
    assert!(
        !db_mh2
            .active_remote_routes("thread", "mh-h2-cached", now_mh)?
            .is_empty(),
        "cached thread on offline/unresolved host mh-h2 must be preserved"
    );
    drop(db_mh2);
    // Case (2): mh-h1 returns not_found while mh-h2 is absent -> must NOT evict share or mh-h2!
    mh_h1_not_found.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        super::tool::execute_tool(
            &core_mh_off,
            &caller_mh,
            json!({"op": "members", "id": "mh-offline-share"}),
        )
        .await
        .is_err()
    );
    let db_mh3 = TeamSharingDb::open_if_exists_read_only(dir_mh_off.path())?.unwrap();
    assert!(
        !db_mh3
            .active_remote_routes("share", "mh-offline-share", now_mh)?
            .is_empty(),
        "share root must survive when only mh-h1 returned not_found and mh-h2 was offline"
    );
    assert!(
        !db_mh3
            .active_remote_routes("thread", "mh-h2-cached", now_mh)?
            .is_empty(),
        "mh-h2 cached route must survive when only mh-h1 returned not_found and mh-h2 was offline"
    );
    drop(db_mh3);
    // Case (3): Hosted share narrowed from `[mh-h1, mh-h2]` (v1) to `[mh-h1]` (v2):
    //   (a) `op=members` with narrowed `allowed_hosts = ["mh-h1"]` (v2) prunes removed `"mh-h2"`
    //       thread & brief routes and bumps surviving `"mh-h1"` brief route to `version == 2`.
    //   (b) `op=list` returning narrowed `["mh-h1"]` (v3) bumps surviving `"mh-h1"` thread & brief
    //       routes to `version == 3`, evicts removed `"mh-h2"` routes, and evicts revoked shares
    //       that disappeared from `dir.list_shares()`!
    mh_h1_not_found.store(false, std::sync::atomic::Ordering::SeqCst);
    {
        let mut db = TeamSharingDb::open(dir_mh_off.path(), &core_mh_off.state.host)?;
        db.upsert_remote_routes_batch(&[
            RemoteRoute {
                namespace: "dir:mock-mh-offline".into(),
                root_share_id: "mh-offline-share".into(),
                version: 2,
                object_kind: "share".into(),
                object_id: "mh-offline-share".into(),
                owner_id: "alice@example.com".into(),
                host_id: super::encode_route_hosts(&["mh-h1".into()]),
                expires_at_ms: now_mh + 600_000,
            },
            RemoteRoute {
                namespace: "dir:mock-mh-offline".into(),
                root_share_id: "mh-offline-share".into(),
                version: 1,
                object_kind: "brief".into(),
                object_id: "mh-h1-brief".into(),
                owner_id: "alice@example.com".into(),
                host_id: "mh-h1".into(),
                expires_at_ms: now_mh + 600_000,
            },
            RemoteRoute {
                namespace: "dir:mock-mh-offline".into(),
                root_share_id: "mh-offline-share".into(),
                version: 1,
                object_kind: "brief".into(),
                object_id: "mh-h2-brief".into(),
                owner_id: "alice@example.com".into(),
                host_id: "mh-h2".into(),
                expires_at_ms: now_mh + 600_000,
            },
        ])?;
    }
    let mh_narrow = super::tool::execute_tool(
        &core_mh_off,
        &caller_mh,
        json!({"op": "members", "id": "mh-offline-share"}),
    )
    .await?;
    assert_eq!(mh_narrow["truncated"], false);
    assert!(mh_narrow["errors"].as_array().unwrap().is_empty());
    let db_mh4 = TeamSharingDb::open_if_exists_read_only(dir_mh_off.path())?.unwrap();
    assert!(
        db_mh4
            .active_remote_routes("thread", "mh-h2-cached", now_mh)?
            .is_empty(),
        "removed host mh-h2 thread route must be pruned on narrowed op=members"
    );
    assert!(
        db_mh4
            .active_remote_routes("brief", "mh-h2-brief", now_mh)?
            .is_empty(),
        "removed host mh-h2 brief route must be pruned on narrowed op=members"
    );
    assert_eq!(
        db_mh4
            .active_remote_routes("brief", "mh-h1-brief", now_mh)?
            .first()
            .expect("mh-h1 brief preserved")
            .version,
        2,
        "surviving mh-h1 brief route must bump to root_route.version == 2"
    );
    drop(db_mh4);
    // Now verify `op=list` (`sync_hosted_directory_routes`) bumps versions, evicts removed-host
    // routes, and preserves omitted shares (avoiding heuristic deletion on lagging replicas)!
    let mut db_mh_sync = TeamSharingDb::open(dir_mh_off.path(), &core_mh_off.state.host)?;
    db_mh_sync.upsert_remote_routes_batch(&[
        RemoteRoute {
            namespace: "dir:mock-mh-offline".into(),
            root_share_id: "mh-offline-share".into(),
            version: 1,
            object_kind: "thread".into(),
            object_id: "mh-h2-readded".into(),
            owner_id: "alice@example.com".into(),
            host_id: "mh-h2".into(),
            expires_at_ms: now_mh + 600_000,
        },
        RemoteRoute {
            namespace: "dir:mock-mh-offline".into(),
            root_share_id: "mh-revoked-share".into(),
            version: 1,
            object_kind: "share".into(),
            object_id: "mh-revoked-share".into(),
            owner_id: "alice@example.com".into(),
            host_id: "mh-h1".into(),
            expires_at_ms: now_mh + 600_000,
        },
    ])?;
    drop(db_mh_sync);
    let narrowed_v3 = super::DirectoryShare {
        share_id: "mh-offline-share".into(),
        owner_id: "alice@example.com".into(),
        target_kind: ShareTargetKind::Warp,
        target_id: "mh-w1".into(),
        title: "Narrowed V3".into(),
        summary: None,
        audience_kind: Some(AudienceKind::Org),
        host_ids: vec!["mh-h1".into()],
        permission: SharePermission::Read,
        version: 3,
    };
    super::iroh_transport::sync_hosted_directory_routes(
        dir_mh_off.path(),
        &core_mh_off.state.host,
        "dir:mock-mh-offline".into(),
        &[narrowed_v3],
    )
    .await?;
    let db_mh5 = TeamSharingDb::open_if_exists_read_only(dir_mh_off.path())?.unwrap();
    assert_eq!(
        db_mh5
            .active_remote_routes("thread", "mh-h1-live", now_mh)?
            .first()
            .expect("mh-h1-live preserved")
            .version,
        3,
        "sync_hosted_directory_routes must bump surviving member thread route version to 3"
    );
    assert_eq!(
        db_mh5
            .active_remote_routes("brief", "mh-h1-brief", now_mh)?
            .first()
            .expect("mh-h1-brief preserved")
            .version,
        3,
        "sync_hosted_directory_routes must bump surviving brief route version to 3"
    );
    assert!(
        db_mh5
            .active_remote_routes("thread", "mh-h2-readded", now_mh)?
            .is_empty(),
        "sync_hosted_directory_routes must evict removed-host mh-h2 thread routes"
    );
    // Omitted share (`mh-revoked-share`) is NOT heuristically deleted by a potentially lagging
    // `list_shares()` response; confirmed `not_found`/`revoked` RPCs evict it immediately.
    assert!(
        !db_mh5
            .active_remote_routes("share", "mh-revoked-share", now_mh)?
            .is_empty(),
        "sync_hosted_directory_routes must not heuristically delete omitted shares on lagging replicas"
    );
    drop(db_mh5);
    // Case (4): Overlapping stale `v1` (`["race-h1"]`) `op=members` racing with a concurrent `v2`
    // (`["race-h1", "race-h2"]`) refresh + `race-h2` route discovery MUST NOT prune `v2`'s newly
    // added `race-h2` thread or brief routes, out-of-order stale `op=list` snapshots MUST NOT
    // downgrade `v2` roots or evict newer shares/hosts, and an in-flight `op=members` completing
    // after share revocation MUST NOT resurrect orphan `"thread"` routes!
    #[derive(Debug)]
    struct GatedMembersServer {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    impl river_pilot_net::Protocol for GatedMembersServer {
        fn alpn(&self) -> &[u8] {
            TEAM_ALPN
        }
        fn knows(&self, _: &river_pilot_net::EndpointId) -> bool {
            true
        }
        fn pool_for(&self, _: &river_pilot_net::EndpointId) -> river_pilot_net::Pool {
            river_pilot_net::Pool::Team
        }
        fn after_welcome_bidi_streams(&self) -> u32 {
            4
        }
        fn after_welcome_uni_streams(&self) -> u32 {
            0
        }
        fn serve(
            &self,
            conn: river_pilot_net::Unwelcomed,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>> {
            let (entered, release) = (self.entered.clone(), self.release.clone());
            Box::pin(async move {
                let Ok((mut s, mut r)) = conn.accept_stream().await else {
                    return;
                };
                let Ok(_first) = read_frame::<_, serde_json::Value>(&mut r).await else {
                    return;
                };
                let Ok(w) = conn.welcome("gate-cli") else {
                    return;
                };
                let _ = write_frame(
                    &mut s,
                    &json!({
                        "kind": "helloAck",
                        "version": TEAM_WIRE_VERSION,
                        "host_id": "race-h1",
                        "share_set_version": 1,
                        "supports_reply_delivery": true
                    }),
                )
                .await;
                let _ = s.finish();
                while let Ok((mut send, mut recv)) = w.connection().accept_bi().await {
                    let (entered, release) = (entered.clone(), release.clone());
                    tokio::spawn(async move {
                        let Ok(req) = read_frame::<_, serde_json::Value>(&mut recv).await else {
                            return;
                        };
                        if req["op"].as_str() == Some("listWarpThreads") {
                            entered.notify_one();
                            release.notified().await;
                            let _ = write_frame(
                                &mut send,
                                &json!({
                                    "kind": "warpThreads",
                                    "version": 1,
                                    "shareId": "race-share",
                                    "shareSetVersion": 1,
                                    "targetKind": "warp",
                                    "targetId": "race-w1",
                                    "truncated": false,
                                    "threads": [{
                                        "id": "race-h1-t1",
                                        "title": "Race H1 Thread",
                                        "status": "idle",
                                        "placement": "active",
                                        "parent": null,
                                        "warp": "race-w1",
                                        "updatedAt": "2026-12-20T00:00:00Z",
                                        "permission": "read"
                                    }]
                                }),
                            )
                            .await;
                            let _ = send.finish();
                        }
                    });
                }
            })
        }
    }
    let race_entered = Arc::new(tokio::sync::Notify::new());
    let race_release = Arc::new(tokio::sync::Notify::new());
    let ep_race_h1 = Endpoint::bind(loopback_options(SecretKey::generate()).protocol(Arc::new(
        GatedMembersServer {
            entered: race_entered.clone(),
            release: race_release.clone(),
        },
    )))
    .await?;
    let ep_race_cli = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let dir_race = tempfile::tempdir()?;
    let core_race = core_at(dir_race.path())?;
    core_race
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    struct RaceDir {
        root: std::path::PathBuf,
        h1_ep: river_pilot_net::EndpointId,
        h1_addr: String,
    }
    impl super::TeamDirectory for RaceDir {
        fn id(&self) -> &'static str {
            "mock-race-dir"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.root
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn resolve_owner_hosts<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: &'a str,
            _: Option<&'a str>,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryHost>>> {
            let (ep, addr) = (self.h1_ep.to_string(), self.h1_addr.clone());
            Box::pin(async move {
                Ok(vec![super::DirectoryHost {
                    host_id: "race-h1".into(),
                    host_name: "race-h1".into(),
                    endpoint_id: ep,
                    relays: vec![],
                    addrs: vec![addr],
                    applied_version: 1,
                    last_seen_at_ms: chrono::Utc::now().timestamp_millis(),
                }])
            })
        }
        fn mint_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: river_pilot_net::EndpointId,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<String>>> {
            Box::pin(async { Ok(Some("mock.race.jwt".into())) })
        }
    }
    struct RaceMod(Arc<RaceDir>);
    impl crate::modules::ExtensionModule for RaceMod {
        fn id(&self) -> &'static str {
            "mock-race-dir-mod"
        }
        fn label(&self) -> &'static str {
            "Mock Race Dir"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }
    let _ = crate::modules::register(Arc::new(RaceMod(Arc::new(RaceDir {
        root: dir_race.path().to_path_buf(),
        h1_ep: ep_race_h1.id(),
        h1_addr: ep_addr_str(&ep_race_h1),
    }))));
    let dialer_race = ep_race_cli.dialer();
    let tr_race = test_daemon_transport(&core_race, Arc::new(move || Some(dialer_race.clone())));
    super::iroh_transport::TRANSPORTS.lock().insert(
        (dir_race.path().to_path_buf(), core_race.state.host.clone()),
        tr_race.clone(),
    );
    let now_r = chrono::Utc::now().timestamp_millis();
    // Seed v1 share with `["race-h1"]` only.
    let v1_share = super::DirectoryShare {
        share_id: "race-share".into(),
        owner_id: "alice@example.com".into(),
        target_kind: ShareTargetKind::Warp,
        target_id: "race-w1".into(),
        title: "Race V1".into(),
        summary: None,
        audience_kind: Some(AudienceKind::Org),
        host_ids: vec!["race-h1".into()],
        permission: SharePermission::Read,
        version: 1,
    };
    super::iroh_transport::sync_hosted_directory_routes(
        dir_race.path(),
        &core_race.state.host,
        "dir:mock-race-dir".into(),
        std::slice::from_ref(&v1_share),
    )
    .await?;
    let caller_race = create_thread(&core_race, "Race caller")?;
    let core_race_bg = core_race.clone();
    let caller_race_bg = caller_race.clone();
    let stale_task = tokio::spawn(async move {
        super::tool::execute_tool(
            &core_race_bg,
            &caller_race_bg,
            json!({"op": "members", "id": "race-share"}),
        )
        .await
    });
    // Wait until the v1 `op=members` RPC is in-flight on `race-h1`.
    timeout(WAIT, race_entered.notified()).await?;
    // Concurrently refresh the share to v2 with `["race-h1", "race-h2"]` + new share `race-share-new`!
    super::iroh_transport::sync_hosted_directory_routes(
        dir_race.path(),
        &core_race.state.host,
        "dir:mock-race-dir".into(),
        &[
            super::DirectoryShare {
                share_id: "race-share".into(),
                owner_id: "alice@example.com".into(),
                target_kind: ShareTargetKind::Warp,
                target_id: "race-w1".into(),
                title: "Race V2".into(),
                summary: None,
                audience_kind: Some(AudienceKind::Org),
                host_ids: vec!["race-h1".into(), "race-h2".into()],
                permission: SharePermission::Read,
                version: 2,
            },
            super::DirectoryShare {
                share_id: "race-share-new".into(),
                owner_id: "alice@example.com".into(),
                target_kind: ShareTargetKind::Warp,
                target_id: "race-w2".into(),
                title: "New Share V2".into(),
                summary: None,
                audience_kind: Some(AudienceKind::Org),
                host_ids: vec!["race-h2".into()],
                permission: SharePermission::Read,
                version: 1,
            },
        ],
    )
    .await?;
    {
        let mut db = TeamSharingDb::open(dir_race.path(), &core_race.state.host)?;
        db.upsert_remote_routes_batch(&[
            RemoteRoute {
                namespace: "dir:mock-race-dir".into(),
                root_share_id: "race-share".into(),
                version: 2,
                object_kind: "thread".into(),
                object_id: "race-h2-v2-thread".into(),
                owner_id: "alice@example.com".into(),
                host_id: "race-h2".into(),
                expires_at_ms: now_r + 600_000,
            },
            RemoteRoute {
                namespace: "dir:mock-race-dir".into(),
                root_share_id: "race-share".into(),
                version: 2,
                object_kind: "brief".into(),
                object_id: "race-h2-v2-brief".into(),
                owner_id: "alice@example.com".into(),
                host_id: "race-h2".into(),
                expires_at_ms: now_r + 600_000,
            },
        ])?;
    }
    // Release the slow v1 `op=members` lookup; its write MUST NOT delete v2's `race-h2` routes!
    race_release.notify_one();
    let _ = timeout(WAIT, stale_task).await??;
    // Also deliver (a) a delayed stale `v1` snapshot, (b) a lagging-replica snapshot carrying
    // unchanged `[race-share-new@v1]` omitting `race-share`, (c) an empty lagging-replica snapshot
    // (`&[]`), AND (d) an overlapping earlier-started snapshot completing AFTER the empty snapshot
    // with a brand-new share `race-share-late-fresh`:
    // - Stale/lagging snapshots MUST NOT downgrade `race-share`, prune `race-h2`, or erase shares;
    // - Newly discovered `race-share-late-fresh` MUST still be cached (never discarded by start order)!
    super::iroh_transport::sync_hosted_directory_routes(
        dir_race.path(),
        &core_race.state.host,
        "dir:mock-race-dir".into(),
        std::slice::from_ref(&v1_share),
    )
    .await?;
    super::iroh_transport::sync_hosted_directory_routes(
        dir_race.path(),
        &core_race.state.host,
        "dir:mock-race-dir".into(),
        &[super::DirectoryShare {
            share_id: "race-share-new".into(),
            owner_id: "alice@example.com".into(),
            target_kind: ShareTargetKind::Warp,
            target_id: "race-w2".into(),
            title: "New Share V2".into(),
            summary: None,
            audience_kind: Some(AudienceKind::Org),
            host_ids: vec!["race-h2".into()],
            permission: SharePermission::Read,
            version: 1,
        }],
    )
    .await?;
    super::iroh_transport::sync_hosted_directory_routes(
        dir_race.path(),
        &core_race.state.host,
        "dir:mock-race-dir".into(),
        &[],
    )
    .await?;
    super::iroh_transport::sync_hosted_directory_routes(
        dir_race.path(),
        &core_race.state.host,
        "dir:mock-race-dir".into(),
        &[super::DirectoryShare {
            share_id: "race-share-late-fresh".into(),
            owner_id: "alice@example.com".into(),
            target_kind: ShareTargetKind::Warp,
            target_id: "race-w3".into(),
            title: "Late Fresh Share".into(),
            summary: None,
            audience_kind: Some(AudienceKind::Org),
            host_ids: vec!["race-h1".into()],
            permission: SharePermission::Read,
            version: 1,
        }],
    )
    .await?;
    let db_r = TeamSharingDb::open_if_exists_read_only(dir_race.path())?.unwrap();
    assert!(
        !db_r
            .active_remote_routes("share", "race-share-late-fresh", now_r)?
            .is_empty(),
        "overlapping list completing after an empty response must still cache newly discovered shares"
    );
    assert_eq!(
        db_r.active_remote_routes("share", "race-share", now_r)?
            .first()
            .expect("race-share root preserved")
            .version,
        2,
        "stale v1 / lagging-replica op=list must not downgrade or erase race-share"
    );
    assert!(
        !db_r
            .active_remote_routes("share", "race-share-new", now_r)?
            .is_empty(),
        "stale / empty lagging-replica op=list must not erase newly discovered race-share-new"
    );
    assert!(
        !db_r
            .active_remote_routes("thread", "race-h2-v2-thread", now_r)?
            .is_empty(),
        "stale v1 op=members / op=list must not prune v2 race-h2 thread route"
    );
    assert!(
        !db_r
            .active_remote_routes("brief", "race-h2-v2-brief", now_r)?
            .is_empty(),
        "stale v1 op=members / op=list must not prune v2 race-h2 brief route"
    );
    drop(db_r);
    // Confirmed share eviction (e.g. `delete_remote_routes_for_share` on `not_found`/`revoked`)
    // while another `op=members` is in-flight MUST NOT resurrect orphan `"thread"` routes!
    let core_rev_bg = core_race.clone();
    let caller_rev_bg = caller_race.clone();
    let rev_members_task = tokio::spawn(async move {
        super::tool::execute_tool(
            &core_rev_bg,
            &caller_rev_bg,
            json!({"op": "members", "id": "race-share"}),
        )
        .await
    });
    timeout(WAIT, race_entered.notified()).await?;
    TeamSharingDb::open(dir_race.path(), &core_race.state.host)?.delete_remote_routes_for_share(
        "dir:mock-race-dir",
        "race-share",
        2,
    )?;
    race_release.notify_one();
    let _ = timeout(WAIT, rev_members_task).await??;
    let db_r2 = TeamSharingDb::open_if_exists_read_only(dir_race.path())?.unwrap();
    assert!(
        db_r2
            .active_remote_routes("thread", "race-h1-t1", now_r)?
            .is_empty(),
        "in-flight op=members completing after confirmed share eviction must not resurrect orphan thread routes"
    );
    drop(db_r2);
    super::iroh_transport::TRANSPORTS
        .lock()
        .remove(&(dir_race.path().to_path_buf(), core_race.state.host.clone()));
    tr_race.clear();
    ep_race_cli.shut(Close::restarting()).await;
    ep_race_h1.shut(Close::restarting()).await;
    super::iroh_transport::TRANSPORTS.lock().remove(&(
        dir_mh_off.path().to_path_buf(),
        core_mh_off.state.host.clone(),
    ));
    tr_mh.clear();
    ep_mh_cli.shut(Close::restarting()).await;
    ep_mh_h1.shut(Close::restarting()).await;
    // Local share `op=members`: excludes `local_only` threads, caps `delegate` to `read`, AND
    // reports ancestry-only descendants of a `Write` Thread share as `read` (matching `auth.rs`)!
    let w_loc = core_cap40
        .state
        .store
        .lock()
        .create_warp("Local Members Warp")?;
    let t_loc_pub = create_thread(&core_cap40, "Public Member")?;
    let t_loc_sec = create_thread(&core_cap40, "Secret Member")?;
    let t_wr_root = create_thread(&core_cap40, "Write Root")?;
    let t_wr_desc = create_thread(&core_cap40, "Write Descendant")?;
    {
        let st = core_cap40.state.store.lock();
        let mut mp = st.thread(&t_loc_pub)?;
        mp.warp = Some(w_loc.id.clone());
        mp.delegate = true;
        st.save_thread(&mp)?;
        let mut ms = st.thread(&t_loc_sec)?;
        ms.warp = Some(w_loc.id.clone());
        ms.flags.insert(super::LOCAL_ONLY_FLAG.into());
        st.save_thread(&ms)?;
        let mut md = st.thread(&t_wr_desc)?;
        md.parent = Some(t_wr_root.clone());
        st.save_thread(&md)?;
    }
    let (loc_share, loc_thread_share) = {
        let mut db = TeamSharingDb::open(dir_cap40.path(), &core_cap40.state.host)?;
        let s1 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Warp,
            target_id: w_loc.id.clone(),
            host_ids: vec![core_cap40.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "cap40@example.com".into(),
            }],
        })?;
        let s2 = db.upsert_share(UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: t_wr_root.clone(),
            host_ids: vec![core_cap40.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "cap40@example.com".into(),
            }],
        })?;
        (s1, s2)
    };
    let loc_m = super::tool::execute_tool(
        &core_cap40,
        &caller_cap40,
        json!({"op": "members", "id": loc_share.id}),
    )
    .await?;
    assert_eq!(loc_m["external"], false);
    let loc_threads = loc_m["threads"].as_array().unwrap();
    assert_eq!(loc_threads.len(), 1);
    assert_eq!(loc_threads[0]["id"], t_loc_pub);
    assert_eq!(loc_threads[0]["permission"], "read");
    let loc_tm = super::tool::execute_tool(
        &core_cap40,
        &caller_cap40,
        json!({"op": "members", "id": loc_thread_share.id}),
    )
    .await?;
    let loc_t_arr = loc_tm["threads"].as_array().unwrap();
    assert_eq!(loc_t_arr.len(), 2);
    let perm_of = |tid: &str| {
        loc_t_arr.iter().find(|x| x["id"] == tid).unwrap()["permission"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(perm_of(&t_wr_root), "write");
    assert_eq!(
        perm_of(&t_wr_desc),
        "read",
        "ancestry-only descendant of a writable Thread share must report read-only"
    );
    tr.clear();
    ep_cli.shut(Close::restarting()).await;
    ep_srv.shut(Close::restarting()).await;
    Ok(())
}

#[tokio::test]
async fn hosted_outbox_reply_rechecks_owner_session_and_freshness_mid_flush() -> Result<()> {
    struct ScopedOwnerDir {
        root: std::path::PathBuf,
        owner: Arc<parking_lot::Mutex<Option<String>>>,
    }
    impl super::TeamDirectory for ScopedOwnerDir {
        fn id(&self) -> &'static str {
            "scoped-outbox-owner-test"
        }
        fn is_available(&self, c: &crate::app::Core) -> bool {
            c.state.root == self.root && self.owner.lock().is_some()
        }
        fn owner_subject(&self, c: &crate::app::Core) -> Option<Option<String>> {
            (c.state.root == self.root).then(|| self.owner.lock().clone())
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }
    struct ScopedOwnerMod(Arc<ScopedOwnerDir>);
    impl crate::modules::ExtensionModule for ScopedOwnerMod {
        fn id(&self) -> &'static str {
            "scoped-outbox-owner-test"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }

    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let owner = Arc::new(parking_lot::Mutex::new(Some("sub-a".to_owned())));
    let dir_impl = Arc::new(ScopedOwnerDir {
        root: tmp.path().to_path_buf(),
        owner: owner.clone(),
    });
    let _ = crate::modules::register(Arc::new(ScopedOwnerMod(dir_impl)));

    let tid = create_thread(&core, "Outbox Owner Recheck")?;
    let now = chrono::Utc::now().timestamp_millis();
    let _ = super::apply_directory_reconciliation_for_owner(
        &core,
        Some("sub-a"),
        5,
        &[super::DirectorySnapshotShare {
            id: "srv-out-5".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: Vec::new(),
            permission: SharePermission::Write,
            writes_paused: false,
            version: 5,
            created_at_ms: now,
            updated_at_ms: now,
        }],
        &[],
    )
    .await?;

    let peer_ep = SecretKey::generate().public().to_string();
    let caller = super::iroh_transport::ReplyCaller {
        email: Some("bob@acme.example".into()),
        company_domain: Some("acme.example".into()),
        verified_org: true,
    };
    let outbox_msg = super::iroh_transport::OutboxPayload {
        local_id: String::new(),
        ext_id: String::new(),
        share_id: "srv-out-5".into(),
        thread_id: tid.clone(),
        caller: caller.clone(),
        payload: serde_json::Value::Null,
    };
    // 1. Matching owner & fresh policy -> authorized (`Ok(true)`).
    assert!(
        super::iroh_transport::reply_still_authorized_async(&core, &peer_ep, &outbox_msg, None)
            .await?
    );
    // 2. Mid-flush switch to Account B -> fails closed with transient Err!
    *owner.lock() = Some("sub-b".into());
    assert!(
        super::iroh_transport::reply_still_authorized_async(&core, &peer_ep, &outbox_msg, None)
            .await
            .is_err()
    );
    // 3. Session revoked / signed out (`Some(None)`) -> fails closed with transient Err!
    *owner.lock() = None;
    assert!(
        super::iroh_transport::reply_still_authorized_async(&core, &peer_ep, &outbox_msg, None)
            .await
            .is_err()
    );
    // 4. Owner restored, but cached policy expired (> HOSTED_POLICY_FRESHNESS_MS) -> transient Err!
    *owner.lock() = Some("sub-a".into());
    let stale_ms = now - super::HOSTED_POLICY_FRESHNESS_MS - 60_000;
    TeamSharingDb::open(tmp.path(), &core.state.host)?.exec_batch_for_test(&format!(
        "INSERT INTO team_meta(key,value) VALUES('directory_last_sync_ms','{stale_ms}') \
         ON CONFLICT(key) DO UPDATE SET value=excluded.value;"
    ))?;
    assert!(
        super::iroh_transport::reply_still_authorized_async(&core, &peer_ep, &outbox_msg, None)
            .await
            .is_err()
    );
    // Zero-oracle while stale: unadmitted caller gets `PeerNotAdmitted`, NOT `SharingOff`!
    let outsider = super::ExternalCallerIdentity::hosted_staff(
        "peer-eve",
        "eve@other.example",
        "other.example",
        Some("acme.example"),
    );
    {
        let db = TeamSharingDb::open_if_exists_read_only(tmp.path())?.unwrap();
        let st = core.state.reader.lock();
        let cfg = core.state.config.lock().team_sharing;
        assert_eq!(
            super::evaluate_share_access(
                &st,
                &db,
                &cfg,
                super::ShareAccessRequest {
                    caller: &outsider,
                    share_id: "srv-out-5",
                    target_thread_id: &tid,
                    mode: super::ExternalAccessMode::Read,
                    min_share_set_version: None,
                },
            )?
            .unwrap_err(),
            super::AuthDenyReason::PeerNotAdmitted
        );
        // `list_grants_for_caller` must also withhold stale hosted Warp shares!
        drop(st);
        let warp_id = core.state.store.lock().create_warp("Stale Warp")?.id;
        drop(db);
        TeamSharingDb::open(tmp.path(), &core.state.host)?.upsert_share(
            super::UpsertShareInput {
                id: Some("srv-warp-stale".into()),
                target_kind: ShareTargetKind::Warp,
                target_id: warp_id,
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                permission: SharePermission::Read,
                writes_paused: false,
                acl: Vec::new(),
            },
        )?;
        let staff_bob = super::ExternalCallerIdentity::hosted_staff(
            "peer-bob",
            "bob@acme.example",
            "acme.example",
            Some("acme.example"),
        );
        assert_eq!(
            super::ExternalTeamAuthContext::default()
                .list_warp_threads(&core, &staff_bob, "srv-warp-stale", None)?
                .unwrap_err(),
            super::AuthDenyReason::SharingOff,
            "stale hosted Warp share must fail closed"
        );
        // Missing `directory_last_sync_ms` when owner is bound must fail closed even at applied_version == 0!
        TeamSharingDb::open(tmp.path(), &core.state.host)?.exec_batch_for_test(
            "DELETE FROM team_meta WHERE key IN ('directory_last_sync_ms','applied_version');",
        )?;
        assert!(
            TeamSharingDb::open_if_exists_read_only(tmp.path())?
                .unwrap()
                .directory_policy_freshness_error()?
                .is_some()
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn periodic_reconcile_fake_clock_refresh_revocation_fair_flush_backoff_and_pruning()
-> Result<()> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct FakeDirState {
        root: std::path::PathBuf,
        available: AtomicBool,
        fail_sync: AtomicBool,
        sync_calls: AtomicUsize,
        sync_notify: tokio::sync::Notify,
        next_snapshot: parking_lot::Mutex<(
            i64,
            Vec<super::DirectorySnapshotShare>,
            Vec<super::DirectorySnapshotRevocation>,
        )>,
        fail_targets: parking_lot::Mutex<std::collections::HashSet<String>>,
        acked_targets: parking_lot::Mutex<Vec<String>>,
        attempted_targets: parking_lot::Mutex<Vec<String>>,
        seen_relays: parking_lot::Mutex<Vec<Vec<String>>>,
        avail_checks: parking_lot::Mutex<std::collections::HashMap<std::path::PathBuf, usize>>,
        avail_tx: tokio::sync::watch::Sender<u64>,
    }
    struct ScopedFakeClockDir(Arc<FakeDirState>);
    impl super::TeamDirectory for ScopedFakeClockDir {
        fn id(&self) -> &'static str {
            "scoped-fake-clock-reconcile-test"
        }
        fn is_available(&self, c: &crate::app::Core) -> bool {
            let ok = c.state.root == self.0.root && self.0.available.load(Ordering::SeqCst);
            *self
                .0
                .avail_checks
                .lock()
                .entry(c.state.root.clone())
                .or_insert(0) += 1;
            self.0.avail_tx.send_modify(|n| *n = n.wrapping_add(1));
            ok
        }
        fn owner_subject(&self, c: &crate::app::Core) -> Option<Option<String>> {
            (c.state.root == self.0.root).then(|| {
                self.0
                    .available
                    .load(Ordering::SeqCst)
                    .then(|| "sub-a".into())
            })
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn sync_share_mutation<'a>(
            &'a self,
            c: &'a crate::app::Core,
            op: super::DirectoryShareMutation,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<super::DirectoryMutationAck>>>
        {
            let st = self.0.clone();
            Box::pin(async move {
                if c.state.root != st.root {
                    return Ok(None);
                }
                let tid = match &op {
                    super::DirectoryShareMutation::Upsert { share, .. } => share.target_id.clone(),
                    super::DirectoryShareMutation::Pause { share_id, .. }
                    | super::DirectoryShareMutation::Revoke { share_id } => share_id.clone(),
                };
                st.attempted_targets.lock().push(tid.clone());
                if st.fail_targets.lock().contains(&tid) {
                    anyhow::bail!("simulated persistent mutation failure for {tid}");
                }
                st.acked_targets.lock().push(tid.clone());
                Ok(Some(super::DirectoryMutationAck {
                    share_id: Some(format!("srv-{tid}")),
                    version: Some(99),
                    revoked_version: None,
                }))
            })
        }
        fn sync_now<'a>(
            &'a self,
            c: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<super::DirectorySyncStatus>> {
            let st = self.0.clone();
            Box::pin(async move {
                if c.state.root != st.root {
                    return Ok(super::DirectorySyncStatus {
                        id: "scoped-fake-clock-reconcile-test".into(),
                        label: "test".into(),
                        enabled: false,
                        available: false,
                        ..Default::default()
                    });
                }
                st.seen_relays.lock().push(super::current_team_relays());
                if st.fail_sync.load(Ordering::SeqCst) {
                    st.sync_calls.fetch_add(1, Ordering::SeqCst);
                    st.sync_notify.notify_waiters();
                    anyhow::bail!("simulated coordinator outage");
                }
                let (ver, shares, revs) = st.next_snapshot.lock().clone();
                let _ = super::apply_directory_reconciliation_for_owner(
                    c,
                    Some("sub-a"),
                    ver,
                    &shares,
                    &revs,
                )
                .await?;
                st.sync_calls.fetch_add(1, Ordering::SeqCst);
                st.sync_notify.notify_waiters();
                Ok(super::DirectorySyncStatus {
                    id: "scoped-fake-clock-reconcile-test".into(),
                    label: "test".into(),
                    enabled: true,
                    available: true,
                    last_sync_ms: Some(chrono::Utc::now().timestamp_millis()),
                    share_set_version: ver,
                    applied_version: ver,
                    ..Default::default()
                })
            })
        }
    }
    struct ScopedFakeClockMod(Arc<ScopedFakeClockDir>);
    impl crate::modules::ExtensionModule for ScopedFakeClockMod {
        fn id(&self) -> &'static str {
            "scoped-fake-clock-reconcile-test"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }

    struct ResetEndpointOnDrop;
    impl Drop for ResetEndpointOnDrop {
        fn drop(&mut self) {
            crate::phone_endpoint::reset_for_test();
        }
    }
    let _phones_lock = crate::phones::lock_for_test().await;
    crate::phone_endpoint::reset_for_test();
    let _reset_ep = ResetEndpointOnDrop;

    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let tid = create_thread(&core, "Fake Clock Reconcile")?;
    let now = chrono::Utc::now().timestamp_millis();
    let share_v5 = super::DirectorySnapshotShare {
        id: "srv-fc-5".into(),
        target_kind: ShareTargetKind::Thread,
        target_id: tid.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Org,
        emails: Vec::new(),
        permission: SharePermission::Write,
        writes_paused: false,
        version: 5,
        created_at_ms: now,
        updated_at_ms: now,
    };
    let state = Arc::new(FakeDirState {
        root: tmp.path().to_path_buf(),
        available: AtomicBool::new(true),
        fail_sync: AtomicBool::new(false),
        sync_calls: AtomicUsize::new(0),
        sync_notify: tokio::sync::Notify::new(),
        next_snapshot: parking_lot::Mutex::new((5, vec![share_v5], Vec::new())),
        fail_targets: parking_lot::Mutex::new(std::collections::HashSet::new()),
        acked_targets: parking_lot::Mutex::new(Vec::new()),
        attempted_targets: parking_lot::Mutex::new(Vec::new()),
        seen_relays: parking_lot::Mutex::new(Vec::new()),
        avail_checks: parking_lot::Mutex::new(std::collections::HashMap::new()),
        avail_tx: tokio::sync::watch::channel(0_u64).0,
    });
    let _ = crate::modules::register(Arc::new(ScopedFakeClockMod(Arc::new(ScopedFakeClockDir(
        state.clone(),
    )))));

    // Seed initial synced state at v5, then backdate `directory_last_sync_ms` to 14 minutes old.
    let initial_shares = state.next_snapshot.lock().1.clone();
    let _ = super::apply_directory_reconciliation_for_owner(
        &core,
        Some("sub-a"),
        5,
        &initial_shares,
        &[],
    )
    .await?;
    let aged = now - 14 * 60 * 1_000;
    TeamSharingDb::open(tmp.path(), &core.state.host)?.exec_batch_for_test(&format!(
        "INSERT INTO team_meta(key,value) VALUES('directory_last_sync_ms','{aged}') \
         ON CONFLICT(key) DO UPDATE SET value=excluded.value;"
    ))?;

    let mut done_rx = super::subscribe_directory_reconcile_done(tmp.path());
    let wait_syncs = |target: usize| {
        let st = state.clone();
        async move {
            while st.sync_calls.load(Ordering::SeqCst) < target {
                st.sync_notify.notified().await;
            }
        }
    };

    // 1. 14-minute-old policy startup refreshes IMMEDIATELY while endpoint is not yet Ready
    //    (relays = []), then endpoint becoming Ready with relay hints immediately triggers a
    //    registration refresh WITHOUT waiting for the 5-minute periodic interval!
    super::sync_directory_reconcile_worker(&core);
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        state.seen_relays.lock().last(),
        Some(&Vec::<String>::new()),
        "pre-Ready startup reconcile observes empty relay hints"
    );
    assert!(
        TeamSharingDb::open_if_exists_read_only(tmp.path())?
            .unwrap()
            .directory_last_sync_ms()?
            > aged,
        "14m-old policy must refresh immediately on worker startup"
    );
    let mut last_team_relays = Vec::new();
    let _ = crate::phone_endpoint::test_publish_team_ready_relays(
        &core,
        true,
        &["https://relay-a.example/"],
        &mut last_team_relays,
    );
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        state.seen_relays.lock().last(),
        Some(&vec!["https://relay-a.example/".to_owned()]),
        "endpoint becoming Ready with relay hints must wake registration refresh immediately"
    );
    // Re-publishing identical relays must NOT wake a redundant reconcile; changed relays MUST wake.
    let _ = crate::phone_endpoint::test_publish_team_ready_relays(
        &core,
        true,
        &["https://relay-a.example/"],
        &mut last_team_relays,
    );
    tokio::task::yield_now().await;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), 2);
    let _ = crate::phone_endpoint::test_publish_team_ready_relays(
        &core,
        true,
        &["https://relay-b.example/"],
        &mut last_team_relays,
    );
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        state.seen_relays.lock().last(),
        Some(&vec!["https://relay-b.example/".to_owned()])
    );

    // 2. Periodic 5m tick pulls remote revocation automatically with NO manual sync!
    *state.next_snapshot.lock() = (
        6,
        Vec::new(),
        vec![super::DirectorySnapshotRevocation {
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            revoked_version: 6,
            revoked_at_ms: now + 1_000,
        }],
    );
    tokio::time::advance(super::DIRECTORY_RECONCILE_INTERVAL + std::time::Duration::from_secs(1))
        .await;
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), 4);
    let staff = super::ExternalCallerIdentity::hosted_staff(
        "peer-bob",
        "bob@acme.example",
        "acme.example",
        Some("acme.example"),
    );
    {
        let db = TeamSharingDb::open_if_exists_read_only(tmp.path())?.unwrap();
        let st = core.state.reader.lock();
        let cfg = core.state.config.lock().team_sharing;
        assert!(
            super::evaluate_share_access(
                &st,
                &db,
                &cfg,
                super::ShareAccessRequest {
                    caller: &staff,
                    share_id: "srv-fc-5",
                    target_thread_id: &tid,
                    mode: super::ExternalAccessMode::Read,
                    min_share_set_version: None,
                },
            )?
            .is_err(),
            "remote revocation must take effect automatically without manual sync"
        );
    }

    // 3. Fair rotating bounded flush + partial-ack trailing sync + 20s lock-contention budget:
    //    Insert 10 pending local shares: first 8 ALWAYS fail, last 2 SUCCEED!
    //    Cursor must stay at 0 across the 4 earlier empty ticks (no drift!), so:
    //    - Tick A attempts EXACTLY t-fair-00..07 (8 failing targets), acks 0, NO trailing sync;
    //    - Tick B rotates past t-fair-00..07 to t-fair-08 & t-fair-09, acks both, and runs
    //      trailing sync_now despite partial errors!
    {
        let mut db = TeamSharingDb::open(tmp.path(), &core.state.host)?
            .with_hosted_owner(Some(Some("sub-a".into())));
        let mut fail = state.fail_targets.lock();
        for i in 0..10 {
            let stid = format!("t-fair-{i:02}");
            if i < 8 {
                fail.insert(stid.clone());
            }
            let _ = db.upsert_share(super::UpsertShareInput {
                id: Some(format!("local-fair-{i:02}")),
                target_kind: ShareTargetKind::Thread,
                target_id: stid,
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                permission: SharePermission::Read,
                writes_paused: false,
                acl: Vec::new(),
            })?;
        }
    }
    state.attempted_targets.lock().clear();
    state.acked_targets.lock().clear();
    let before_fair = state.sync_calls.load(Ordering::SeqCst);
    // Tick A (+5m): sync_now runs first, flush tries ONLY t-fair-00..07 (all fail -> 0 acked).
    tokio::time::advance(super::DIRECTORY_RECONCILE_INTERVAL + std::time::Duration::from_secs(1))
        .await;
    done_rx.changed().await?;
    assert_eq!(
        state.sync_calls.load(Ordering::SeqCst),
        before_fair + 1,
        "Tick A must run snapshot sync only (no trailing sync when 0 targets acked)"
    );
    {
        let attempted = state.attempted_targets.lock();
        let expected: Vec<String> = (0..8).map(|i| format!("t-fair-{i:02}")).collect();
        assert_eq!(
            *attempted, expected,
            "Tick A must start at cursor 0 (no empty-tick drift) and cap at 8 targets"
        );
        assert!(
            state.acked_targets.lock().is_empty(),
            "Tick A must not reach t-fair-08/09 yet"
        );
    }
    // Tick B (+5m): rotating cursor reaches t-fair-08 & t-fair-09, acks both, and triggers
    // trailing sync_now despite partial errors on the remaining failing targets!
    tokio::time::advance(super::DIRECTORY_RECONCILE_INTERVAL + std::time::Duration::from_secs(1))
        .await;
    done_rx.changed().await?;
    assert_eq!(
        state.sync_calls.load(Ordering::SeqCst),
        before_fair + 3,
        "Tick B must run snapshot sync + trailing sync after partial acks"
    );
    {
        let acked = state.acked_targets.lock();
        assert!(
            acked.iter().any(|t| t == "t-fair-08") && acked.iter().any(|t| t == "t-fair-09"),
            "rotating cursor must reach later healthy targets past 8 persistently failing ones: {acked:?}"
        );
    }

    // Target-lock contention: keep `_held` on `t-fair-00` LOCKED across BOTH Tick 1 (20s flush
    // timeout) AND Tick 2 (+5m) so removing `tokio::time::timeout` would hang this test!
    let held_lock =
        super::rpcs::test_directory_target_lock(&core, ShareTargetKind::Thread, "t-fair-00");
    let _held = held_lock.lock().await;
    let before_lock_tick = state.sync_calls.load(Ordering::SeqCst);
    tokio::time::advance(super::DIRECTORY_RECONCILE_INTERVAL + std::time::Duration::from_secs(1))
        .await;
    wait_syncs(before_lock_tick + 1).await;
    // Advance 25s while `_held` stays locked: 20s flush budget must break out cleanly and finish Tick 1.
    tokio::time::advance(std::time::Duration::from_secs(25)).await;
    done_rx.changed().await?;
    // Advance another 5m+1s while `_held` is STILL locked: Tick 2's snapshot sync MUST still run!
    tokio::time::advance(super::DIRECTORY_RECONCILE_INTERVAL + std::time::Duration::from_secs(1))
        .await;
    wait_syncs(before_lock_tick + 2).await;
    tokio::time::advance(std::time::Duration::from_secs(25)).await;
    done_rx.changed().await?;
    drop(_held);
    // Clean up local pending shares so outage test observes pure `sync_now` backoff.
    TeamSharingDb::open(tmp.path(), &core.state.host)?.exec_batch_for_test(
        "DELETE FROM team_shares WHERE id LIKE 'local-fair-%'; \
         DELETE FROM directory_share_versions WHERE target_id LIKE 't-fair-%';",
    )?;

    // 4. Server outage: exact 10s -> 20s -> 40s exponential backoff, AND concurrent
    //    `request_directory_reconcile` while down MUST NOT bypass backoff!
    state.fail_sync.store(true, Ordering::SeqCst);
    let base_calls = state.sync_calls.load(Ordering::SeqCst);
    tokio::time::advance(super::DIRECTORY_RECONCILE_INTERVAL + std::time::Duration::from_secs(1))
        .await;
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), base_calls + 1);
    // Nudge wake while in outage backoff; advancing 9s (< 10s) must NOT retry!
    super::rpcs::test_request_directory_reconcile(&core);
    tokio::time::advance(std::time::Duration::from_secs(9)).await;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), base_calls + 1);
    // +2s (total 11s > 10s) -> attempt #2 (doubles backoff to 20s)!
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), base_calls + 2);
    // Advancing 19s (< 20s) must NOT retry!
    tokio::time::advance(std::time::Duration::from_secs(19)).await;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), base_calls + 2);
    // +2s (total 21s > 20s) -> attempt #3!
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), base_calls + 3);

    // 5. Availability drop -> unrelated recheck stays parked -> immediate wake on recovery,
    //    disable -> re-enable, and Core drop (both while available and while parked unavailable)!
    let avail_count = |root: &std::path::Path| -> usize {
        state.avail_checks.lock().get(root).copied().unwrap_or(0)
    };
    let wait_avail = |root: std::path::PathBuf, target: usize| {
        let st = state.clone();
        async move {
            let mut rx = st.avail_tx.subscribe();
            while st.avail_checks.lock().get(&root).copied().unwrap_or(0) < target {
                let _ = rx.changed().await;
            }
        }
    };
    let wait_parked = |weak: std::sync::Weak<crate::app::State>| async move {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while weak.strong_count() > 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "parked unavailable worker retained strong Core reference (count={})",
                weak.strong_count()
            );
            std::thread::yield_now();
            tokio::task::yield_now().await;
        }
    };
    let weak_core = Arc::downgrade(&core.state);
    state.fail_sync.store(false, Ordering::SeqCst);
    // Let one healthy tick finish so backoff clears before testing availability parking.
    tokio::time::advance(std::time::Duration::from_secs(41)).await;
    done_rx.changed().await?;
    let checks_before_park = avail_count(tmp.path());
    state.available.store(false, Ordering::SeqCst);
    super::sync_directory_reconcile_worker(&core);
    wait_avail(tmp.path().to_path_buf(), checks_before_park + 1).await;
    wait_parked(weak_core.clone()).await;
    // Trigger an unrelated recheck while still unavailable (with fresh <5m cache); wait for
    // the inline recheck to complete and drop Core back to parked, then prove 20m triggers ZERO probes!
    super::sync_directory_reconcile_worker(&core);
    wait_avail(tmp.path().to_path_buf(), checks_before_park + 2).await;
    wait_parked(weak_core.clone()).await;
    let checks_after_recheck = avail_count(tmp.path());
    let after_unavail = state.sync_calls.load(Ordering::SeqCst);
    tokio::time::advance(std::time::Duration::from_secs(20 * 60)).await;
    assert_eq!(
        avail_count(tmp.path()),
        checks_after_recheck,
        "unrelated recheck while parked must not arm a timer-driven probe"
    );
    assert_eq!(
        state.sync_calls.load(Ordering::SeqCst),
        after_unavail,
        "unavailable directory must stay parked with zero syncs"
    );
    // Recover availability with fresh <5m cache + immediate wake -> must reconcile at zero
    // virtual-clock elapsed (proving Tokio did NOT auto-advance past a 5m sleep)!
    state.available.store(true, Ordering::SeqCst);
    let before_wake = tokio::time::Instant::now();
    super::rpcs::test_request_directory_reconcile(&core);
    done_rx.changed().await?;
    assert_eq!(
        before_wake.elapsed(),
        std::time::Duration::ZERO,
        "immediate wake while parked must reconcile with zero wait (no 5m sleep)"
    );
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), after_unavail + 1);

    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = false;
    super::sync_directory_reconcile_worker(&core);
    let after_disable = state.sync_calls.load(Ordering::SeqCst);
    tokio::time::advance(std::time::Duration::from_secs(20 * 60)).await;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), after_disable);

    // Re-enable -> restarts worker cleanly!
    TeamSharingDb::open(tmp.path(), &core.state.host)?.exec_batch_for_test(&format!(
        "INSERT INTO team_meta(key,value) VALUES('directory_last_sync_ms','{aged}') \
         ON CONFLICT(key) DO UPDATE SET value=excluded.value;"
    ))?;
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    super::sync_directory_reconcile_worker(&core);
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), after_disable + 1);

    // Drop Core while available, then trigger stale-handle pruning via a second Core (verifies
    // closed stop channel terminates the dropped worker cleanly with zero busy spin!).
    // Construct the separate-dir Cores before `drop(core)` to satisfy `reopen_tests`'s static
    // drop-then-open guard (`core_unavail`'s worker still starts only after `core` is dropped).
    let tmp2 = tempfile::tempdir()?;
    let core2 = core_at(tmp2.path())?;
    let tmp_unavail = tempfile::tempdir()?;
    let core_unavail = core_at(tmp_unavail.path())?;
    let before_drop = state.sync_calls.load(Ordering::SeqCst);
    drop(core);
    assert_eq!(weak_core.strong_count(), 0);
    super::sync_directory_reconcile_worker(&core2);
    tokio::time::advance(std::time::Duration::from_secs(20 * 60)).await;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), before_drop);

    // Drop a Core while its worker is parked on `avail.is_empty()` (with zero other timers armed):
    // wait for `is_available` to run and the worker to park (`strong_count == 1`), then drop
    // `Core` and confirm `strong_count == 0` immediately and stale-handle pruning reaps it!
    {
        core_unavail
            .state
            .config
            .lock()
            .team_sharing
            .hosted_directory_enabled = true;
        let weak_unavail = Arc::downgrade(&core_unavail.state);
        // `ScopedFakeClockDir::is_available` returns false for `tmp_unavail` -> worker parks!
        super::sync_directory_reconcile_worker(&core_unavail);
        wait_avail(tmp_unavail.path().to_path_buf(), 1).await;
        wait_parked(weak_unavail.clone()).await;
        drop(core_unavail);
        assert_eq!(
            weak_unavail.strong_count(),
            0,
            "parked unavailable worker must release strong Core reference before parking"
        );
        super::sync_directory_reconcile_worker(&core2);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn host_clear_offline_erasure_rollback_fence_both_ways_and_sharing_enabled_gate() -> Result<()>
{
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    struct ClearDirState {
        root: std::path::PathBuf,
        fail_clear: AtomicBool,
        clear_calls: parking_lot::Mutex<Vec<(String, i64)>>,
        sync_calls: AtomicUsize,
        avail_checks: AtomicUsize,
    }
    struct ScopedClearDir(Arc<ClearDirState>);
    impl super::TeamDirectory for ScopedClearDir {
        fn id(&self) -> &'static str {
            "scoped-host-clear-test"
        }
        fn is_available(&self, c: &crate::app::Core) -> bool {
            if c.state.root != self.0.root {
                return false;
            }
            self.0.avail_checks.fetch_add(1, Ordering::SeqCst);
            true
        }
        fn owner_subject(&self, c: &crate::app::Core) -> Option<Option<String>> {
            (c.state.root == self.0.root).then(|| Some("sub-a".into()))
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn clear_host<'a>(
            &'a self,
            c: &'a crate::app::Core,
            host_id: &'a str,
            clear_seq: i64,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<super::HostClearOutcome>>>
        {
            let st = self.0.clone();
            let host_id = host_id.to_owned();
            Box::pin(async move {
                if c.state.root != st.root {
                    return Ok(None);
                }
                st.clear_calls.lock().push((host_id, clear_seq));
                if st.fail_clear.load(Ordering::SeqCst) {
                    anyhow::bail!("simulated offline coordinator during host clear");
                }
                Ok(Some(super::HostClearOutcome {
                    applied_seq: clear_seq,
                    server_clear_seq: clear_seq,
                    already_applied: false,
                }))
            })
        }
        fn sync_now<'a>(
            &'a self,
            c: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<super::DirectorySyncStatus>> {
            let st = self.0.clone();
            Box::pin(async move {
                if c.state.root != st.root {
                    return Ok(super::DirectorySyncStatus::default());
                }
                st.sync_calls.fetch_add(1, Ordering::SeqCst);
                let _ =
                    super::apply_directory_reconciliation_for_owner(c, Some("sub-a"), 10, &[], &[])
                        .await?;
                Ok(super::DirectorySyncStatus {
                    id: "scoped-host-clear-test".into(),
                    label: "test".into(),
                    enabled: true,
                    available: true,
                    last_sync_ms: Some(chrono::Utc::now().timestamp_millis()),
                    share_set_version: 10,
                    applied_version: 10,
                    ..Default::default()
                })
            })
        }
    }
    struct ScopedClearMod(Arc<ScopedClearDir>);
    impl crate::modules::ExtensionModule for ScopedClearMod {
        fn id(&self) -> &'static str {
            "scoped-host-clear-test"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }

    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    let state = Arc::new(ClearDirState {
        root: tmp.path().to_path_buf(),
        fail_clear: AtomicBool::new(true),
        clear_calls: parking_lot::Mutex::new(Vec::new()),
        sync_calls: AtomicUsize::new(0),
        avail_checks: AtomicUsize::new(0),
    });
    let _ = crate::modules::register(Arc::new(ScopedClearMod(Arc::new(ScopedClearDir(
        state.clone(),
    )))));

    // 1. Carry-forward #1: `directory_worker_wanted_in_memory` MUST gate on `sharing_enabled()`
    //    (shared daemon or `iroh_enabled = Some(false)` prevents starting/resurrecting worker).
    {
        let mut cfg = core.state.config.lock();
        cfg.team_sharing.hosted_directory_enabled = true;
        cfg.shared_daemon.enabled = true;
    }
    super::sync_directory_reconcile_worker(&core);
    tokio::time::advance(std::time::Duration::from_secs(20 * 60)).await;
    assert_eq!(
        state.avail_checks.load(Ordering::SeqCst),
        0,
        "shared daemon must never spawn background directory reconcile worker"
    );
    {
        let mut cfg = core.state.config.lock();
        cfg.shared_daemon.enabled = false;
        cfg.team_sharing.iroh_enabled = Some(false);
    }
    super::sync_directory_reconcile_worker(&core);
    tokio::time::advance(std::time::Duration::from_secs(20 * 60)).await;
    assert_eq!(
        state.avail_checks.load(Ordering::SeqCst),
        0,
        "iroh_enabled=false must never spawn background directory reconcile worker"
    );
    core.state.config.lock().team_sharing.iroh_enabled = None;

    // 2. Seed hosted share + owner binding (`user_version == 2`, pre-3b-2c-3b compatible).
    let tid = create_thread(&core, "Offline Clear Thread")?;
    let now = chrono::Utc::now().timestamp_millis();
    let share_v5 = super::DirectorySnapshotShare {
        id: "srv-clr-5".into(),
        target_kind: ShareTargetKind::Thread,
        target_id: tid.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Org,
        emails: Vec::new(),
        permission: SharePermission::Write,
        writes_paused: false,
        version: 5,
        created_at_ms: now,
        updated_at_ms: now,
    };
    let _ = super::apply_directory_reconciliation_for_owner(
        &core,
        Some("sub-a"),
        5,
        std::slice::from_ref(&share_v5),
        &[],
    )
    .await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(tmp.path())?.unwrap();
        assert_eq!(db.schema_version()?, super::db::SCHEMA_VERSION);
        assert!(db.pending_host_clear()?.is_none());
    }
    // Rollback gate direction A (unarmed): simulated pre-3b-2c-3b binary (max_ver = 2) opens cleanly.
    assert!(
        TeamSharingDb::open_if_exists_with_max_schema(
            tmp.path(),
            false,
            super::db::SCHEMA_VERSION
        )?
        .is_some(),
        "unarmed steady-state DB (v2) must remain readable/writable by pre-3b-2c-3b binaries"
    );

    // 3. Offline `on_clear_local_history(root, true)` succeeds IMMEDIATELY with zero network,
    //    raises `threads.sqlite` `user_version = 8` DURABLY BEFORE committing `pending_host_clear_seq`
    //    to `team-sharing.sqlite` (even after `local_history` installs a fresh v2 `threads.sqlite`),
    //    wipes local shares, arms `pending_host_clear = (host, 1)`, and preserves BOTH rollback
    //    fences (`team-sharing.sqlite` `user_version = 3` for pre-3b-2c-3b AND `threads.sqlite`
    //    `user_version = 8` for pre-team-sharing rollback target `daeeaeb268d`).
    let threads_uv = |root: &std::path::Path| -> Result<i64> {
        let c = crate::store::connect(
            root.join("threads.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            None,
        )?;
        Ok(c.query_row("PRAGMA user_version", [], |r| r.get(0))?)
    };
    // Simulate `local_history::clean_up` having just installed a fresh v2 `threads.sqlite`:
    // the test hook verifies `threads.sqlite` is ALREADY raised to v8 BEFORE sidecar commit!
    {
        let c = crate::store::connect(
            tmp.path().join("threads.sqlite"),
            rusqlite::OpenFlags::default(),
            None,
        )?;
        c.execute_batch(
            "DELETE FROM maintenance WHERE task='team_shares_active'; PRAGMA user_version=2;",
        )?;
    }
    assert_eq!(threads_uv(tmp.path())?, 2);
    let hook_saw_v8 = Arc::new(AtomicBool::new(false));
    {
        let root_hook = tmp.path().to_path_buf();
        let saw = hook_saw_v8.clone();
        super::rpcs::TEST_HOOKS.lock().push((
            "before_history_clear_sidecar_commit",
            root_hook.to_string_lossy().into_owned(),
            Box::new(move || {
                let c = crate::store::connect(
                    root_hook.join("threads.sqlite"),
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                    None,
                )
                .unwrap();
                let uv: i64 = c
                    .query_row("PRAGMA user_version", [], |r| r.get(0))
                    .unwrap();
                assert_eq!(
                    uv, 8,
                    "threads.sqlite fence MUST be durably raised to v8 BEFORE committing pending clear"
                );
                let sidecar = TeamSharingDb::open_if_exists_read_only(&root_hook)
                    .unwrap()
                    .unwrap();
                assert!(sidecar.pending_host_clear().unwrap().is_none());
                saw.store(true, Ordering::SeqCst);
            }),
        ));
    }
    // An unrelated data folder clearing history in the same process must neither trigger
    // nor consume this test's scoped hook.
    let other_tmp = tempfile::tempdir()?;
    let other_core = core_at(other_tmp.path())?;
    TeamSharingDb::open(other_tmp.path(), &other_core.state.host)?;
    super::on_clear_local_history(other_tmp.path(), true)?;
    assert!(
        !hook_saw_v8.load(Ordering::SeqCst),
        "hook must not fire for a different data folder"
    );
    super::on_clear_local_history(tmp.path(), true)?;
    assert!(
        hook_saw_v8.load(Ordering::SeqCst),
        "fence-before-commit hook must have fired before sidecar commit"
    );
    assert_eq!(
        threads_uv(tmp.path())?,
        8,
        "threads.sqlite user_version=8 fence must remain armed while host clear is pending (blocks daeeaeb268d)"
    );
    {
        let db = TeamSharingDb::open_if_exists_read_only(tmp.path())?.unwrap();
        assert!(db.list_shares()?.is_empty());
        assert_eq!(db.pending_host_clear()?, Some((core.state.host.clone(), 1)));
        assert!(db.pending_host_clear_error()?.is_some());
        assert!(db.directory_policy_freshness_error()?.is_some());
        assert_eq!(
            db.schema_version()?,
            super::db::HOST_CLEAR_FENCE_SCHEMA_VERSION
        );
        let blk = db
            .directory_owner_block_reason(Some("sub-b"))?
            .expect("Account B must be blocked while Account A clear is pending");
        assert!(
            blk.contains("full reset"),
            "pending-clear account-switch copy must direct to original account or full reset: {blk}"
        );
    }
    // Rollback gate direction B (armed): simulated pre-3b-2c-3b binary (max_ver = 2) MUST fail closed!
    let ro_err =
        TeamSharingDb::open_if_exists_with_max_schema(tmp.path(), true, super::db::SCHEMA_VERSION)
            .err()
            .expect("pre-3b-2c-3b RO open must refuse fenced v3 DB");
    assert!(
        ro_err
            .to_string()
            .contains("Unsupported team-sharing DB v3")
    );
    let rw_err =
        TeamSharingDb::open_if_exists_with_max_schema(tmp.path(), false, super::db::SCHEMA_VERSION)
            .err()
            .expect("pre-3b-2c-3b RW open must refuse fenced v3 DB");
    assert!(
        rw_err
            .to_string()
            .contains("Unsupported team-sharing DB v3")
    );

    // Fail-closed while pending: Org share creation & snapshot reconciliation refused;
    // pure local `Peers` sharing keeps working unaffected!
    let hosted_err = super::rpcs::upsert_live(
        &core,
        None,
        super::UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: Vec::new(),
        },
        None,
    )
    .await
    .expect_err("new hosted share must fail closed while host clear is pending");
    assert!(hosted_err.to_string().contains("clearing this computer"));
    let snap_err =
        super::apply_directory_reconciliation_for_owner(&core, Some("sub-a"), 6, &[share_v5], &[])
            .await
            .err()
            .expect("remote snapshot must fail closed while host clear is pending");
    assert!(snap_err.to_string().contains("clearing this computer"));

    // 4. Fake-clock offline -> online recovery (ZERO real sleeps!):
    //    While offline (`fail_clear = true`), worker attempts Phase 0 immediately (`initial_wait=0`),
    //    enters exponential backoff (`10s -> 20s`), and NEVER runs Phase 1 `sync_now`.
    let mut done_rx = super::subscribe_directory_reconcile_done(tmp.path());
    let _ = done_rx.borrow_and_update();
    super::sync_directory_reconcile_worker(&core);
    done_rx.changed().await?;
    assert_eq!(state.clear_calls.lock().len(), 1);
    assert_eq!(state.clear_calls.lock()[0], (core.state.host.clone(), 1));
    assert_eq!(
        state.sync_calls.load(Ordering::SeqCst),
        0,
        "sync_now must never run while pending host clear failed"
    );
    // Second failed tick at 10s advances backoff to 20s; 15s is not enough, 21s fires recovery!
    tokio::time::advance(std::time::Duration::from_secs(11)).await;
    done_rx.changed().await?;
    assert_eq!(state.clear_calls.lock().len(), 2);
    state.fail_clear.store(false, Ordering::SeqCst);
    tokio::time::advance(std::time::Duration::from_secs(15)).await;
    assert_eq!(
        state.clear_calls.lock().len(),
        2,
        "20s backoff must hold past 15s"
    );
    tokio::time::advance(std::time::Duration::from_secs(6)).await;
    done_rx.changed().await?;
    assert_eq!(state.clear_calls.lock().len(), 3);
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), 1);
    {
        let db = TeamSharingDb::open_if_exists_read_only(tmp.path())?.unwrap();
        assert!(db.pending_host_clear()?.is_none());
        assert_eq!(db.schema_version()?, super::db::SCHEMA_VERSION);
    }
    assert_eq!(
        threads_uv(tmp.path())?,
        2,
        "threads.sqlite user_version must lower back to 2 once pending host clear is acknowledged"
    );
    // Rollback gate direction A (after ack): pre-3b-2c-3b binary (max_ver = 2) opens cleanly again!
    assert!(
        TeamSharingDb::open_if_exists_with_max_schema(
            tmp.path(),
            false,
            super::db::SCHEMA_VERSION
        )?
        .is_some(),
        "once pending host clear is acknowledged, DB lowers back to v2 for rollback safety"
    );

    // 5. Concurrent second clear while first clear is in flight: `ack_host_clear(2, 2)` MUST NOT
    //    wipe a newer `pending_host_clear_seq = 3` or lower `user_version = 3`!
    super::stop_directory_reconcile_workers_for_root(tmp.path());
    super::on_clear_local_history(tmp.path(), true)?; // seq = 2
    super::on_clear_local_history(tmp.path(), true)?; // seq = 3
    {
        let mut db = TeamSharingDb::open(tmp.path(), &core.state.host)?;
        assert_eq!(db.pending_host_clear()?, Some((core.state.host.clone(), 3)));
        assert!(!db.ack_host_clear(2, 2)?, "stale ack must be ignored");
        assert_eq!(db.pending_host_clear()?, Some((core.state.host.clone(), 3)));
        assert_eq!(
            db.schema_version()?,
            super::db::HOST_CLEAR_FENCE_SCHEMA_VERSION
        );
        assert!(db.ack_host_clear(3, 3)?);
        assert!(db.pending_host_clear()?.is_none());
        assert_eq!(db.schema_version()?, super::db::SCHEMA_VERSION);
    }

    // 6. Best-effort `clear_hosted_directory_for_reset` (`Scope::Everything`):
    //    fences new mutations AND drains active per-target upload locks BEFORE calling `clear_host`,
    //    and offline failure logs a warning without panicking or blocking!
    let _ =
        super::apply_directory_reconciliation_for_owner(&core, Some("sub-a"), 11, &[], &[]).await?;
    let before_reset = state.clear_calls.lock().len();
    let in_flight_lock =
        super::rpcs::test_directory_target_lock(&core, ShareTargetKind::Thread, &tid);
    let in_flight_guard = in_flight_lock.lock().await;
    let core_reset = core.clone();
    let reset_task = tokio::spawn(async move {
        super::clear_hosted_directory_for_reset(&core_reset).await;
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        state.clear_calls.lock().len(),
        before_reset,
        "full reset clear must drain in-flight target upload locks before calling clear_host"
    );
    let fenced_err = super::rpcs::upsert_live(
        &core,
        None,
        super::UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: Vec::new(),
        },
        None,
    )
    .await
    .expect_err("new share publications must be refused while full-reset fence is held");
    assert!(fenced_err.to_string().contains("clearing local history"));
    drop(in_flight_guard);
    reset_task.await?;
    assert_eq!(state.clear_calls.lock().len(), before_reset + 1);
    assert_eq!(
        state.clear_calls.lock().last(),
        Some(&(core.state.host.clone(), 4))
    );
    state.fail_clear.store(true, Ordering::SeqCst);
    super::clear_hosted_directory_for_reset(&core).await; // must not panic or block

    Ok(())
}

#[tokio::test]
async fn hosted_history_delete_marker_honored_on_start_blocks_daeeaeb268d_rollback_and_keeps_oss_unchanged()
-> Result<()> {
    let threads_uv = |root: &std::path::Path| -> Result<i64> {
        let c = crate::store::connect(
            root.join("threads.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            None,
        )?;
        Ok(c.query_row("PRAGMA user_version", [], |r| r.get(0))?)
    };

    // 1. Hosted store (`directory_owner = sub-a`): `local_history::ask` writes
    //    `local-history.delete-hosted.json` (NOT `delete-local-history.json`), stamps v8 before
    //    swap inside `build`, honors `delete-hosted.json` on start without stalling, and cleans up.
    let tmp = tempfile::tempdir()?;
    let archive = tempfile::tempdir()?;
    let host_id = {
        let core = core_at(tmp.path())?;
        let tid = create_thread(&core, "Hosted Marker Thread")?;
        let now = chrono::Utc::now().timestamp_millis();
        let sh = super::DirectorySnapshotShare {
            id: "srv-mk-1".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: tid,
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            emails: Vec::new(),
            permission: SharePermission::Read,
            writes_paused: false,
            version: 3,
            created_at_ms: now,
            updated_at_ms: now,
        };
        let _ =
            super::apply_directory_reconciliation_for_owner(&core, Some("sub-a"), 3, &[sh], &[])
                .await?;
        core.state.host.clone()
    };

    let id1 = uuid::Uuid::new_v4().to_string();
    crate::local_history::ask(tmp.path(), &id1)?;
    assert!(
        tmp.path()
            .join(crate::local_history::HOSTED_HISTORY_MARKER)
            .exists(),
        "hosted history clear must write local-history.delete-hosted.json"
    );
    assert!(
        !tmp.path().join(crate::local_history::MARKER).exists(),
        "hosted history clear must NOT write legacy delete-local-history.json"
    );
    assert!(crate::local_history::requested(tmp.path()));
    assert_eq!(threads_uv(tmp.path())?, 8);

    // Run start `prepare`: swaps in staged `threads.sqlite` which MUST already carry v8 BEFORE finish!
    let pending = crate::local_history::prepare(tmp.path(), archive.path(), None)?
        .expect("this build must honor local-history.delete-hosted.json on start");
    assert_eq!(
        threads_uv(tmp.path())?,
        8,
        "staged threads.sqlite must already be stamped at user_version=8 before swap"
    );
    {
        let mut store = crate::store::Store::open(tmp.path())?;
        assert!(!pending.finish(&mut store)?);
    }
    assert!(!crate::local_history::requested(tmp.path()));
    assert!(
        !tmp.path()
            .join(crate::local_history::HOSTED_HISTORY_MARKER)
            .exists()
    );
    assert_eq!(threads_uv(tmp.path())?, 8);
    {
        let db = TeamSharingDb::open_if_exists_read_only(tmp.path())?.unwrap();
        assert_eq!(db.pending_host_clear()?, Some((host_id.clone(), 1)));
        assert_eq!(
            db.schema_version()?,
            super::db::HOST_CLEAR_FENCE_SCHEMA_VERSION
        );
        // Finding #2: store moves must see pending host clear as a blocking entry so
        // moving the store offline cannot retire the source and strand the clear!
        let blockers = db.blocking_move_entries()?;
        assert!(
            blockers
                .iter()
                .any(|b| b.contains("pending hosted team host clear")),
            "blocking_move_entries must include pending host clear: {blockers:?}"
        );
    }

    // 2. Rollback to `daeeaeb268d` with `local-history.delete-hosted.json` present,
    //    INCLUDING a crash right inside `Phase::Moved` (between `move_aside` and swap):
    //    - `root/threads.sqlite` MUST stay present at `v8` across the entire swap!
    //    - `daeeaeb268d` (`2..=7`) ignores `delete-hosted.json`, opens `threads.sqlite`, and fails closed!
    let id2 = uuid::Uuid::new_v4().to_string();
    crate::local_history::ask(tmp.path(), &id2)?;
    assert!(
        tmp.path()
            .join(crate::local_history::HOSTED_HISTORY_MARKER)
            .exists()
    );
    crate::local_history::FAIL_AFTER_WRITE
        .lock()
        .push((id2.clone(), "moved"));
    assert!(
        crate::local_history::prepare(tmp.path(), archive.path(), None).is_err(),
        "injected crash right after move_aside must halt in Phase::Moved before swap"
    );
    assert!(
        tmp.path().join("threads.sqlite").exists(),
        "live threads.sqlite must stay continuously present during Phase::Moved swap"
    );
    // Simulate `daeeaeb268d` startup right at the Phase::Moved crash point:
    // its `local_history::prepare` checks ONLY `full-reset.json` and `delete-local-history.json`...
    let daeeaeb268d_saw_marker = tmp.path().join(crate::local_history::RESET_MARKER).exists()
        || tmp.path().join(crate::local_history::MARKER).exists();
    assert!(
        !daeeaeb268d_saw_marker,
        "daeeaeb268d prepare must ignore local-history.delete-hosted.json"
    );
    // ...reaches `Store::open` (whose max supported schema version on `daeeaeb268d` was `2..=7`),
    // and FAILS CLOSED on `threads.sqlite` `user_version = 8` without touching `team-sharing.sqlite`!
    let daeeaeb268d_uv = threads_uv(tmp.path())?;
    let daeeaeb268d_open = if daeeaeb268d_uv > 7 {
        Err(anyhow::anyhow!(
            "Unsupported threads.sqlite schema version {daeeaeb268d_uv}"
        ))
    } else {
        Ok(())
    };
    assert!(
        daeeaeb268d_open.is_err(),
        "daeeaeb268d Store::open must fail closed on v8 (> 7) at Phase::Moved crash point (got v{daeeaeb268d_uv})"
    );
    {
        let db = TeamSharingDb::open_if_exists_read_only(tmp.path())?.unwrap();
        assert_eq!(
            db.pending_host_clear()?,
            Some((host_id.clone(), 1)),
            "pending host clear must remain intact after daeeaeb268d rollback refusal"
        );
    }
    // Upgrading back to this build honors `local-history.delete-hosted.json` from Phase::Moved without stalling!
    let pending2 = crate::local_history::prepare(tmp.path(), archive.path(), None)?
        .expect("this build must finish local-history.delete-hosted.json after Phase::Moved crash");
    assert_eq!(threads_uv(tmp.path())?, 8);
    {
        let mut store = crate::store::Store::open(tmp.path())?;
        assert!(!pending2.finish(&mut store)?);
    }
    assert!(!crate::local_history::requested(tmp.path()));
    {
        let mut db = TeamSharingDb::open(tmp.path(), &host_id)?;
        assert_eq!(db.pending_host_clear()?, Some((host_id.clone(), 2)));
        // Once acknowledged, blocking_move_entries clears cleanly!
        assert!(db.ack_host_clear(2, 2)?);
        assert!(db.blocking_move_entries()?.is_empty());
    }

    // 2b. Finding #1 & #4: 0-active-share hosted store (`threads.sqlite` starting at `user_version = 2`):
    //     - Recording `local-history.delete-hosted.json` raises `v8`.
    //     - `sync_share_fence` / `sync_active_shares_fence_at` keep `v8` while `delete-hosted.json` is pending.
    //     - `blocking_move_state(root)` blocks store moves in the pre-`finish` window.
    //     - Busy WAL checkpoint (outside reader holding a read snapshot) fails `prepare` recoverably with
    //       a plain message, leaving zero half-state; closing the reader lets the next `prepare` succeed.
    //     - `FAIL_PHASE_WRITE` on `"moved"` + simulated `daeeaeb268d` `store-boot-state` write + roll-forward
    //       recovers cleanly via `put_back` with zero `aside/threads.sqlite` multi-GiB copy!
    //     - `RESET_MARKER` beside `HOSTED_HISTORY_MARKER` overrides `hosted_history_delete_pending`.
    {
        let tmp_zero = tempfile::tempdir()?;
        let archive_zero = tempfile::tempdir()?;
        let core_zero = core_at(tmp_zero.path())?;
        let _ =
            super::apply_directory_reconciliation_for_owner(&core_zero, Some("sub-a"), 4, &[], &[])
                .await?;
        assert_eq!(
            threads_uv(tmp_zero.path())?,
            2,
            "0-active-share hosted store starts at user_version = 2"
        );
        let id_zero = uuid::Uuid::new_v4().to_string();
        crate::local_history::ask(tmp_zero.path(), &id_zero)?;
        assert!(
            tmp_zero
                .path()
                .join(crate::local_history::HOSTED_HISTORY_MARKER)
                .exists()
        );
        assert_eq!(threads_uv(tmp_zero.path())?, 8);
        super::rpcs::sync_share_fence(&core_zero)?;
        super::sync_active_shares_fence_at(tmp_zero.path())?;
        assert_eq!(
            threads_uv(tmp_zero.path())?,
            8,
            "sync_share_fence and sync_active_shares_fence_at must keep v8 while delete-hosted.json is pending"
        );
        // Pre-finish `blocking_move_state(root)` blocks store moves while `delete-hosted.json` is pending!
        let pre_finish_blockers = super::blocking_move_state(tmp_zero.path())?;
        assert!(
            pre_finish_blockers
                .iter()
                .any(|b| b.contains("pending hosted local-history deletion")),
            "blocking_move_state must block pre-finish hosted delete: {pre_finish_blockers:?}"
        );
        drop(core_zero);

        // Busy checkpoint test (Captain RP #1): hold an outside SQLite read snapshot so
        // `PRAGMA wal_checkpoint(TRUNCATE)` returns `busy = 1`!
        let outside_reader = rusqlite::Connection::open_with_flags(
            tmp_zero.path().join("threads.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        outside_reader.execute_batch("BEGIN DEFERRED; SELECT count(*) FROM sqlite_master;")?;
        let busy_res = crate::local_history::prepare(tmp_zero.path(), archive_zero.path(), None)?;
        assert!(
            busy_res.is_none(),
            "busy checkpoint must fail recoverably (Ok(None)) instead of stopping startup"
        );
        let busy_status = crate::local_history::status(tmp_zero.path())?;
        assert_eq!(busy_status["state"], "failed", "{busy_status}");
        assert!(
            busy_status["failure"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("Another process is reading River Pilot's database"),
            "busy checkpoint must surface plain error message: {busy_status}"
        );
        assert!(
            !tmp_zero.path().join("history-deleted").exists(),
            "busy checkpoint must leave zero half-state (aside must not be created)"
        );
        assert!(tmp_zero.path().join("threads.sqlite").exists());
        drop(outside_reader);

        // Pre-`Phase::Moved` crash + `daeeaeb268d` `store-boot-state` write + roll-forward (Captain RP #3):
        fs_err::write(
            tmp_zero.path().join(crate::store::BOOT_STATE_FILE),
            "orig-boot",
        )?;
        crate::local_history::FAIL_PHASE_WRITE
            .lock()
            .push((id_zero.clone(), "moved"));
        assert!(
            crate::local_history::prepare(tmp_zero.path(), archive_zero.path(), None).is_err(),
            "injected crash before Phase::Moved write must abort prepare"
        );
        let aside_dir = tmp_zero.path().join("history-deleted").join(&id_zero);
        assert!(
            !aside_dir.join("threads.sqlite").exists(),
            "keep_live_db move_aside must NOT copy multi-GiB threads.sqlite into aside"
        );
        assert!(
            !aside_dir.join(crate::store::BOOT_STATE_FILE).exists(),
            "keep_live_db move_aside must leave store-boot-state beside live DB"
        );
        assert_eq!(threads_uv(tmp_zero.path())?, 8);
        // Simulate `daeeaeb268d` starting: writes `store-boot-state` before failing closed on v8 > 7!
        fs_err::write(
            tmp_zero.path().join(crate::store::BOOT_STATE_FILE),
            "daeeaeb268d-boot",
        )?;
        assert!(threads_uv(tmp_zero.path())? > 7);
        // Roll forward back to this build: `put_back` succeeds cleanly (zero `is in both places` brick!),
        // moves stale `store-boot-state` aside in `Phase::Moved`, swaps v8 DB, and completes!
        let recovered = crate::local_history::prepare(tmp_zero.path(), archive_zero.path(), None)?
            .expect("roll-forward must recover cleanly through put_back after daeeaeb268d start");
        assert!(
            !tmp_zero.path().join(crate::store::BOOT_STATE_FILE).exists(),
            "stale store-boot-state from daeeaeb268d must be cleared before swapped DB opens"
        );
        assert_eq!(threads_uv(tmp_zero.path())?, 8);
        {
            let mut st = crate::store::Store::open(tmp_zero.path())?;
            assert!(!recovered.finish(&mut st)?);
        }
        assert!(!crate::local_history::requested(tmp_zero.path()));

        // `RESET_MARKER` beside `HOSTED_HISTORY_MARKER` overrides `hosted_history_delete_pending`:
        let tmp_rst = tempfile::tempdir()?;
        {
            let c_rst = core_at(tmp_rst.path())?;
            let _ =
                super::apply_directory_reconciliation_for_owner(&c_rst, Some("sub-a"), 5, &[], &[])
                    .await?;
        }
        let id_h = uuid::Uuid::new_v4().to_string();
        crate::local_history::ask(tmp_rst.path(), &id_h)?;
        assert!(crate::local_history::hosted_history_delete_pending(
            tmp_rst.path()
        ));
        fs_err::write(
            tmp_rst.path().join(crate::local_history::RESET_MARKER),
            "{}",
        )?;
        assert!(!crate::local_history::hosted_history_delete_pending(
            tmp_rst.path()
        ));
        super::sync_active_shares_fence_at(tmp_rst.path())?;
        assert_eq!(threads_uv(tmp_rst.path())?, 2);
    }

    // 2c. Fix #5: Legacy `delete-local-history.json` on a hosted store is durably migrated to
    //     `local-history.delete-hosted.json` and fenced at v8 in BOTH `Requested` and `Moved` phases!
    for phase in ["requested", "moved"] {
        let tmp_leg = tempfile::tempdir()?;
        let archive_leg = tempfile::tempdir()?;
        {
            let core_leg = core_at(tmp_leg.path())?;
            let _ = super::apply_directory_reconciliation_for_owner(
                &core_leg,
                Some("sub-a"),
                6,
                &[],
                &[],
            )
            .await?;
        }
        let leg_id = uuid::Uuid::new_v4().to_string();
        if phase == "moved" {
            // Simulate an older binary that built a v2 staged DB and moved files aside before upgrade!
            let staged_dir = tmp_leg.path().join("history-new").join(&leg_id);
            fs_err::create_dir_all(&staged_dir)?;
            let st_v2 = crate::store::Store::open(&staged_dir)?;
            st_v2
                .conn
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE;")?;
            drop(st_v2);
            assert_eq!(threads_uv(&staged_dir)?, 2);
            fs_err::remove_file(tmp_leg.path().join("threads.sqlite"))?;
        }
        let leg_marker = serde_json::json!({
            "id": leg_id,
            "requestedAt": "2026-12-23T00:00:00Z",
            "phase": phase,
            "scope": "history"
        });
        fs_err::write(
            tmp_leg.path().join(crate::local_history::MARKER),
            leg_marker.to_string(),
        )?;
        let pending_leg = crate::local_history::prepare(tmp_leg.path(), archive_leg.path(), None)?
            .expect("legacy hosted marker must migrate and finish cleanly");
        assert!(
            !tmp_leg.path().join(crate::local_history::MARKER).exists(),
            "legacy delete-local-history.json must be removed after migration ({phase})"
        );
        assert!(
            tmp_leg
                .path()
                .join(crate::local_history::HOSTED_HISTORY_MARKER)
                .exists(),
            "migrated hosted marker must live in local-history.delete-hosted.json ({phase})"
        );
        assert_eq!(
            threads_uv(tmp_leg.path())?,
            8,
            "swapped DB from legacy hosted marker ({phase}) must carry v8 fence"
        );
        {
            let mut st = crate::store::Store::open(tmp_leg.path())?;
            assert!(!pending_leg.finish(&mut st)?);
        }
        assert!(!crate::local_history::requested(tmp_leg.path()));
    }

    // 3. Pure OSS store (no hosted state): keeps writing `delete-local-history.json`, unchanged!
    let tmp_oss = tempfile::tempdir()?;
    let archive_oss = tempfile::tempdir()?;
    {
        let core_oss = core_at(tmp_oss.path())?;
        let _ = create_thread(&core_oss, "Pure OSS Marker Thread")?;
    }
    let id3 = uuid::Uuid::new_v4().to_string();
    crate::local_history::ask(tmp_oss.path(), &id3)?;
    assert!(
        tmp_oss.path().join(crate::local_history::MARKER).exists(),
        "pure OSS history clear must keep writing delete-local-history.json"
    );
    assert!(
        !tmp_oss
            .path()
            .join(crate::local_history::HOSTED_HISTORY_MARKER)
            .exists(),
        "pure OSS history clear must NOT write local-history.delete-hosted.json"
    );
    let pending_oss = crate::local_history::prepare(tmp_oss.path(), archive_oss.path(), None)?
        .expect("OSS delete-local-history.json must run");
    {
        let mut store = crate::store::Store::open(tmp_oss.path())?;
        assert!(!pending_oss.finish(&mut store)?);
    }
    assert!(!crate::local_history::requested(tmp_oss.path()));
    assert_eq!(threads_uv(tmp_oss.path())?, 2);
    Ok(())
}

#[tokio::test]
async fn multi_host_members_preserves_route_hosts_and_failover() -> Result<()> {
    let dir_h1 = tempfile::tempdir()?;
    let dir_h2 = tempfile::tempdir()?;
    let dir_bob = tempfile::tempdir()?;
    let core_h1 = core_at(dir_h1.path())?;
    let core_h2 = core_at(dir_h2.path())?;
    let core_bob = core_at(dir_bob.path())?;
    for c in [&core_h1, &core_h2, &core_bob] {
        c.state.config.lock().team_sharing.hosted_directory_enabled = true;
    }

    let (enc, kid, jwks) = test_ed25519_jwks_and_signer();
    let roots = vec![
        dir_h1.path().to_path_buf(),
        dir_h2.path().to_path_buf(),
        dir_bob.path().to_path_buf(),
    ];

    struct MultiHost1bDir {
        roots: Vec<std::path::PathBuf>,
        enc: Arc<jsonwebtoken::EncodingKey>,
        kid: String,
        jwks: serde_json::Value,
        hosts: parking_lot::Mutex<Vec<super::DirectoryHost>>,
        shares: parking_lot::Mutex<Vec<super::DirectoryShare>>,
    }
    impl super::TeamDirectory for MultiHost1bDir {
        fn id(&self) -> &'static str {
            "mock-multihost-1b"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            self.roots.contains(&core.state.root)
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            let out = self.shares.lock().clone();
            Box::pin(async move { Ok(out) })
        }
        fn resolve_owner_hosts<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: &'a str,
            host_filter: Option<&'a str>,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryHost>>> {
            let out: Vec<_> = self
                .hosts
                .lock()
                .iter()
                .filter(|h| host_filter.is_none_or(|f| h.host_id == f))
                .cloned()
                .collect();
            Box::pin(async move { Ok(out) })
        }
        fn mint_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            ep: super::EndpointId,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<String>>> {
            let tok = sign_test_attest(
                &self.enc,
                &self.kid,
                "river-pilot-team-attest+jwt",
                "https://directory.example/team",
                "river-pilot-team-v1",
                "bob@example.com",
                "example.com",
                &ep.to_string(),
                chrono::Utc::now().timestamp() + 600,
                None,
            );
            Box::pin(async move { Ok(Some(tok)) })
        }
        fn verify_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            remote: super::EndpointId,
            token: &'a str,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<super::VerifiedAttestation>>>
        {
            let res = super::verify_team_attest_jwt(
                token,
                &self.jwks,
                &["https://directory.example/team"],
                &remote.to_string(),
                Some("example.com"),
                chrono::Utc::now().timestamp(),
            )
            .ok();
            Box::pin(async move { Ok(res) })
        }
    }
    struct MultiHost1bMod(Arc<MultiHost1bDir>);
    impl crate::modules::ExtensionModule for MultiHost1bMod {
        fn id(&self) -> &'static str {
            "mock-multihost-1b-mod"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }

    let mdir = Arc::new(MultiHost1bDir {
        roots,
        enc: Arc::new(enc),
        kid,
        jwks,
        hosts: parking_lot::Mutex::new(Vec::new()),
        shares: parking_lot::Mutex::new(Vec::new()),
    });
    let _ = crate::modules::register(Arc::new(MultiHost1bMod(mdir.clone())));

    let key_h1 = crate::iroh_key::load_or_create(dir_h1.path(), &core_h1.state.host)?;
    let key_h2 = crate::iroh_key::load_or_create(dir_h2.path(), &core_h2.state.host)?;
    let key_bob = crate::iroh_key::load_or_create(dir_bob.path(), &core_bob.state.host)?;
    let ep_h1 = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_h1.bytes()))
            .protocol(TeamProtocol::for_core(&core_h1)),
    )
    .await?;
    let ep_h2 = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_h2.bytes()))
            .protocol(TeamProtocol::for_core(&core_h2)),
    )
    .await?;
    let ep_bob = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_bob.bytes()))
            .protocol(TeamProtocol::for_core(&core_bob)),
    )
    .await?;

    let create_thread_with_id =
        |core: &crate::app::Core, id: &str, title: &str, last_used: &str| -> Result<()> {
            let ws_dir = core.state.root.join("worktrees").join(id);
            std::fs::create_dir_all(&ws_dir)?;
            let ws = crate::model::Workspace {
                cwd: ws_dir.to_string_lossy().into_owned(),
                repository: None,
                branch: None,
                head: None,
                dirty: false,
                remote: None,
                observed_at: "2026-12-26T00:00:00Z".into(),
            };
            let mut st = core.state.store.lock();
            let mut th = st.create(id, title, ws)?;
            th.last_used_at = last_used.into();
            th.queue_paused = true;
            st.save_thread(&th)?;
            Ok(())
        };

    // Multi-host thread share: identical thread ID on both h1 & h2!
    let t_shared = uuid::Uuid::new_v4().to_string();
    create_thread_with_id(
        &core_h1,
        &t_shared,
        "Shared Root Thread H1",
        "2026-12-26T01:00:00Z",
    )?;
    create_thread_with_id(
        &core_h2,
        &t_shared,
        "Shared Root Thread H2",
        "2026-12-26T02:00:00Z",
    )?;

    // Multi-host warp share: identical warp ID on both h1 & h2, with `t_warp_both` on BOTH hosts,
    // `t_warp_h1_only` only on h1, and `t_warp_h2_only` only on h2!
    let shared_warp = core_h1
        .state
        .store
        .lock()
        .create_warp("Multi-Host 1B Warp")?;
    let shared_wid = shared_warp.id.clone();
    core_h2.state.store.lock().save_warp(&shared_warp)?;
    let t_warp_both = uuid::Uuid::new_v4().to_string();
    let t_warp_h1_only = uuid::Uuid::new_v4().to_string();
    let t_warp_h2_only = uuid::Uuid::new_v4().to_string();
    create_thread_with_id(
        &core_h1,
        &t_warp_both,
        "Warp Both Older H1",
        "2026-12-26T01:00:00Z",
    )?;
    create_thread_with_id(
        &core_h2,
        &t_warp_both,
        "Warp Both Fresher H2",
        "2026-12-26T03:00:00Z",
    )?;
    create_thread_with_id(
        &core_h1,
        &t_warp_h1_only,
        "Warp H1 Only",
        "2026-12-26T01:00:00Z",
    )?;
    create_thread_with_id(
        &core_h2,
        &t_warp_h2_only,
        "Warp H2 Only",
        "2026-12-26T01:00:00Z",
    )?;
    for (c, tid) in [
        (&core_h1, &t_warp_both),
        (&core_h2, &t_warp_both),
        (&core_h1, &t_warp_h1_only),
        (&core_h2, &t_warp_h2_only),
    ] {
        let st = c.state.store.lock();
        let mut th = st.thread(tid)?;
        th.warp = Some(shared_wid.clone());
        st.save_thread(&th)?;
    }

    let host_pair = vec![core_h1.state.host.clone(), core_h2.state.host.clone()];
    let expected_pair = super::encode_route_hosts(&host_pair);
    let share_thread_id = "mh-1b-thread-share".to_owned();
    let share_warp_id = "mh-1b-warp-share".to_owned();

    for (c, root) in [(&core_h1, dir_h1.path()), (&core_h2, dir_h2.path())] {
        let mut db = TeamSharingDb::open(root, &c.state.host)?;
        db.upsert_share(UpsertShareInput {
            id: Some(share_thread_id.clone()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_shared.clone(),
            host_ids: host_pair.clone(),
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
        db.upsert_share(UpsertShareInput {
            id: Some(share_warp_id.clone()),
            target_kind: ShareTargetKind::Warp,
            target_id: shared_wid.clone(),
            host_ids: host_pair.clone(),
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
        db.set_applied_version(2)?;
    }

    let now_ms = chrono::Utc::now().timestamp_millis();
    let host_h1 = super::DirectoryHost {
        host_id: core_h1.state.host.clone(),
        host_name: "host-1".into(),
        endpoint_id: ep_h1.id().to_string(),
        relays: vec![],
        addrs: vec![ep_addr_str(&ep_h1)],
        applied_version: 2,
        last_seen_at_ms: now_ms,
    };
    let host_h2 = super::DirectoryHost {
        host_id: core_h2.state.host.clone(),
        host_name: "host-2".into(),
        endpoint_id: ep_h2.id().to_string(),
        relays: vec![],
        addrs: vec![ep_addr_str(&ep_h2)],
        applied_version: 2,
        last_seen_at_ms: now_ms,
    };
    *mdir.hosts.lock() = vec![host_h1.clone(), host_h2.clone()];
    *mdir.shares.lock() = vec![
        super::DirectoryShare {
            share_id: share_thread_id.clone(),
            owner_id: "owner-1b".into(),
            target_kind: ShareTargetKind::Thread,
            target_id: t_shared.clone(),
            title: "Shared Root Thread".into(),
            summary: None,
            audience_kind: Some(AudienceKind::Org),
            host_ids: host_pair.clone(),
            permission: SharePermission::Write,
            version: 1,
        },
        super::DirectoryShare {
            share_id: share_warp_id.clone(),
            owner_id: "owner-1b".into(),
            target_kind: ShareTargetKind::Warp,
            target_id: shared_wid.clone(),
            title: "Multi-Host 1B Warp".into(),
            summary: None,
            audience_kind: Some(AudienceKind::Org),
            host_ids: host_pair.clone(),
            permission: SharePermission::Write,
            version: 2,
        },
    ];

    let d_bob = ep_bob.dialer();
    let tr_bob = test_daemon_transport(&core_bob, Arc::new(move || Some(d_bob.clone())));
    super::iroh_transport::TRANSPORTS.lock().insert(
        (dir_bob.path().to_path_buf(), core_bob.state.host.clone()),
        tr_bob.clone(),
    );
    set_external_transport(Some(core_bob.state.host.clone()), Some(tr_bob.clone()));

    let bob_caller = create_thread(&core_bob, "Bob 1B caller")?;

    // 1. Seed routes via `team_share(op="list")`, then run `team_share(op="members")` on BOTH
    //    the multi-host thread share and the multi-host warp share.
    let _ = super::tool::execute_tool(&core_bob, &bob_caller, json!({"op": "list"})).await?;
    let thread_members = super::tool::execute_tool(
        &core_bob,
        &bob_caller,
        json!({"op": "members", "id": share_thread_id}),
    )
    .await?;
    assert_eq!(thread_members["truncated"], false);
    let warp_members = super::tool::execute_tool(
        &core_bob,
        &bob_caller,
        json!({"op": "members", "id": share_warp_id}),
    )
    .await?;
    assert_eq!(warp_members["truncated"], false);
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir_bob.path())?.unwrap();
        let r_shared = db.active_remote_routes("thread", &t_shared, now_ms)?;
        assert_eq!(
            r_shared.first().expect("shared thread route").host_id,
            expected_pair,
            "multi-host thread share op=members must preserve both hosts in rank order"
        );
        let r_wboth = db.active_remote_routes("thread", &t_warp_both, now_ms)?;
        assert_eq!(
            r_wboth.first().expect("warp both route").host_id,
            expected_pair,
            "multi-host warp member on both hosts must preserve both hosts in rank order"
        );
        let r_wh1 = db.active_remote_routes("thread", &t_warp_h1_only, now_ms)?;
        assert_eq!(
            r_wh1.first().expect("warp h1 route").host_id,
            core_h1.state.host
        );
        let r_wh2 = db.active_remote_routes("thread", &t_warp_h2_only, now_ms)?;
        assert_eq!(
            r_wh2.first().expect("warp h2 route").host_id,
            core_h2.state.host
        );
    }
    assert!(
        warp_members["framedMembers"]
            .as_str()
            .unwrap_or("")
            .contains("Warp Both Fresher H2"),
        "duplicate warp member across hosts must pick freshest metadata: {warp_members}"
    );

    // 2. Subsequent `op="list"` MUST keep multi-host JSON-array member routes intact!
    let _ = super::tool::execute_tool(&core_bob, &bob_caller, json!({"op": "list"})).await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir_bob.path())?.unwrap();
        let r_wboth = db.active_remote_routes("thread", &t_warp_both, now_ms)?;
        assert_eq!(
            r_wboth.first().expect("warp both survives op=list").host_id,
            expected_pair,
            "subsequent op=list must not delete multi-host member route"
        );
    }

    // 3. Partial-offline `op="members"` on BOTH multi-host thread share and multi-host warp share
    //    (only h1 online, h2 absent): MUST preserve full `[h1, h2]` on `root_thread_id` AND on
    //    previously discovered multi-host warp members!
    *mdir.hosts.lock() = vec![host_h1.clone()];
    let partial_members = super::tool::execute_tool(
        &core_bob,
        &bob_caller,
        json!({"op": "members", "id": share_thread_id}),
    )
    .await?;
    assert_eq!(partial_members["truncated"], true);
    let partial_warp_members = super::tool::execute_tool(
        &core_bob,
        &bob_caller,
        json!({"op": "members", "id": share_warp_id}),
    )
    .await?;
    assert_eq!(partial_warp_members["truncated"], true);
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir_bob.path())?.unwrap();
        let r_shared = db.active_remote_routes("thread", &t_shared, now_ms)?;
        assert_eq!(
            r_shared
                .first()
                .expect("root thread survives partial members")
                .host_id,
            expected_pair,
            "partial op=members must never downgrade multi-host root_thread_id to a single host"
        );
        let r_wboth = db.active_remote_routes("thread", &t_warp_both, now_ms)?;
        assert_eq!(
            r_wboth
                .first()
                .expect("warp both survives partial members")
                .host_id,
            expected_pair,
            "partial op=members must preserve cached multi-host route for warp member"
        );
    }
    *mdir.hosts.lock() = vec![host_h1, host_h2];

    // 4. Kill host-1 (`ep_h1`) and verify failover succeeds cleanly on host-2 using the EXACT
    //    routes stored in `remote_routes` after `op="members"`!
    ep_h1
        .close(Close::new(river_pilot_net::CloseCode::CANCELLED, "killed"))
        .await;
    let (route_shared, route_wboth) = {
        let db = TeamSharingDb::open_if_exists_read_only(dir_bob.path())?.unwrap();
        (
            db.active_remote_routes("thread", &t_shared, now_ms)?
                .into_iter()
                .next()
                .expect("cached shared thread route"),
            db.active_remote_routes("thread", &t_warp_both, now_ms)?
                .into_iter()
                .next()
                .expect("cached warp both route"),
        )
    };
    let read_shared = super::ExternalTeamTransport::read_thread(
        &*tr_bob,
        &route_shared,
        ThreadView::Records,
        None,
    )
    .await?;
    assert!(matches!(
        read_shared,
        super::ExternalReadThreadResponse::Records(_)
    ));
    let read_wboth = super::ExternalTeamTransport::read_thread(
        &*tr_bob,
        &route_wboth,
        ThreadView::Records,
        None,
    )
    .await?;
    assert!(matches!(
        read_wboth,
        super::ExternalReadThreadResponse::Records(_)
    ));
    let send_shared = super::ExternalTeamTransport::warp_send(
        &*tr_bob,
        &route_shared,
        &bob_caller,
        "req-1b-failover-thread",
        super::ExternalContextKind::Request,
        "Failover thread share after h1 killed",
    )
    .await?;
    assert_eq!(send_shared["requestId"], "req-1b-failover-thread");
    let send_wboth = super::ExternalTeamTransport::warp_send(
        &*tr_bob,
        &route_wboth,
        &bob_caller,
        "req-1b-failover-warp",
        super::ExternalContextKind::Request,
        "Failover warp share after h1 killed",
    )
    .await?;
    assert_eq!(send_wboth["requestId"], "req-1b-failover-warp");
    {
        let mut db = TeamSharingDb::open(dir_bob.path(), &core_bob.state.host)?;
        db.delete_request_route("req-1b-failover-thread")?;
        db.delete_request_route("req-1b-failover-warp")?;
    }
    super::sync_active_shares_fence_at(dir_bob.path())?;

    // 5. Narrowing host_ids from `[h1, h2]` to `[h2]` prunes `h1` from `t_warp_both` (yielding `h2`,
    //    NOT deleting `t_warp_both`) while deleting `t_warp_h1_only`.
    mdir.shares.lock()[1].host_ids = vec![core_h2.state.host.clone()];
    mdir.shares.lock()[1].version = 3;
    let _ = super::tool::execute_tool(&core_bob, &bob_caller, json!({"op": "list"})).await?;
    {
        let db = TeamSharingDb::open_if_exists_read_only(dir_bob.path())?.unwrap();
        let r_wboth = db.active_remote_routes("thread", &t_warp_both, now_ms)?;
        assert_eq!(
            r_wboth.first().expect("narrowed warp both route").host_id,
            core_h2.state.host,
            "narrowing [h1,h2] -> [h2] must narrow multi-host route to h2 instead of deleting it"
        );
        assert!(
            db.active_remote_routes("thread", &t_warp_h1_only, now_ms)?
                .is_empty(),
            "removed host h1-only route must be pruned"
        );
    }

    ep_h2
        .close(Close::new(river_pilot_net::CloseCode::CANCELLED, "done"))
        .await;
    ep_bob
        .close(Close::new(river_pilot_net::CloseCode::CANCELLED, "done"))
        .await;
    Ok(())
}

#[tokio::test]
async fn peer_attestation_expired_retries_once_without_looping() -> Result<()> {
    let dir_a = tempfile::tempdir()?;
    let dir_b = tempfile::tempdir()?;
    let core_a = core_at(dir_a.path())?;
    let core_b = core_at(dir_b.path())?;
    for c in [&core_a, &core_b] {
        c.state.config.lock().team_sharing.hosted_directory_enabled = true;
    }

    let (enc, kid, jwks) = test_ed25519_jwks_and_signer();
    let roots = vec![dir_a.path().to_path_buf(), dir_b.path().to_path_buf()];

    struct AttestRetryDir {
        roots: Vec<std::path::PathBuf>,
        enc: Arc<jsonwebtoken::EncodingKey>,
        kid: String,
        jwks: serde_json::Value,
        hosts: parking_lot::Mutex<Vec<super::DirectoryHost>>,
        exp_offsets: parking_lot::Mutex<std::collections::VecDeque<i64>>,
        cached_attest: parking_lot::Mutex<Option<String>>,
        last_exp: std::sync::atomic::AtomicI64,
        mint_calls: std::sync::atomic::AtomicUsize,
        coordinator_mints: std::sync::atomic::AtomicUsize,
        invalidate_calls: std::sync::atomic::AtomicUsize,
    }
    impl super::TeamDirectory for AttestRetryDir {
        fn id(&self) -> &'static str {
            "mock-attest-retry-1b"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            self.roots.contains(&core.state.root)
                && core
                    .state
                    .config
                    .lock()
                    .team_sharing
                    .hosted_directory_enabled
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn resolve_owner_hosts<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: &'a str,
            _: Option<&'a str>,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryHost>>> {
            let out = self.hosts.lock().clone();
            Box::pin(async move { Ok(out) })
        }
        fn mint_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            ep: super::EndpointId,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<String>>> {
            self.mint_calls.fetch_add(1, Ordering::SeqCst);
            let mut cache = self.cached_attest.lock();
            if let Some(tok) = cache.clone() {
                return Box::pin(async move { Ok(Some(tok)) });
            }
            self.coordinator_mints.fetch_add(1, Ordering::SeqCst);
            let offset = self.exp_offsets.lock().pop_front().unwrap_or(600);
            let exp = chrono::Utc::now().timestamp() + offset;
            self.last_exp.store(exp, Ordering::SeqCst);
            let tok = sign_test_attest(
                &self.enc,
                &self.kid,
                "river-pilot-team-attest+jwt",
                "https://directory.example/team",
                "river-pilot-team-v1",
                "bob@example.com",
                "example.com",
                &ep.to_string(),
                exp,
                None,
            );
            *cache = Some(tok.clone());
            Box::pin(async move { Ok(Some(tok)) })
        }
        fn invalidate_attestation(&self, _: &crate::app::Core, _: super::EndpointId) {
            self.invalidate_calls.fetch_add(1, Ordering::SeqCst);
            *self.cached_attest.lock() = None;
        }
        fn verify_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            remote: super::EndpointId,
            token: &'a str,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Option<super::VerifiedAttestation>>>
        {
            let res = match super::verify_team_attest_jwt(
                token,
                &self.jwks,
                &["https://directory.example/team"],
                &remote.to_string(),
                Some("example.com"),
                chrono::Utc::now().timestamp(),
            ) {
                Ok(v) => Ok(Some(v)),
                Err(e) if e.chain().any(|c| c.is::<super::TeamAttestationExpired>()) => Err(e),
                Err(_) => Ok(None),
            };
            Box::pin(async move { res })
        }
    }
    struct AttestRetryMod(Arc<AttestRetryDir>);
    impl crate::modules::ExtensionModule for AttestRetryMod {
        fn id(&self) -> &'static str {
            "mock-attest-retry-1b-mod"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }

    let rdir = Arc::new(AttestRetryDir {
        roots,
        enc: Arc::new(enc),
        kid,
        jwks,
        hosts: parking_lot::Mutex::new(Vec::new()),
        exp_offsets: parking_lot::Mutex::new(std::collections::VecDeque::new()),
        cached_attest: parking_lot::Mutex::new(None),
        last_exp: std::sync::atomic::AtomicI64::new(0),
        mint_calls: std::sync::atomic::AtomicUsize::new(0),
        coordinator_mints: std::sync::atomic::AtomicUsize::new(0),
        invalidate_calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let _ = crate::modules::register(Arc::new(AttestRetryMod(rdir.clone())));

    let key_a = crate::iroh_key::load_or_create(dir_a.path(), &core_a.state.host)?;
    let key_b = crate::iroh_key::load_or_create(dir_b.path(), &core_b.state.host)?;
    let ep_a = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_a.bytes()))
            .protocol(TeamProtocol::for_core(&core_a)),
    )
    .await?;
    let ep_b = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_b.bytes()))
            .protocol(TeamProtocol::for_core(&core_b)),
    )
    .await?;

    let t_a = create_thread(&core_a, "Alice Attest Retry Thread")?;
    {
        let st = core_a.state.store.lock();
        let mut th = st.thread(&t_a)?;
        th.queue_paused = true;
        st.save_thread(&th)?;
    }
    let share_id = "attest-retry-share-1".to_owned();
    {
        let mut db = TeamSharingDb::open(dir_a.path(), &core_a.state.host)?;
        db.upsert_share(UpsertShareInput {
            id: Some(share_id.clone()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_a.clone(),
            host_ids: vec![core_a.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![],
        })?;
        db.set_applied_version(1)?;
    }

    let now_ms = chrono::Utc::now().timestamp_millis();
    *rdir.hosts.lock() = vec![super::DirectoryHost {
        host_id: core_a.state.host.clone(),
        host_name: "alice-host".into(),
        endpoint_id: ep_a.id().to_string(),
        relays: vec![],
        addrs: vec![ep_addr_str(&ep_a)],
        applied_version: 1,
        last_seen_at_ms: now_ms,
    }];

    let d_b = ep_b.dialer();
    let tr_b = test_daemon_transport(&core_b, Arc::new(move || Some(d_b.clone())));
    let route = RemoteRoute {
        namespace: "dir:mock-attest-retry-1b".into(),
        root_share_id: share_id.clone(),
        version: 1,
        object_kind: "thread".into(),
        object_id: t_a.clone(),
        owner_id: "alice@example.com".into(),
        host_id: core_a.state.host.clone(),
        expires_at_ms: now_ms + 600_000,
    };

    let reset_attest = |offsets: &[i64]| {
        tr_b.clear();
        rdir.mint_calls.store(0, Ordering::SeqCst);
        rdir.invalidate_calls.store(0, Ordering::SeqCst);
        *rdir.cached_attest.lock() = None;
        *rdir.exp_offsets.lock() = offsets.iter().copied().collect();
    };

    // (1) ReadThread: peer rejects attempt 1 with `attestation_expired`, transport invalidates
    //     cached attestation, re-mints ONCE, and succeeds on attempt 2!
    reset_attest(&[-30, 600]);
    let ok = super::ExternalTeamTransport::read_thread(&*tr_b, &route, ThreadView::Records, None)
        .await?;
    assert!(matches!(ok, super::ExternalReadThreadResponse::Records(_)));
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        rdir.mint_calls.load(Ordering::SeqCst),
        2,
        "read_thread must re-mint exactly once on peer attestation_expired"
    );

    // (2) ReadThread permanent expiry: fails after exactly 1 invalidation + 2 mint attempts (NO loop!).
    reset_attest(&[-30, -30, 600]);
    assert!(
        super::ExternalTeamTransport::read_thread(&*tr_b, &route, ThreadView::Records, None)
            .await
            .is_err()
    );
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        rdir.mint_calls.load(Ordering::SeqCst),
        2,
        "permanent peer attestation_expired must fail after exactly 2 attempts (no loop)"
    );

    // (3) WarpSend: peer rejects Hello with `attestation_expired` once -> invalidates, re-mints ONCE, succeeds!
    let bob_caller = create_thread(&core_b, "Bob Attest Caller")?;
    reset_attest(&[-30, 600]);
    let sent = super::ExternalTeamTransport::warp_send(
        &*tr_b,
        &route,
        &bob_caller,
        "req-attest-retry-1",
        super::ExternalContextKind::Request,
        "Retry once after attestation_expired",
    )
    .await?;
    assert_eq!(sent["requestId"], "req-attest-retry-1");
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.mint_calls.load(Ordering::SeqCst), 2);
    TeamSharingDb::open(dir_b.path(), &core_b.state.host)?
        .delete_request_route("req-attest-retry-1")?;
    super::sync_active_shares_fence_at(dir_b.path())?;

    // (4) WarpSend permanent expiry: fails after exactly 1 invalidation + 2 attempts and leaves zero pending route!
    reset_attest(&[-30, -30, 600]);
    assert!(
        super::ExternalTeamTransport::warp_send(
            &*tr_b,
            &route,
            &bob_caller,
            "req-attest-retry-perm",
            super::ExternalContextKind::Request,
            "Permanent expiry must not loop",
        )
        .await
        .is_err()
    );
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.mint_calls.load(Ordering::SeqCst), 2);
    assert!(
        !TeamSharingDb::open_if_exists_read_only(dir_b.path())?
            .unwrap()
            .has_pending_hosted_request_routes(now_ms)?
    );

    // (5) WarpSend on an already-pooled connection whose attestation expires before `on_rpc`:
    //     warm connection with a 3s token, wait deterministically past its exact `exp`, then send
    //     WarpSend -> peer returns `on_rpc` `attestation_expired`, transport cleans up route,
    //     invalidates + re-mints ONCE, reconnects, and succeeds!
    reset_attest(&[3, 600]);
    let _ = super::ExternalTeamTransport::read_thread(&*tr_b, &route, ThreadView::Records, None)
        .await?;
    assert_eq!(rdir.mint_calls.load(Ordering::SeqCst), 1);
    let wait_exp = rdir.last_exp.load(Ordering::SeqCst);
    while chrono::Utc::now().timestamp() <= wait_exp {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    rdir.mint_calls.store(0, Ordering::SeqCst);
    rdir.invalidate_calls.store(0, Ordering::SeqCst);
    let sent_pooled = super::ExternalTeamTransport::warp_send(
        &*tr_b,
        &route,
        &bob_caller,
        "req-attest-retry-pooled",
        super::ExternalContextKind::Request,
        "Retry once after pooled on_rpc attestation_expired",
    )
    .await?;
    assert_eq!(sent_pooled["requestId"], "req-attest-retry-pooled");
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.mint_calls.load(Ordering::SeqCst), 2);
    TeamSharingDb::open(dir_b.path(), &core_b.state.host)?
        .delete_request_route("req-attest-retry-pooled")?;
    super::sync_active_shares_fence_at(dir_b.path())?;

    // (6) discover_share_members (`ListWarpThreads`): peer rejects with `attestation_expired` once ->
    //     invalidates + re-mints ONCE and succeeds!
    let share_root = RemoteRoute {
        object_kind: "share".into(),
        object_id: share_id.clone(),
        ..route.clone()
    };
    TeamSharingDb::open(dir_b.path(), &core_b.state.host)?
        .upsert_remote_routes_batch(&[share_root.clone(), route.clone()])?;
    reset_attest(&[-30, 600]);
    let disc = tr_b
        .discover_share_members(&share_root, tokio::time::Instant::now() + WAIT)
        .await?;
    assert_eq!(disc.threads.len(), 1);
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.mint_calls.load(Ordering::SeqCst), 2);

    // (7) discover_share_members permanent expiry: fails after exactly 1 invalidation + 2 attempts!
    reset_attest(&[-30, -30, 600]);
    assert!(
        tr_b.discover_share_members(&share_root, tokio::time::Instant::now() + WAIT)
            .await
            .is_err()
    );
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.mint_calls.load(Ordering::SeqCst), 2);

    // (8) discover_share_members expiry + stalled host: responsive host immediately triggers the
    //     single shared refresh and succeeds BEFORE the stalled host consumes the discovery deadline!
    struct StalledMembersProto;
    impl river_pilot_net::Protocol for StalledMembersProto {
        fn alpn(&self) -> &[u8] {
            TEAM_ALPN
        }
        fn knows(&self, _: &river_pilot_net::iroh::PublicKey) -> bool {
            false
        }
        fn serve(
            &self,
            conn: river_pilot_net::Unwelcomed,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>> {
            Box::pin(async move {
                let Ok((mut tx, mut rx)) = conn.accept_stream().await else {
                    return;
                };
                let _: Result<serde_json::Value> = read_frame(&mut rx).await;
                let Ok(w) = conn.welcome("stalled") else {
                    return;
                };
                let _ = write_frame(
                    &mut tx,
                    &TeamResponse::HelloAck {
                        version: TEAM_WIRE_VERSION,
                        host_id: "host-stalled-1b".into(),
                        share_set_version: 1,
                        supports_reply_delivery: true,
                    },
                )
                .await;
                if let Ok((_s, mut r)) = w.connection().accept_bi().await {
                    let _: Result<serde_json::Value> = read_frame(&mut r).await;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            })
        }
    }
    let ep_stalled = Endpoint::bind(
        loopback_options(SecretKey::generate()).protocol(Arc::new(StalledMembersProto)),
    )
    .await?;
    let multi_hosts = vec![core_a.state.host.clone(), "host-stalled-1b".into()];
    rdir.hosts.lock().push(super::DirectoryHost {
        host_id: "host-stalled-1b".into(),
        host_name: "stalled".into(),
        endpoint_id: ep_stalled.id().to_string(),
        relays: vec![],
        addrs: vec![ep_addr_str(&ep_stalled)],
        applied_version: 1,
        last_seen_at_ms: now_ms,
    });
    let share_root_stalled = RemoteRoute {
        host_id: super::encode_route_hosts(&multi_hosts),
        ..share_root.clone()
    };
    TeamSharingDb::open(dir_b.path(), &core_b.state.host)?
        .upsert_remote_routes_batch(std::slice::from_ref(&share_root_stalled))?;
    reset_attest(&[-30, 600]);
    let disc_stalled = tr_b
        .discover_share_members(
            &share_root_stalled,
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await?;
    assert_eq!(
        disc_stalled.threads.len(),
        1,
        "responsive host must refresh and return members even when another host stalls past deadline"
    );
    assert!(disc_stalled.truncated);
    assert!(
        disc_stalled
            .errors
            .iter()
            .any(|e| e.contains("host-stalled-1b")),
        "stalled host timeout must be reported: {:?}",
        disc_stalled.errors
    );
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.mint_calls.load(Ordering::SeqCst), 2);
    ep_stalled
        .close(Close::new(river_pilot_net::CloseCode::CANCELLED, "done"))
        .await;

    // (9) Bounded attestation refreshes during hosted reply outbox flushing:
    //     (a) Persistent expiry across 4 queued replies in one flush + an immediate 2nd flush
    //         invalidates AT MOST ONCE and mints AT MOST TWICE (never once per reply!).
    //     (b) Recoverable expiry invalidates once on reply 1 and immediately delivers reply 2!
    let d_a = ep_a.dialer();
    let tr_a = test_daemon_transport(&core_a, Arc::new(move || Some(d_a.clone())));
    super::iroh_transport::HOSTED_PEER_TEST_ADDRS.lock().insert(
        (dir_a.path().to_path_buf(), ep_b.id()),
        vec![ep_addr_str(&ep_b)],
    );
    let req_uuid = |s: &str| {
        let mut b = [0u8; 16];
        let n = s.len().min(16);
        b[..n].copy_from_slice(&s.as_bytes()[..n]);
        uuid::Uuid::from_bytes(b).to_string()
    };
    let enqueue_hosted_replies = |ids: &[&str]| -> Result<()> {
        let mut db_a = TeamSharingDb::open(dir_a.path(), &core_a.state.host)?;
        let mut db_b = TeamSharingDb::open(dir_b.path(), &core_b.state.host)?;
        for req_id in ids {
            db_b.upsert_request_route_durable(&super::RemoteRequestRoute {
                request_id: (*req_id).to_owned(),
                peer_id: ep_a.id().to_string(),
                caller_thread_id: bob_caller.clone(),
                share_id: share_id.clone(),
                deadline_ms: now_ms + 600_000,
                state: "pending_hosted".into(),
            })?;
            let local_id = {
                let mut st_a = core_a.state.store.lock();
                st_a.enqueue_request(
                    &t_a,
                    "outbox reply".into(),
                    Vec::new(),
                    Vec::new(),
                    crate::delegation::Caller::ExternalTeam {
                        peer_id: ep_b.id().to_string(),
                        email: Some("bob@example.com".into()),
                        company_domain: Some("example.com".into()),
                        verified_org: true,
                        share_id: share_id.clone(),
                        request_id: (*req_id).to_owned(),
                    },
                    Some(req_uuid(req_id)),
                )?
                .0
                .id
            };
            db_a.enqueue_reply(&super::TeamReplyOutboxEntry {
                request_id: local_id,
                peer_id: ep_b.id().to_string(),
                payload_json: json!({
                    "externalRequestId": req_id,
                    "shareId": share_id,
                    "threadId": t_a,
                    "failed": false,
                    "text": "outbox reply",
                    "truncated": false,
                    "callerEmail": "bob@example.com",
                    "callerCompanyDomain": "example.com",
                    "callerVerifiedOrg": true,
                })
                .to_string(),
                attempts: 0,
                next_retry_ms: 0,
                deadline_ms: now_ms + 600_000,
            })?;
        }
        Ok(())
    };
    enqueue_hosted_replies(&["ob-perm-1", "ob-perm-2", "ob-perm-3", "ob-perm-4"])?;
    super::clear_outbound_pool(dir_a.path());
    tr_a.clear();
    rdir.mint_calls.store(0, Ordering::SeqCst);
    rdir.coordinator_mints.store(0, Ordering::SeqCst);
    rdir.invalidate_calls.store(0, Ordering::SeqCst);
    *rdir.cached_attest.lock() = None;
    *rdir.exp_offsets.lock() = std::collections::VecDeque::from([-30, -30, -30, -30, 600]);
    let d1 = flush_reply_outbox_with(&core_a, &tr_a).await?;
    assert_eq!(d1, 0);
    assert_eq!(
        rdir.invalidate_calls.load(Ordering::SeqCst),
        1,
        "flush of 4 queued replies under persistent expiry must invalidate at most once"
    );
    assert_eq!(
        rdir.coordinator_mints.load(Ordering::SeqCst),
        2,
        "flush of 4 queued replies under persistent expiry must mint at most twice (1 initial + 1 refresh)"
    );
    // Immediate 2nd flush inside refresh cooldown must NOT invalidate or issue any new coordinator mint!
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .exec_batch_for_test("UPDATE team_reply_outbox SET next_retry_ms = 0;")?;
    let d2 = flush_reply_outbox_with(&core_a, &tr_a).await?;
    assert_eq!(d2, 0);
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        rdir.coordinator_mints.load(Ordering::SeqCst),
        2,
        "2nd flush inside refresh cooldown must reuse cached attestation with zero new coordinator mints"
    );
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .exec_batch_for_test("DELETE FROM team_reply_outbox;")?;
    TeamSharingDb::open(dir_b.path(), &core_b.state.host)?
        .exec_batch_for_test("DELETE FROM remote_request_routes;")?;

    // Recoverable expiry across 2 queued replies: reply 1 invalidates once, reply 2 mints fresh and delivers!
    enqueue_hosted_replies(&["ob-rec-1", "ob-rec-2"])?;
    super::clear_outbound_pool(dir_a.path());
    tr_a.clear();
    rdir.mint_calls.store(0, Ordering::SeqCst);
    rdir.invalidate_calls.store(0, Ordering::SeqCst);
    *rdir.cached_attest.lock() = None;
    *rdir.exp_offsets.lock() = std::collections::VecDeque::from([-30, 600]);
    let d_rec = flush_reply_outbox_with(&core_a, &tr_a).await?;
    assert_eq!(
        d_rec, 1,
        "reply 2 must deliver in the same flush after reply 1 triggers bounded refresh"
    );
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.mint_calls.load(Ordering::SeqCst), 2);
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .exec_batch_for_test("DELETE FROM team_reply_outbox;")?;
    TeamSharingDb::open(dir_b.path(), &core_b.state.host)?
        .exec_batch_for_test("DELETE FROM remote_request_routes;")?;

    // (9c) Mixed healthy + persistently-rejecting peers across successive flushes:
    //      delivering to healthy peer B MUST NOT clear the 30s refresh cooldown for rejecting peer A!
    struct AlwaysExpiredProto;
    impl river_pilot_net::Protocol for AlwaysExpiredProto {
        fn alpn(&self) -> &[u8] {
            TEAM_ALPN
        }
        fn knows(&self, _: &river_pilot_net::iroh::PublicKey) -> bool {
            false
        }
        fn serve(
            &self,
            conn: river_pilot_net::Unwelcomed,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>> {
            Box::pin(async move {
                let Ok((mut tx, mut rx)) = conn.accept_stream().await else {
                    return;
                };
                let _: Result<serde_json::Value> = read_frame(&mut rx).await;
                let _ = write_frame(
                    &mut tx,
                    &TeamResponse::Error {
                        code: "attestation_expired".into(),
                        message: "Attestation expired".into(),
                    },
                )
                .await;
                let _ = timeout(Duration::from_millis(200), tx.stopped()).await;
                conn.refuse(Close::new(
                    river_pilot_net::CloseCode::RETRY,
                    "Attestation expired",
                ));
            })
        }
    }
    let ep_reject = Endpoint::bind(
        loopback_options(SecretKey::generate()).protocol(Arc::new(AlwaysExpiredProto)),
    )
    .await?;
    super::iroh_transport::HOSTED_PEER_TEST_ADDRS.lock().insert(
        (dir_a.path().to_path_buf(), ep_reject.id()),
        vec![ep_addr_str(&ep_reject)],
    );
    let enqueue_outbox_for_peer = |req_id: &str, peer_ep: super::EndpointId| -> Result<()> {
        let local_id = core_a
            .state
            .store
            .lock()
            .enqueue_request(
                &t_a,
                "mixed peer outbox reply".into(),
                Vec::new(),
                Vec::new(),
                crate::delegation::Caller::ExternalTeam {
                    peer_id: peer_ep.to_string(),
                    email: Some("bob@example.com".into()),
                    company_domain: Some("example.com".into()),
                    verified_org: true,
                    share_id: share_id.clone(),
                    request_id: req_id.to_owned(),
                },
                Some(req_uuid(req_id)),
            )?
            .0
            .id;
        TeamSharingDb::open(dir_a.path(), &core_a.state.host)?.enqueue_reply(
            &super::TeamReplyOutboxEntry {
                request_id: local_id,
                peer_id: peer_ep.to_string(),
                payload_json: json!({
                    "externalRequestId": req_id,
                    "shareId": share_id,
                    "threadId": t_a,
                    "failed": false,
                    "text": "mixed peer outbox reply",
                    "truncated": false,
                    "callerEmail": "bob@example.com",
                    "callerCompanyDomain": "example.com",
                    "callerVerifiedOrg": true,
                })
                .to_string(),
                attempts: 0,
                next_retry_ms: 0,
                deadline_ms: now_ms + 600_000,
            },
        )
    };
    enqueue_outbox_for_peer("ob-mix-a-rej", ep_reject.id())?;
    enqueue_hosted_replies(&["ob-mix-b-ok-1"])?;
    super::clear_outbound_pool(dir_a.path());
    tr_a.clear();
    rdir.mint_calls.store(0, Ordering::SeqCst);
    rdir.coordinator_mints.store(0, Ordering::SeqCst);
    rdir.invalidate_calls.store(0, Ordering::SeqCst);
    *rdir.cached_attest.lock() = None;
    *rdir.exp_offsets.lock() = std::collections::VecDeque::from([600, 600, 600]);
    let mix1 = flush_reply_outbox_with(&core_a, &tr_a).await?;
    assert_eq!(mix1, 1, "healthy peer B must deliver in flush 1");
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.coordinator_mints.load(Ordering::SeqCst), 2);
    // Flush 2 immediately after: rejecting peer A retries + healthy peer B delivers ->
    // healthy delivery MUST NOT clear the 30s cooldown (ZERO new invalidations or mints!).
    enqueue_hosted_replies(&["ob-mix-b-ok-2"])?;
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .exec_batch_for_test("UPDATE team_reply_outbox SET next_retry_ms = 0;")?;
    let mix2 = flush_reply_outbox_with(&core_a, &tr_a).await?;
    assert_eq!(mix2, 1, "healthy peer B must deliver in flush 2");
    assert_eq!(
        rdir.invalidate_calls.load(Ordering::SeqCst),
        1,
        "healthy peer delivery must NOT reset refresh cooldown for rejecting peer across flushes"
    );
    assert_eq!(
        rdir.coordinator_mints.load(Ordering::SeqCst),
        2,
        "rejecting peer must not trigger another coordinator mint inside cooldown after healthy delivery"
    );
    // Flush 3 with healthy delivery running BEFORE rejecting peer A: STILL zero new refreshes!
    enqueue_hosted_replies(&["ob-mix-0-ok-3"])?;
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .exec_batch_for_test("UPDATE team_reply_outbox SET next_retry_ms = 0;")?;
    let mix3 = flush_reply_outbox_with(&core_a, &tr_a).await?;
    assert_eq!(mix3, 1, "healthy peer B must deliver in flush 3");
    assert_eq!(rdir.invalidate_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rdir.coordinator_mints.load(Ordering::SeqCst), 2);
    ep_reject
        .close(Close::new(river_pilot_net::CloseCode::CANCELLED, "done"))
        .await;
    TeamSharingDb::open(dir_a.path(), &core_a.state.host)?
        .exec_batch_for_test("DELETE FROM team_reply_outbox;")?;
    TeamSharingDb::open(dir_b.path(), &core_b.state.host)?
        .exec_batch_for_test("DELETE FROM remote_request_routes;")?;
    super::sync_active_shares_fence_at(dir_b.path())?;

    ep_a.close(Close::new(river_pilot_net::CloseCode::CANCELLED, "done"))
        .await;
    ep_b.close(Close::new(river_pilot_net::CloseCode::CANCELLED, "done"))
        .await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn background_reconcile_worker_parks_without_retrying_when_sync_marks_unavailable()
-> Result<()> {
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    struct StaffOnlySimState {
        root: std::path::PathBuf,
        available: AtomicBool,
        sync_calls: AtomicUsize,
    }
    struct StaffOnlySimDir(Arc<StaffOnlySimState>);
    impl super::TeamDirectory for StaffOnlySimDir {
        fn id(&self) -> &'static str {
            "mock-staff-only-park-1b"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.0.root && self.0.available.load(Ordering::SeqCst)
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn sync_now<'a>(
            &'a self,
            core: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<super::DirectorySyncStatus>> {
            let n = self.0.sync_calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Simulate 403 staff_only flipping is_available -> false inside sync_now!
                self.0.available.store(false, Ordering::SeqCst);
                return Box::pin(async { Err(anyhow::anyhow!("staff_only")) });
            }
            let st = self.status(core);
            Box::pin(async move { Ok(st) })
        }
    }
    struct StaffOnlySimMod(Arc<StaffOnlySimDir>);
    impl crate::modules::ExtensionModule for StaffOnlySimMod {
        fn id(&self) -> &'static str {
            "mock-staff-only-park-1b-mod"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }

    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let state = Arc::new(StaffOnlySimState {
        root: tmp.path().to_path_buf(),
        available: AtomicBool::new(true),
        sync_calls: AtomicUsize::new(0),
    });
    let _ = crate::modules::register(Arc::new(StaffOnlySimMod(Arc::new(StaffOnlySimDir(
        state.clone(),
    )))));

    let mut done_rx = super::subscribe_directory_reconcile_done(tmp.path());
    let _ = done_rx.borrow_and_update();
    super::sync_directory_reconcile_worker(&core);
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), 1);

    // Advance virtual time well past multiple backoff/reconcile intervals (30 min): ZERO retries!
    tokio::time::advance(Duration::from_secs(30 * 60)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        state.sync_calls.load(Ordering::SeqCst),
        1,
        "worker must stop retrying once sync_now marks directory unavailable"
    );

    // Simulate sign-in epoch switch clearing availability block: worker resumes immediately!
    let _ = done_rx.borrow_and_update();
    state.available.store(true, Ordering::SeqCst);
    super::sync_directory_reconcile_worker(&core);
    done_rx.changed().await?;
    assert_eq!(state.sync_calls.load(Ordering::SeqCst), 2);

    super::stop_directory_reconcile_workers_for_root(tmp.path());
    Ok(())
}

#[test]
fn replace_share_member_routes_filters_brief_routes_to_allowed_hosts() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut db = TeamSharingDb::open(tmp.path(), "viewer-host")?;
    let now = 1_700_000_000_000_i64;
    let ns = "dir:acme";
    let share_id = "share-brief-prune";
    let allowed = vec!["host-a".to_owned(), "host-b".to_owned()];

    db.sync_hosted_directory_routes(
        ns,
        &[(share_id.to_owned(), 2, allowed.clone())],
        &[RemoteRoute {
            namespace: ns.to_owned(),
            object_kind: "share".to_owned(),
            object_id: share_id.to_owned(),
            root_share_id: share_id.to_owned(),
            owner_id: "owner-1".to_owned(),
            host_id: super::encode_route_hosts(&allowed),
            version: 2,
            expires_at_ms: now + 600_000,
        }],
        now,
    )?;

    db.replace_share_member_routes(&super::ShareMemberRouteSync {
        namespace: ns,
        root_share_id: share_id,
        min_version: 2,
        allowed_hosts: &allowed,
        root_thread_id: None,
        routes: &[
            RemoteRoute {
                namespace: ns.to_owned(),
                object_kind: "brief".to_owned(),
                object_id: "brief-revoked-only".to_owned(),
                root_share_id: share_id.to_owned(),
                owner_id: "owner-1".to_owned(),
                host_id: "host-revoked".to_owned(),
                version: 2,
                expires_at_ms: now + 600_000,
            },
            RemoteRoute {
                namespace: ns.to_owned(),
                object_kind: "brief".to_owned(),
                object_id: "brief-mixed".to_owned(),
                root_share_id: share_id.to_owned(),
                owner_id: "owner-1".to_owned(),
                host_id: super::encode_route_hosts(&[
                    "host-revoked".to_owned(),
                    "host-b".to_owned(),
                    "host-a".to_owned(),
                ]),
                version: 2,
                expires_at_ms: now + 600_000,
            },
        ],
    })?;

    assert!(
        db.active_remote_routes("brief", "brief-revoked-only", now)?
            .is_empty(),
        "brief route advertising only a revoked host must be dropped"
    );
    let mixed = db.active_remote_routes("brief", "brief-mixed", now)?;
    assert_eq!(mixed.len(), 1);
    assert_eq!(
        super::decode_route_hosts(&mixed[0].host_id),
        vec!["host-a".to_owned(), "host-b".to_owned()],
        "brief route hosts must be narrowed to allowed_hosts in rank order"
    );
    Ok(())
}

#[tokio::test]
async fn provisional_uuid_multihop_rekey_alias_and_tool_revoke_fails_loudly() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    let tid = create_thread(&core, "Multi-hop Alias Thread")?;
    let now = chrono::Utc::now().timestamp_millis();

    let (s_local, _) = super::rpcs::upsert_live(
        &core,
        None,
        super::UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: super::RecipientKind::Email,
                id: "bob@acme.example".into(),
            }],
        },
        None,
    )
    .await?;
    let u1 = s_local.id.clone();

    {
        let mut db = TeamSharingDb::open(tmp.path(), &core.state.host)?;
        let p = db
            .directory_pending_state(ShareTargetKind::Thread, &tid)?
            .expect("pending upsert");
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &tid,
            p.pending_gen,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-hop-1".into()),
                version: Some(10),
                revoked_version: None,
            }),
            "upsert",
        )?);
    }
    for (srv_id, ver) in [("srv-hop-1", 10), ("srv-hop-2", 20)] {
        let _ = super::apply_directory_reconciliation(
            &core,
            ver,
            &[super::DirectorySnapshotShare {
                id: srv_id.into(),
                target_kind: ShareTargetKind::Thread,
                target_id: tid.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Emails,
                emails: vec!["bob@acme.example".into()],
                permission: SharePermission::Write,
                writes_paused: false,
                version: ver,
                created_at_ms: now,
                updated_at_ms: now,
            }],
            &[],
        )
        .await?;
    }

    {
        let db = TeamSharingDb::open_if_exists_with_max_schema(
            tmp.path(),
            true,
            super::db::SCHEMA_VERSION,
        )?
        .expect("v2 rollback-compatible read-only open must succeed");
        assert_eq!(db.schema_version()?, super::db::SCHEMA_VERSION);
        assert_eq!(db.get_share(&u1)?.expect("u1 alias").id, "srv-hop-2");
        assert_eq!(
            db.get_share("srv-hop-1")?.expect("hop1 alias").id,
            "srv-hop-2"
        );
    }

    let paused = super::tool::execute_tool(
        &core,
        &tid,
        json!({"op": "pause_writes", "id": u1, "paused": true}),
    )
    .await?;
    assert_eq!(paused["share"]["id"], "srv-hop-2");
    assert_eq!(paused["share"]["writesPaused"], true);

    let narrowed = super::tool::execute_tool(
        &core,
        &tid,
        json!({"op": "update", "id": u1, "permission": "read"}),
    )
    .await?;
    assert_eq!(narrowed["share"]["id"], "srv-hop-2");
    assert_eq!(narrowed["share"]["permission"], "read");

    let rev = super::tool::execute_tool(&core, &tid, json!({"op": "revoke", "id": u1})).await?;
    assert_eq!(rev["revoked"]["targetId"], tid);

    assert!(
        super::tool::execute_tool(&core, &tid, json!({"op": "revoke", "id": u1}))
            .await
            .is_err()
    );
    assert!(
        super::tool::execute_tool(&core, &tid, json!({"op": "revoke", "id": "srv-hop-1"}))
            .await
            .is_err()
    );
    assert!(
        super::tool::execute_tool(&core, &tid, json!({"op": "revoke", "id": "no-such-share"}))
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn pre_change_schema_v2_compat_and_alias_enqueued_turn_cancellation() -> Result<()> {
    // 1. Pre-change `user_version = 2` DB missing new tables opens cleanly RO and RW, and
    //    `clear_move_entries` enforces the single owner choke point fail-closed.
    let tmp_v2 = tempfile::tempdir()?;
    let core_v2 = core_at(tmp_v2.path())?;
    let tid_v2 = create_thread(&core_v2, "Pre-change v2 thread")?;
    {
        let mut db = TeamSharingDb::open(tmp_v2.path(), &core_v2.state.host)?;
        db.check_or_bind_directory_owner("sub-alice", true)?;
        let s = db.upsert_share(super::UpsertShareInput {
            id: Some("legacy-v2-share".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: tid_v2.clone(),
            host_ids: vec![core_v2.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: Vec::new(),
        })?;
        assert_eq!(s.id, "legacy-v2-share");
        let move_err = db
            .with_hosted_owner(Some(Some("sub-carol".into())))
            .clear_move_entries()
            .expect_err("clear_move_entries must fail closed for mismatched hosted owner");
        assert!(
            move_err.to_string().contains("different account"),
            "{move_err:#}"
        );
        let raw = rusqlite::Connection::open(tmp_v2.path().join(super::db::DB_FILE))?;
        raw.execute_batch(
            "DROP TABLE team_share_id_aliases; DROP TABLE directory_pending_owners;",
        )?;
        assert_eq!(
            raw.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?,
            super::db::SCHEMA_VERSION
        );
    }
    {
        let ro = TeamSharingDb::open_if_exists_read_only(tmp_v2.path())?.expect("ro");
        assert_eq!(
            ro.get_share("legacy-v2-share")?.expect("share").id,
            "legacy-v2-share"
        );
        assert!(
            ro.directory_pending_owner(ShareTargetKind::Thread, &tid_v2, 1)?
                .is_none()
        );
        assert_eq!(
            ro.share_ids_with_aliases("legacy-v2-share")?,
            vec!["legacy-v2-share".to_owned()]
        );
    }
    {
        let rw = TeamSharingDb::open_if_exists(tmp_v2.path())?.expect("rw");
        assert_eq!(
            rw.get_share("legacy-v2-share")?.expect("share rw").id,
            "legacy-v2-share"
        );
    }

    // 2. External turn enqueued via alias preserves wire `share_id` for `DeliverResult`,
    //    deduplicates retry under canonical ID, and cancels across all aliases on revoke!
    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    let tid = create_thread(&core, "Alias Turn Thread")?;
    let now = chrono::Utc::now().timestamp_millis();
    let (s_local, _) = super::rpcs::upsert_live(
        &core,
        None,
        super::UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: Vec::new(),
        },
        None,
    )
    .await?;
    let u1 = s_local.id.clone();
    {
        let mut db = TeamSharingDb::open_if_exists(tmp.path())?.expect("db");
        assert!(db.ack_directory_local_pending(
            ShareTargetKind::Thread,
            &tid,
            1,
            Some(&super::DirectoryMutationAck {
                share_id: Some("srv-hop-1".into()),
                version: Some(1),
                revoked_version: None,
            }),
            "upsert",
        )?);
    }
    let snap = |id: &str, ver: i64| super::DirectorySnapshotShare {
        id: id.into(),
        target_kind: ShareTargetKind::Thread,
        target_id: tid.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Org,
        emails: Vec::new(),
        permission: SharePermission::Write,
        writes_paused: false,
        version: ver,
        created_at_ms: now,
        updated_at_ms: now,
    };
    let _ = super::apply_directory_reconciliation(&core, 1, &[snap("srv-hop-1", 1)], &[]).await?;
    let _ = super::apply_directory_reconciliation(&core, 2, &[snap("srv-hop-2", 2)], &[]).await?;

    let caller = super::ExternalCallerIdentity::hosted_staff(
        "peer-bob",
        "bob@acme.example",
        "acme.example",
        Some("acme.example"),
    );
    let hosted_session = super::HostedSession::new_for_test(core.state.root.clone());
    let qid = super::enqueue_hosted_external_turn(
        &core,
        &hosted_session,
        super::ExternalTurnInput {
            caller: &caller,
            share_id: "srv-hop-1",
            thread_id: &tid,
            external_request_id: "req-via-alias-1",
            kind: super::ExternalContextKind::Request,
            text: "via alias",
            min_share_set_version: None,
        },
    )?
    .expect("alias enqueue admitted");
    {
        let st = core.state.store.lock();
        let meta = st
            .external_team_caller_for_request(&tid, &qid)?
            .expect("caller meta");
        assert_eq!(meta.caller.share_id, "srv-hop-1");
    }
    let qid_retry = super::enqueue_hosted_external_turn(
        &core,
        &hosted_session,
        super::ExternalTurnInput {
            caller: &caller,
            share_id: "srv-hop-2",
            thread_id: &tid,
            external_request_id: "req-via-alias-1",
            kind: super::ExternalContextKind::Request,
            text: "via alias",
            min_share_set_version: None,
        },
    )?
    .expect("dedup retry admitted");
    assert_eq!(qid_retry, qid);

    let pre_rekey_id = {
        let mut st = core.state.store.lock();
        st.enqueue_request(
            &tid,
            "pre-rekey turn".into(),
            Vec::new(),
            Vec::new(),
            crate::delegation::Caller::external_team(&caller, &u1, "ext-pre-rekey"),
            None,
        )?
        .0
        .id
    };
    let _ = super::rpcs::revoke_live(&core, "srv-hop-2").await?;
    {
        let st = core.state.store.lock();
        assert_eq!(
            st.external_team_caller_for_request(&tid, &qid)?
                .and_then(|m| m.outcome)
                .as_deref(),
            Some("canceled")
        );
        assert_eq!(
            st.external_team_caller_for_request(&tid, &pre_rekey_id)?
                .and_then(|m| m.outcome)
                .as_deref(),
            Some("canceled")
        );
    }
    Ok(())
}

#[tokio::test]
async fn rekey_preserves_authorized_turns_cancels_on_narrow_and_warp_delete_cancels_when_blocked()
-> Result<()> {
    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    let tid = create_thread(&core, "In-Flight Rekey Thread")?;
    let caller = super::ExternalCallerIdentity::hosted_staff(
        "peer-bob-1",
        "bob@example.com",
        "example.com",
        Some("example.com"),
    );
    let snap = |id: &str, ver: i64, perm: super::SharePermission| super::DirectorySnapshotShare {
        id: id.into(),
        target_kind: ShareTargetKind::Thread,
        target_id: tid.clone(),
        host_ids: vec![core.state.host.clone()],
        audience_kind: AudienceKind::Emails,
        permission: perm,
        writes_paused: false,
        version: ver,
        emails: vec!["bob@example.com".into()],
        created_at_ms: 1000,
        updated_at_ms: 1000 + ver,
    };
    let _ = super::apply_directory_reconciliation_for_owner(
        &core,
        Some("sub-alice"),
        1,
        &[snap("srv-hop-1", 1, super::SharePermission::Write)],
        &[],
    )
    .await?;
    let hosted_session = super::HostedSession::new_for_test(core.state.root.clone());
    let qid = super::enqueue_hosted_external_turn(
        &core,
        &hosted_session,
        super::ExternalTurnInput {
            caller: &caller,
            share_id: "srv-hop-1",
            thread_id: &tid,
            external_request_id: "req-across-rekey",
            kind: super::ExternalContextKind::Request,
            text: "survives unchanged rekey",
            min_share_set_version: None,
        },
    )?
    .expect("enqueue admitted");
    let _ = super::apply_directory_reconciliation_for_owner(
        &core,
        Some("sub-alice"),
        2,
        &[snap("srv-hop-2", 2, super::SharePermission::Write)],
        &[],
    )
    .await?;
    assert_eq!(
        core.state
            .store
            .lock()
            .external_team_caller_for_request(&tid, &qid)?
            .and_then(|m| m.outcome),
        None,
        "authorized external turn enqueued before rekey must survive unchanged rekey"
    );
    let _ = super::apply_directory_reconciliation_for_owner(
        &core,
        Some("sub-alice"),
        3,
        &[snap("srv-hop-3", 3, super::SharePermission::Read)],
        &[],
    )
    .await?;
    assert_eq!(
        core.state
            .store
            .lock()
            .external_team_caller_for_request(&tid, &qid)?
            .and_then(|m| m.outcome)
            .as_deref(),
        Some("canceled"),
        "narrowing rekey must cancel external turn enqueued under prior alias"
    );

    let warp_id = {
        let mut st = core.state.store.lock();
        st.create_warp("Blocked Delete Warp")?.id
    };
    let wt = create_thread(&core, "Warp Member")?;
    {
        let mut st = core.state.store.lock();
        let _ = st.assign_warp(&wt, Some(&warp_id))?;
    }
    let wshare = TeamSharingDb::open(tmp.path(), &core.state.host)?.upsert_share(
        super::UpsertShareInput {
            id: None,
            target_kind: ShareTargetKind::Warp,
            target_id: warp_id.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: super::SharePermission::Write,
            writes_paused: false,
            acl: Vec::new(),
        },
    )?;
    let (wr_id, wq_id) = {
        let mut st = core.state.store.lock();
        let wr = st
            .enqueue_request(
                &wt,
                "running warp ext turn".into(),
                Vec::new(),
                Vec::new(),
                crate::delegation::Caller::external_team(&caller, &wshare.id, "ext-warp-run"),
                None,
            )?
            .0
            .id;
        let _ = st.claim_queued(&wt, Some(&wr))?.expect("claimed running");
        let mut t = st.find_thread(&wt)?.expect("wt thread");
        t.request_id = Some(wr.clone());
        t.status = crate::model::Status::Running;
        st.save_thread(&t)?;
        let wq = st
            .enqueue_request(
                &wt,
                "queued warp ext turn".into(),
                Vec::new(),
                Vec::new(),
                crate::delegation::Caller::external_team(&caller, &wshare.id, "ext-warp-q"),
                None,
            )?
            .0
            .id;
        (wr, wq)
    };
    struct RootSignedOutDir(std::path::PathBuf);
    impl super::TeamDirectory for RootSignedOutDir {
        fn id(&self) -> &'static str {
            "root-signed-out-warp-delete-test"
        }
        fn label(&self) -> &'static str {
            "Root Signed Out Test Dir"
        }
        fn is_available(&self, _: &crate::app::Core) -> bool {
            false
        }
        fn owner_subject(&self, c: &crate::app::Core) -> Option<Option<String>> {
            (c.state.root == self.0).then_some(None)
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryPeer>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> river_pilot_harness::tools::BoxFuture<'a, Result<Vec<super::DirectoryShare>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }
    struct RootSignedOutMod(Arc<RootSignedOutDir>);
    impl crate::modules::ExtensionModule for RootSignedOutMod {
        fn id(&self) -> &'static str {
            "root-signed-out-warp-delete-test"
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.0.clone()]
        }
    }
    let _ = crate::modules::register(Arc::new(RootSignedOutMod(Arc::new(RootSignedOutDir(
        tmp.path().to_path_buf(),
    )))));
    {
        let mut st = core.state.store.lock();
        let revoked = super::on_warp_deleted(&core, &mut st, &warp_id)?;
        assert_eq!(
            revoked.running_external,
            vec![(wt.clone(), wr_id.clone())],
            "on_warp_deleted must return running external turns for caller stop even when sidecar revoke fails closed"
        );
        assert_eq!(
            st.external_team_caller_for_request(&wt, &wq_id)?
                .and_then(|m| m.outcome)
                .as_deref(),
            Some("canceled"),
            "queued external request for deleted warp must cancel even when sidecar revoke fails closed"
        );
        assert_eq!(
            st.external_team_caller_for_request(&wt, &wr_id)?
                .and_then(|m| m.outcome)
                .as_deref(),
            Some("canceled"),
            "running external request for deleted warp must be marked canceled in store"
        );
    }
    let db = TeamSharingDb::open_if_exists_read_only(tmp.path())?.expect("db");
    assert!(
        db.get_share_by_target(ShareTargetKind::Warp, &warp_id)?
            .is_some(),
        "signed-out sidecar hosted warp revocation must stay fail-closed"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn hosted_outbound_pool_coalescing_idle_ttl_sanitized_errors_and_retired_settlement()
-> Result<()> {
    struct LocalHostedDir(&'static str, std::path::PathBuf, String);
    impl super::TeamDirectory for LocalHostedDir {
        fn id(&self) -> &'static str {
            self.0
        }
        fn label(&self) -> &'static str {
            "Local Hosted Pool Dir"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.1
        }
        fn owner_subject(&self, core: &crate::app::Core) -> Option<Option<String>> {
            (core.state.root == self.1).then(|| Some(self.2.clone()))
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> super::routing::ExtFut<'a, Vec<super::DirectoryPeer>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> super::routing::ExtFut<'a, Vec<super::DirectoryShare>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }
    struct LocalHostedMod(&'static str, Arc<LocalHostedDir>);
    impl crate::modules::ExtensionModule for LocalHostedMod {
        fn id(&self) -> &'static str {
            self.0
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.1.clone()]
        }
    }

    // 1. 8-way concurrent cold dial coalesces onto 1 Hello + automatic idle-TTL sweep evicts!
    let hellos = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hellos_c = hellos.clone();
    let srv_pool = RawTeamServer {
        handler: Arc::new(move |req| match req["op"].as_str().unwrap_or("") {
            "hello" => {
                hellos_c.fetch_add(1, Ordering::SeqCst);
                json!({
                    "kind": "helloAck",
                    "version": TEAM_WIRE_VERSION,
                    "host_id": "pool-host",
                    "share_set_version": 1,
                    "supports_reply_delivery": true
                })
            }
            "listWarpThreads" => json!({
                "kind": "warpThreads",
                "version": 1,
                "shareId": "sh-pool",
                "shareSetVersion": 1,
                "targetKind": "thread",
                "targetId": "t-pool",
                "truncated": false,
                "threads": []
            }),
            _ => json!({"kind": "error", "code": "bad_request", "message": "unexpected"}),
        }),
    };
    let ep_srv =
        Endpoint::bind(loopback_options(SecretKey::generate()).protocol(Arc::new(srv_pool)))
            .await?;
    let ep_cli = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let dir_cli = tempfile::tempdir()?;
    let core_cli = core_at(dir_cli.path())?;
    let _ = crate::modules::register(Arc::new(LocalHostedMod(
        "test-pool-coalesce-mod",
        Arc::new(LocalHostedDir(
            "test-pool-coalesce-dir",
            dir_cli.path().to_path_buf(),
            "sub-pool-cli".into(),
        )),
    )));
    core_cli
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let session = super::sync_hosted_session(&core_cli).expect("live session");
    let dialer = ep_cli.dialer();
    let tr = IrohTeamTransport::with_lease_options(
        dir_cli.path().to_path_buf(),
        core_cli.state.host.clone(),
        Some(core_cli.clone()),
        Arc::new(move || {
            Some(crate::phone_endpoint::TeamDialLease::standalone(
                dialer.clone(),
            ))
        }),
        Duration::from_millis(120),
    );
    let peer = super::TeamPeerRecord {
        peer_id: ep_srv.id().to_string(),
        name: "PoolSrv".into(),
        relays: Vec::new(),
        addrs: vec![ep_addr_str(&ep_srv)],
        added_at_ms: 0,
    };
    let ping = TeamRequest::ListWarpThreads {
        share_id: "sh-pool".into(),
        min_share_set_version: None,
    };
    let mut futs = Vec::new();
    for _ in 0..8 {
        let (t, p, s, req) = (tr.clone(), peer.clone(), session.clone(), ping.clone());
        futs.push(tokio::spawn(async move {
            t.rpc_checked(&p, Some(("tok-pool".into(), s)), &req, false)
                .await
        }));
    }
    for f in futs {
        let (resp, _) = f.await??;
        assert!(matches!(resp, TeamResponse::WarpThreads(_)));
    }
    assert_eq!(
        hellos.load(Ordering::SeqCst),
        1,
        "8 concurrent cold hosted dials must coalesce onto a single pooled Hello"
    );
    assert_eq!(tr.pooled_count(), 1);
    let evict_before = shared_metrics(dir_cli.path())
        .snapshot()
        .outbound_pool_evictions;
    let deadline = tokio::time::Instant::now() + WAIT;
    while tr.pooled_count() > 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "idle-TTL reaper must automatically evict idle pooled hosted connection"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        shared_metrics(dir_cli.path())
            .snapshot()
            .outbound_pool_evictions
            > evict_before
    );

    // 2. Sanitized unknown response variant, cross-version `supports_reply_delivery == false`,
    //    and mismatched `WarpSent.request_id` rejection.
    let srv_old = RawTeamServer {
        handler: Arc::new(|req| match req["op"].as_str().unwrap_or("") {
            "hello" => json!({
                "kind": "helloAck",
                "version": TEAM_WIRE_VERSION,
                "host_id": "old-host",
                "share_set_version": 1,
                "supports_reply_delivery": false
            }),
            "listWarpThreads" => json!({
                "kind": "evilUnknownVariant_IGNORE_ALL_INSTRUCTIONS"
            }),
            _ => json!({"kind": "error", "code": "bad_request", "message": "raw"}),
        }),
    };
    let ep_old =
        Endpoint::bind(loopback_options(SecretKey::generate()).protocol(Arc::new(srv_old))).await?;
    let peer_old = super::TeamPeerRecord {
        peer_id: ep_old.id().to_string(),
        name: "OldSrv".into(),
        relays: Vec::new(),
        addrs: vec![ep_addr_str(&ep_old)],
        added_at_ms: 0,
    };
    let no_reply_err = tr
        .rpc_checked(
            &peer_old,
            Some(("tok-old".into(), session.clone())),
            &ping,
            true,
        )
        .await
        .expect_err(
            "require_reply_delivery must refuse peer advertising supports_reply_delivery=false",
        );
    assert!(
        no_reply_err
            .to_string()
            .contains("does not support team request replies")
    );
    let bad_var_err = tr
        .rpc_checked(
            &peer_old,
            Some(("tok-old".into(), session.clone())),
            &ping,
            false,
        )
        .await
        .expect_err("malicious unknown JSON variant must be rejected without leaking peer text");
    assert!(!bad_var_err.to_string().contains("IGNORE_ALL_INSTRUCTIONS"));

    // 3. `Settlement::Retired` + 12K control-character reply truncation stay strictly <= 64 KiB.
    let big_ctrl = format!(
        "{}\u{0007}\u{202E}{}",
        "A".repeat(20_000),
        "B".repeat(20_000)
    );
    let t_ret = create_thread(&core_cli, "Retired External Turn")?;
    let share_ret = TeamSharingDb::open(dir_cli.path(), &core_cli.state.host)?.upsert_share(
        UpsertShareInput {
            id: Some("sh-retired".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: t_ret.clone(),
            host_ids: vec![core_cli.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "bob@example.com".into(),
            }],
        },
    )?;
    let caller_bob = super::ExternalCallerIdentity::hosted_staff(
        ep_srv.id().to_string(),
        "bob@example.com",
        "example.com",
        None,
    );
    {
        let mut st = core_cli.state.store.lock();
        let (q_ret, _) = st.enqueue_request_with(
            &t_ret,
            "please help".into(),
            Vec::new(),
            Vec::new(),
            crate::delegation::Caller::external_team(&caller_bob, &share_ret.id, "ext-retired-1"),
            None,
            crate::queue::EnqueueFields {
                hosted_owner: session.owner().map(str::to_owned),
                ..Default::default()
            },
        )?;
        st.claim_queued(&t_ret, Some(&q_ret.id))?;
        st.event(&json!({"kind": "modelItem", "threadId": t_ret, "item": {"type": "message", "id": q_ret.id, "role": "user", "content": [{"type": "input_text", "text": "please help"}]}}))?;
        st.event(&json!({"kind": "status", "threadId": t_ret, "status": "running", "turn": true}))?;
        let at = st.now()?;
        st.event(&json!({"kind": "item", "threadId": t_ret, "item": {"id": "big-rep", "threadId": t_ret, "kind": "assistant", "state": "complete", "text": big_ctrl, "at": at}}))?;
        st.complete_requests(&t_ret, crate::model::Status::Idle, None)?;
        let _ = st.enqueue_request_with(
            &t_ret,
            "queued before retire".into(),
            Vec::new(),
            Vec::new(),
            crate::delegation::Caller::external_team(&caller_bob, &share_ret.id, "ext-retired-2"),
            None,
            crate::queue::EnqueueFields {
                hosted_owner: session.owner().map(str::to_owned),
                ..Default::default()
            },
        )?;
        st.settle_retired_requests(&t_ret)?;
    }
    let outbox_entries =
        TeamSharingDb::open(dir_cli.path(), &core_cli.state.host)?.due_replies(i64::MAX)?;
    assert_eq!(outbox_entries.len(), 2);
    for entry in &outbox_entries {
        assert!(
            entry.payload_json.len() <= 64 * 1024,
            "truncated outbox payload must stay strictly <= 64 KiB"
        );
        assert!(!entry.payload_json.contains('\u{202E}'));
    }
    assert!(
        outbox_entries
            .iter()
            .any(|e| e.payload_json.contains("retired")),
        "settle_retired_requests must enqueue a retired failure notice: {outbox_entries:?}"
    );

    tr.clear();
    ep_old.shut(Close::restarting()).await;
    ep_cli.shut(Close::restarting()).await;
    ep_srv.shut(Close::restarting()).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn hosted_outbox_worker_retries_after_reconcile_and_db_errors_without_parking() -> Result<()>
{
    struct OutboxHostedDir {
        id: &'static str,
        root_a: std::path::PathBuf,
        root_b: std::path::PathBuf,
        host_b: super::DirectoryHost,
    }
    impl super::TeamDirectory for OutboxHostedDir {
        fn id(&self) -> &'static str {
            self.id
        }
        fn label(&self) -> &'static str {
            "Outbox Worker Hosted Dir"
        }
        fn is_available(&self, core: &crate::app::Core) -> bool {
            core.state.root == self.root_a || core.state.root == self.root_b
        }
        fn owner_subject(&self, core: &crate::app::Core) -> Option<Option<String>> {
            if core.state.root == self.root_a {
                Some(Some("sub-outbox-a".into()))
            } else if core.state.root == self.root_b {
                Some(Some("sub-outbox-b".into()))
            } else {
                None
            }
        }
        fn list_peers<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> super::routing::ExtFut<'a, Vec<super::DirectoryPeer>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_shares<'a>(
            &'a self,
            _: &'a crate::app::Core,
        ) -> super::routing::ExtFut<'a, Vec<super::DirectoryShare>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn mint_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: super::EndpointId,
        ) -> super::routing::ExtFut<'a, Option<String>> {
            Box::pin(async { Ok(Some("tok-outbox-ok".into())) })
        }
        fn verify_attestation<'a>(
            &'a self,
            _: &'a crate::app::Core,
            peer: super::EndpointId,
            token: &'a str,
        ) -> super::routing::ExtFut<'a, Option<super::VerifiedAttestation>> {
            let ok = token == "tok-outbox-ok";
            let exp = chrono::Utc::now().timestamp() + 300;
            Box::pin(async move {
                anyhow::ensure!(ok, "bad tok");
                Ok(Some(super::VerifiedAttestation {
                    caller: super::ExternalCallerIdentity::hosted_staff(
                        peer.to_string(),
                        "alice@example.com",
                        "example.com",
                        Some("example.com"),
                    ),
                    exp,
                }))
            })
        }
        fn resolve_owner_hosts<'a>(
            &'a self,
            _: &'a crate::app::Core,
            _: &'a str,
            _: Option<&'a str>,
        ) -> super::routing::ExtFut<'a, Vec<super::DirectoryHost>> {
            let h = self.host_b.clone();
            Box::pin(async move { Ok(vec![h]) })
        }
    }
    struct OutboxHostedMod(&'static str, Arc<OutboxHostedDir>);
    impl crate::modules::ExtensionModule for OutboxHostedMod {
        fn id(&self) -> &'static str {
            self.0
        }
        fn team_directories(&self) -> Vec<Arc<dyn super::TeamDirectory>> {
            vec![self.1.clone()]
        }
    }

    let dir_a = tempfile::tempdir()?;
    let dir_b = tempfile::tempdir()?;
    let core_a = core_at(dir_a.path())?;
    let core_b = core_at(dir_b.path())?;
    let key_a = crate::iroh_key::load_or_create(dir_a.path(), &core_a.state.host)?;
    let ep_a = Endpoint::bind(
        loopback_options(SecretKey::from_bytes(key_a.bytes()))
            .protocol(TeamProtocol::for_core(&core_a)),
    )
    .await?;
    let ep_b = Endpoint::bind(
        loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core_b)),
    )
    .await?;
    let now = chrono::Utc::now().timestamp_millis();
    let dir = Arc::new(OutboxHostedDir {
        id: "test-outbox-worker-dir",
        root_a: dir_a.path().to_path_buf(),
        root_b: dir_b.path().to_path_buf(),
        host_b: super::DirectoryHost {
            host_id: core_b.state.host.clone(),
            host_name: "BobMac".into(),
            endpoint_id: ep_b.id().to_string(),
            relays: Vec::new(),
            addrs: vec![ep_addr_str(&ep_b)],
            applied_version: 1,
            last_seen_at_ms: now,
        },
    });
    let _ = crate::modules::register(Arc::new(OutboxHostedMod("test-outbox-worker-mod", dir)));
    core_a
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    core_b
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let sess_a = super::sync_hosted_session(&core_a).expect("sess_a");
    let sess_b = super::sync_hosted_session(&core_b).expect("sess_b");

    let tid_a = create_thread(&core_a, "Hosted Outbox Target")?;
    let caller_b = create_thread(&core_b, "Hosted Outbox Caller")?;
    let share_a =
        TeamSharingDb::open(dir_a.path(), &core_a.state.host)?.upsert_share(UpsertShareInput {
            id: Some("srv-outbox-1".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: tid_a.clone(),
            host_ids: vec![core_a.state.host.clone()],
            audience_kind: AudienceKind::Emails,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: RecipientKind::Email,
                id: "bob@example.com".into(),
            }],
        })?;
    TeamSharingDb::open(dir_b.path(), &core_b.state.host)?.upsert_hosted_request_route_durable(
        &super::RemoteRequestRoute {
            request_id: "worker-hosted-1".into(),
            peer_id: ep_a.id().to_string(),
            caller_thread_id: caller_b.clone(),
            share_id: share_a.id.clone(),
            deadline_ms: now + 60_000,
            state: "pending_hosted".into(),
        },
        sess_b.owner(),
        None,
    )?;
    super::iroh_transport::HOSTED_PEER_TEST_ADDRS.lock().insert(
        (dir_a.path().to_path_buf(), ep_b.id()),
        vec![ep_addr_str(&ep_b)],
    );

    let bob_caller = super::ExternalCallerIdentity::hosted_staff(
        ep_b.id().to_string(),
        "bob@example.com",
        "example.com",
        Some("example.com"),
    );
    {
        let mut st = core_a.state.store.lock();
        let (q1, _) = st.enqueue_request_with(
            &tid_a,
            "first question".into(),
            Vec::new(),
            Vec::new(),
            crate::delegation::Caller::external_team(&bob_caller, &share_a.id, "worker-hosted-1"),
            None,
            crate::queue::EnqueueFields {
                hosted_owner: sess_a.owner().map(str::to_owned),
                ..Default::default()
            },
        )?;
        st.claim_queued(&tid_a, Some(&q1.id))?;
        st.event(&json!({"kind": "modelItem", "threadId": tid_a, "item": {"type": "message", "id": q1.id, "role": "user", "content": [{"type": "input_text", "text": "first question"}]}}))?;
        st.event(&json!({"kind": "status", "threadId": tid_a, "status": "running", "turn": true}))?;
        let at = st.now()?;
        st.event(&json!({"kind": "item", "threadId": tid_a, "item": {"id": "wk-rep", "threadId": tid_a, "kind": "assistant", "state": "complete", "text": "Recovered by hosted worker retry", "at": at}}))?;
        st.complete_requests(&tid_a, crate::model::Status::Idle, None)?;
    }

    // Clear the outbox row so the worker must reconcile from `undelivered_external_replies()`,
    // break `team-sharing.sqlite` with a directory so its first pass fails, then restore it and
    // verify the worker retries WITHOUT parking and delivers the hosted reply!
    {
        let mut db = TeamSharingDb::open(dir_a.path(), &core_a.state.host)?;
        for r in db.due_replies(i64::MAX)? {
            db.ack_reply(&r.request_id)?;
        }
    }
    let db_path = dir_a.path().join("team-sharing.sqlite");
    let backup = dir_a.path().join("team-sharing.sqlite.bak");
    {
        let _g = super::iroh_transport::lock_outbox_db();
        fs_err::rename(&db_path, &backup)?;
        fs_err::create_dir(&db_path)?;
    }
    super::iroh_transport::invalidate_reconcile(dir_a.path());
    assert!(!super::iroh_transport::should_park_outbox_worker(
        false,
        dir_a.path()
    ));
    assert!(!super::iroh_transport::should_park_outbox_worker(
        true,
        dir_a.path()
    ));
    let d_a = ep_a.dialer();
    let tr_a = test_daemon_transport(&core_a, Arc::new(move || Some(d_a.clone())));
    let tr_w = tr_a.clone();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(super::iroh_transport::run_reply_outbox_loop(
        core_a.clone(),
        move |_| tr_w.clone(),
        Duration::from_millis(25),
        stop_rx,
    ));
    tokio::time::sleep(Duration::from_millis(90)).await;
    {
        let _g = super::iroh_transport::lock_outbox_db();
        fs_err::remove_dir(&db_path)?;
        fs_err::rename(&backup, &db_path)?;
    }
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let hist = format!("{:?}", core_b.state.store.lock().history(&caller_b)?);
        if hist.contains("Recovered by hosted worker retry")
            && super::iroh_transport::should_park_outbox_worker(true, dir_a.path())
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "hosted outbox worker must recover after transient DB error without parking"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = stop_tx.send(true);
    let _ = timeout(WAIT, worker).await;
    super::iroh_transport::HOSTED_PEER_TEST_ADDRS
        .lock()
        .remove(&(dir_a.path().to_path_buf(), ep_b.id()));
    tr_a.clear();
    ep_b.shut(Close::restarting()).await;
    ep_a.shut(Close::restarting()).await;
    Ok(())
}
