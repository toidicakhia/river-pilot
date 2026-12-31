use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::Result;
use river_pilot_net::{
    Close, CloseCode, Endpoint, EndpointAddr, Options, Pool, Protocol as _, SecretKey,
    iroh::endpoint::Connection,
    settings::{Connections, Listen, Lookup, Relays},
};
use serde_json::json;
use tokio::time::timeout;

use super::{
    DirectoryPeer, DirectoryShare, EndpointId, ExternalCallerIdentity, MAX_TEAM_BIDI_STREAMS,
    TEAM_ALPN, TEAM_MAX_FRAME_BYTES, TEAM_WIRE_VERSION, TeamDirectory, TeamProtocol, TeamRequest,
    TeamResponse, VerifiedAttestation, on_clear_local_history, read_frame, team_iroh_wanted,
    write_frame,
};
use crate::{
    action::Actor,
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
        observed_at: "2026-12-18T00:00:00Z".into(),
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

fn ep_addr(ep: &Endpoint) -> EndpointAddr {
    EndpointAddr::new(ep.id()).with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, ep.port())))
}

async fn send_rpc(conn: &Connection, req: &TeamRequest) -> Result<TeamResponse> {
    let (mut send, mut recv) = conn.open_bi().await?;
    write_frame(&mut send, req).await?;
    let _ = send.finish();
    timeout(WAIT, read_frame(&mut recv)).await?
}

struct StubLiveDir(&'static str, String);
impl TeamDirectory for StubLiveDir {
    fn id(&self) -> &'static str {
        self.0
    }
    fn label(&self) -> &'static str {
        "Stub Live Dir"
    }
    fn is_available(&self, core: &crate::app::Core) -> bool {
        core.state.host == self.1
    }
    fn owner_subject(&self, core: &crate::app::Core) -> Option<Option<String>> {
        (core.state.host == self.1).then(|| Some("sub-live-owner".into()))
    }
    fn list_peers<'a>(
        &'a self,
        _: &'a crate::app::Core,
    ) -> super::routing::ExtFut<'a, Vec<DirectoryPeer>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn list_shares<'a>(
        &'a self,
        _: &'a crate::app::Core,
    ) -> super::routing::ExtFut<'a, Vec<DirectoryShare>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn verify_attestation<'a>(
        &'a self,
        _: &'a crate::app::Core,
        peer: EndpointId,
        token: &'a str,
    ) -> super::routing::ExtFut<'a, Option<VerifiedAttestation>> {
        let ok = token == "tok-live";
        let exp = chrono::Utc::now().timestamp() + 300;
        Box::pin(async move {
            anyhow::ensure!(ok, "invalid test token");
            Ok(Some(VerifiedAttestation {
                caller: ExternalCallerIdentity::hosted_staff(
                    peer.to_string(),
                    "teammate@example.com",
                    "example.com",
                    None,
                ),
                exp,
            }))
        })
    }
}
struct StubLiveMod(&'static str, Arc<StubLiveDir>);
impl crate::modules::ExtensionModule for StubLiveMod {
    fn id(&self) -> &'static str {
        self.0
    }
    fn team_directories(&self) -> Vec<Arc<dyn TeamDirectory>> {
        vec![self.1.clone()]
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zero_shares_and_zero_peers_mounts_nothing_and_respects_explicit_off() -> Result<()> {
    let _lock = crate::phones::lock_for_test().await;
    crate::phone_endpoint::DIRECT_ONLY.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    core.state.config.lock().connections = Some(loopback_connections());
    // Supervise registers `core` via `own_core_for_test` so `phones::configure` genuinely executes.
    let sup = tokio::spawn(crate::phones::supervise(core.clone()));
    crate::phones::track_test_task(sup.abort_handle());
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(core.state.config.lock().team_sharing.iroh_enabled, None);
    assert!(
        !core
            .state
            .config
            .lock()
            .team_sharing
            .hosted_directory_enabled
    );
    assert!(!team_iroh_wanted(&core));
    assert!(!crate::peers::DIAL_CAPABILITIES.contains(&crate::link::TEAM_SHARING));

    crate::phones::configure(&core);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        crate::phone_endpoint::START_ATTEMPTS.load(Ordering::SeqCst),
        0,
        "zero-shares host must never start an Iroh endpoint for team sharing"
    );
    assert_eq!(
        crate::phone_endpoint::host_endpoint_status().state,
        "off",
        "unified endpoint must stay Off with zero shares"
    );

    // Legacy `team-peers.toml` is left untouched by normal startup (`reconcile_host_identity`)
    // so an upgrade rollback preserves paired teammates, while Full Reset (`keep_host_identity = false`)
    // removes both a regular file and a dangling symlink without activating team sharing.
    let legacy_peers = dir.path().join("team-peers.toml");
    std::fs::write(&legacy_peers, "hostId = \"old\"\n")?;
    assert!(!team_iroh_wanted(&core));
    assert!(!super::reconcile_host_identity(
        dir.path(),
        &core.state.host
    )?);
    assert!(
        legacy_peers.exists(),
        "normal startup reconciliation must preserve legacy team-peers.toml for upgrade rollback"
    );
    on_clear_local_history(dir.path(), false)?;
    assert!(!legacy_peers.exists());
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.path().join("missing-peers-target"), &legacy_peers)?;
        assert!(fs_err::symlink_metadata(&legacy_peers).is_ok());
        on_clear_local_history(dir.path(), false)?;
        assert!(
            fs_err::symlink_metadata(&legacy_peers).is_err(),
            "full reset must remove a dangling team-peers.toml symlink"
        );
    }

    // Removing the last share via `local_only` (action.rs `on_thread_blocked`) or warp deletion
    // (`warps.rs` `on_warp_deleted`) must notify `phones::configure` and stop a team-only endpoint.
    let tid = create_thread(&core, "Blocked share thread")?;
    handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.share.upsert".into(),
            params: json!({
                "targetKind": "thread",
                "targetId": tid,
                "audienceKind": "emails",
                "permission": "read",
                "acl": [{"kind": "email", "id": "bob@example.com"}]
            }),
        },
        None,
    )
    .await?;
    let deadline = tokio::time::Instant::now() + WAIT;
    while crate::phone_endpoint::host_endpoint_status().state != "ready" {
        assert!(
            tokio::time::Instant::now() < deadline,
            "team-only endpoint never started after creating sole share"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.thread.set_local_only".into(),
            params: json!({ "threadId": tid, "localOnly": true }),
        },
        None,
    )
    .await?;
    let deadline = tokio::time::Instant::now() + WAIT;
    while crate::phone_endpoint::host_endpoint_status().state != "off" {
        assert!(
            tokio::time::Instant::now() < deadline,
            "marking sole shared thread local_only must stop team-only endpoint"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Deleting the warp holding the last team share (`Action::DeleteWarp` -> `on_warp_deleted`)
    // must likewise recompute demand and stop the team-only endpoint back to `off`.
    let wid = core.state.store.lock().create_warp("Temp Shared Warp")?.id;
    handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.share.upsert".into(),
            params: json!({
                "targetKind": "warp",
                "targetId": wid,
                "audienceKind": "emails",
                "permission": "read",
                "acl": [{"kind": "email", "id": "bob@example.com"}]
            }),
        },
        None,
    )
    .await?;
    let deadline = tokio::time::Instant::now() + WAIT;
    while crate::phone_endpoint::host_endpoint_status().state != "ready" {
        assert!(
            tokio::time::Instant::now() < deadline,
            "team-only endpoint never started after creating sole warp share"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    crate::action::dispatch(
        &core,
        Actor::User,
        crate::action::Action::DeleteWarp { warp: wid },
    )
    .await?;
    let deadline = tokio::time::Instant::now() + WAIT;
    while crate::phone_endpoint::host_endpoint_status().state != "off" {
        assert!(
            tokio::time::Instant::now() < deadline,
            "deleting warp holding sole share must stop team-only endpoint"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    sup.abort();
    let _ = sup.await;
    crate::phone_endpoint::reset_for_test();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn live_team_mount_and_unmount_never_drops_or_restarts_active_link_connections() -> Result<()>
{
    let _lock = crate::phones::lock_for_test().await;
    crate::phone_endpoint::DIRECT_ONLY.store(true, Ordering::SeqCst);
    crate::ssh_iroh::lines().revoke_all(&Close::restarting());

    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let mut conns = loopback_connections();
    conns.phones = Some(true);
    core.state.config.lock().connections = Some(conns);
    let _ = crate::modules::register(Arc::new(StubLiveMod(
        "test-live-mount-dir",
        Arc::new(StubLiveDir("test-live-mount-dir", core.state.host.clone())),
    )));
    let sup = tokio::spawn(crate::phones::supervise(core.clone()));
    crate::phones::track_test_task(sup.abort_handle());

    let link_client = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let team_client = Endpoint::bind(loopback_options(SecretKey::generate())).await?;

    // Start the unified endpoint serving `river-pilot/phone/1`, `river-pilot/link/1`, and `river-pilot/ssh/1`.
    let allowed = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "host_iroh_allow".into(),
            params: json!({
                "endpoint": link_client.id().to_string(),
                "name": "macbook",
                "native": true,
                "linkHost": "macbook"
            }),
        },
        None,
    )
    .await?;
    assert_eq!(allowed["endpoint"]["state"], "ready");
    assert!(
        crate::phone_endpoint::ready_for_pairing().is_some(),
        "phones must be serving on the unified endpoint"
    );
    let server_id: river_pilot_net::EndpointId =
        allowed["endpoint"]["id"].as_str().unwrap().parse()?;
    let server_port = allowed["endpoint"]["port"].as_u64().unwrap() as u16;
    let server_addr = EndpointAddr::new(server_id)
        .with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, server_port)));

    let starts_before = crate::phone_endpoint::START_ATTEMPTS.load(Ordering::SeqCst);

    // Active `link/1` and `ssh/1` connections work while `team/1` is NOT mounted.
    let link_conn = timeout(
        WAIT,
        link_client.connect(server_addr.clone(), crate::ssh_iroh::LINK_ALPN),
    )
    .await??;
    let ssh_conn = timeout(
        WAIT,
        link_client.connect(server_addr.clone(), crate::ssh_iroh::ALPN),
    )
    .await??;
    assert!(link_conn.close_reason().is_none());
    assert!(ssh_conn.close_reason().is_none());
    assert!(
        timeout(WAIT, team_client.connect(server_addr.clone(), TEAM_ALPN))
            .await?
            .is_err(),
        "river-pilot/team/1 must be unmounted before hosted sharing or any share exists"
    );

    // Enable hosted directory and create a share -> mounts `river-pilot/team/1` LIVE without restart!
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let tid = create_thread(&core, "Live mount thread")?;
    let share_resp = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.share.upsert".into(),
            params: json!({
                "targetKind": "thread",
                "targetId": tid,
                "audienceKind": "emails",
                "permission": "read",
                "acl": [{"kind": "email", "id": "teammate@example.com"}]
            }),
        },
        None,
    )
    .await?;
    let share_id = share_resp["share"]["id"].as_str().unwrap().to_owned();

    let deadline = tokio::time::Instant::now() + WAIT;
    let team_conn = loop {
        match timeout(WAIT, team_client.connect(server_addr.clone(), TEAM_ALPN)).await {
            Ok(Ok(conn)) => break conn,
            _ if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            res => panic!("river-pilot/team/1 never mounted live: {res:?}"),
        }
    };
    let ack = send_rpc(
        &team_conn,
        &TeamRequest::Hello {
            version: TEAM_WIRE_VERSION,
            host_id: Some("peer-host".into()),
            attestation: Some("tok-live".into()),
            relays: Vec::new(),
        },
    )
    .await?;
    assert!(matches!(ack, TeamResponse::HelloAck { .. }));

    // Active `link/1`, `ssh/1`, and `phone/1` MUST be untouched and endpoint MUST NOT have restarted!
    assert!(link_conn.close_reason().is_none());
    assert!(ssh_conn.close_reason().is_none());
    assert!(crate::phone_endpoint::ready_for_pairing().is_some());
    assert_eq!(
        crate::phone_endpoint::START_ATTEMPTS.load(Ordering::SeqCst),
        starts_before,
        "mounting river-pilot/team/1 live must not restart the unified endpoint"
    );

    // Revoke last share and disable hosted sharing -> unmounts `river-pilot/team/1` LIVE without restart!
    handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.share.revoke".into(),
            params: json!({ "id": share_id }),
        },
        None,
    )
    .await?;
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = false;
    super::end_hosted_session_for_root(&core.state.root);
    crate::phones::configure(&core);

    let closed_err = timeout(WAIT, team_conn.closed()).await?;
    assert!(matches!(
        CloseCode::of(&closed_err),
        Some(CloseCode::TEAM_OFF | CloseCode::TEAM_REVOKED)
    ));
    let deadline = tokio::time::Instant::now() + WAIT;
    while timeout(
        Duration::from_secs(2),
        team_client.connect(server_addr.clone(), TEAM_ALPN),
    )
    .await
    .is_ok_and(|r| r.is_ok())
    {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(link_conn.close_reason().is_none());
    assert!(ssh_conn.close_reason().is_none());
    assert!(crate::phone_endpoint::ready_for_pairing().is_some());
    assert_eq!(
        crate::phone_endpoint::START_ATTEMPTS.load(Ordering::SeqCst),
        starts_before,
        "unmounting river-pilot/team/1 live must not restart the unified endpoint"
    );

    sup.abort();
    let _ = sup.await;
    link_client.shut(Close::restarting()).await;
    team_client.shut(Close::restarting()).await;
    crate::phone_endpoint::reset_for_test();
    Ok(())
}

#[tokio::test]
async fn frame_size_cap_pool_team_isolation_and_shared_daemon_blocks_team_sharing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let proto = TeamProtocol::for_core(&core);

    // 1. All unauthenticated inbound peers classify into `Pool::Stranger`, and after-welcome
    //    stream limits remain bounded (`8` bidi, `0` uni).
    let stranger = SecretKey::generate().public();
    assert_eq!(proto.alpn(), TEAM_ALPN);
    assert_eq!(proto.after_welcome_bidi_streams(), MAX_TEAM_BIDI_STREAMS);
    assert_eq!(proto.after_welcome_uni_streams(), 0);
    assert!(!proto.knows(&stranger));
    assert_eq!(proto.pool_for(&stranger), Pool::Stranger);

    // 2. Discriminating `read_frame` unit test: supply the FULL `TEAM_MAX_FRAME_BYTES + 1` body
    //    so removing the cap check fails this test instead of hitting EOF.
    let mut oversized = Vec::with_capacity(4 + TEAM_MAX_FRAME_BYTES + 1);
    oversized.extend_from_slice(&((TEAM_MAX_FRAME_BYTES as u32) + 1).to_be_bytes());
    oversized.resize(4 + TEAM_MAX_FRAME_BYTES + 1, b' ');
    let mut cursor = std::io::Cursor::new(oversized);
    let cap_err = read_frame::<_, serde_json::Value>(&mut cursor)
        .await
        .expect_err("read_frame must reject >256 KiB payload even when full body is present");
    assert!(
        format!("{cap_err:#}").contains("exceeds"),
        "expected size-cap rejection, got: {cap_err:#}"
    );
    // Also verify empty 0-length frame is rejected.
    let mut zero_cursor = std::io::Cursor::new(0u32.to_be_bytes().to_vec());
    assert!(
        read_frame::<_, serde_json::Value>(&mut zero_cursor)
            .await
            .is_err()
    );

    // 3. Shared daemon blocks `team_iroh_wanted`, keeps `TEAM_SHARING` unadvertised, AND
    //    actively refuses inbound `river-pilot/team/1` connections with `CloseCode::TEAM_OFF`.
    let ep_srv = Endpoint::bind(loopback_options(SecretKey::generate()).protocol(proto)).await?;
    let ep_cli = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    core.state.config.lock().shared_daemon.enabled = true;
    assert!(!team_iroh_wanted(&core));
    assert!(!crate::peers::DIAL_CAPABILITIES.contains(&crate::link::TEAM_SHARING));
    let conn = timeout(WAIT, ep_cli.connect(ep_addr(&ep_srv), TEAM_ALPN)).await??;
    let closed = timeout(WAIT, conn.closed()).await?;
    assert_eq!(CloseCode::of(&closed), Some(CloseCode::TEAM_OFF));

    ep_cli.shut(Close::restarting()).await;
    ep_srv.shut(Close::restarting()).await;
    Ok(())
}

#[tokio::test]
async fn legacy_peers_rows_ignored_on_read_preserved_for_rollback_and_cleanly_overwritten()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let t_legacy = create_thread(&core, "Legacy Peer Thread")?;
    let t_hosted = create_thread(&core, "Hosted Org Thread")?;

    // Seed a pre-PR1 schema-v2 DB containing ONLY a legacy `audience_kind='peers'` row + `'peer'` ACL.
    {
        let db = super::TeamSharingDb::open(dir.path(), &core.state.host)?;
        let host_json = serde_json::to_string(&vec![core.state.host.clone()])?;
        db.exec_batch_for_test(&format!(
            "INSERT INTO team_shares(id,target_kind,target_id,host_ids_json,audience_kind,permission,writes_paused,version,created_at_ms,updated_at_ms) \
             VALUES('legacy-peer-share','thread','{t_legacy}','{host_json}','peers','write',0,1,100,100);\
             INSERT INTO team_share_acl(share_id,recipient_kind,recipient_id) \
             VALUES('legacy-peer-share','peer','deadbeef-peer-endpoint');"
        ))?;
    }

    // 1. Read-only open ignores legacy `'peers'` rows completely (no error, no Always fallback,
    //    no stuck fence or host-move blocker, and raw row preserved on disk for rollback).
    {
        let db = super::TeamSharingDb::open_if_exists_read_only(dir.path())?.expect("db");
        assert!(!db.has_any_shares()?);
        assert!(db.list_shares()?.is_empty());
        assert!(db.get_share("legacy-peer-share")?.is_none());
        assert!(
            db.get_share_by_target(super::ShareTargetKind::Thread, &t_legacy)?
                .is_none()
        );
        assert!(db.blocking_move_entries()?.is_empty());
    }
    assert!(
        !matches!(
            super::load_sandboxed_git_check_from_conn(dir.path(), &core.state.store.lock().conn,),
            super::SandboxedGitCheck::Always
        ),
        "legacy peers row must never fail read_sidecar_shares into SandboxedGitCheck::Always"
    );

    // 2. Adding a hosted share alongside the legacy `'peers'` row: `team.shares.list` and
    //    `list_shares()` return the hosted share cleanly while leaving the legacy row untouched on disk.
    let hosted = super::TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_share(
        super::UpsertShareInput {
            id: Some("hosted-org-share".into()),
            target_kind: super::ShareTargetKind::Thread,
            target_id: t_hosted.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: super::AudienceKind::Org,
            permission: super::SharePermission::Read,
            writes_paused: false,
            acl: Vec::new(),
        },
    )?;
    let listed = handle_in(
        &core,
        Actor::User,
        Request::Backend {
            method: "team.shares.list".into(),
            params: json!({}),
        },
        None,
    )
    .await?;
    let shares_arr = listed["shares"].as_array().expect("shares array");
    assert_eq!(shares_arr.len(), 1);
    assert_eq!(shares_arr[0]["id"], hosted.id);
    // Raw legacy row still present on disk (unmutated by read-only startup/listing for rollback).
    {
        let conn = rusqlite::Connection::open(dir.path().join("team-sharing.sqlite"))?;
        let raw_peers: i64 = conn.query_row(
            "SELECT count(*) FROM team_shares WHERE audience_kind='peers'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(raw_peers, 1);
    }

    // 3. Old-writer (`339e680d281`) rollback transition: a previously synced hosted Org share
    //    narrowed to `peers` by an older binary MUST NOT be resurrected as Org by directory sync;
    //    instead `apply_directory_reconciliation` preserves the restriction and queues a hosted revoke.
    let t_narrowed = create_thread(&core, "Rollback Narrowed Thread")?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let _ = super::apply_directory_reconciliation(
        &core,
        10,
        &[super::DirectorySnapshotShare {
            id: "srv-narrowed-org".into(),
            target_kind: super::ShareTargetKind::Thread,
            target_id: t_narrowed.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: super::AudienceKind::Org,
            emails: Vec::new(),
            permission: super::SharePermission::Write,
            writes_paused: false,
            version: 10,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        }],
        &[],
    )
    .await?;
    // Simulate pre-3b-2a rollback binary narrowing the share to `peers` without touching `directory_share_versions`.
    {
        let db = super::TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.exec_batch_for_test(&format!(
            "UPDATE team_shares SET audience_kind='peers', permission='read', version=version+1 WHERE target_id='{t_narrowed}';\
             DELETE FROM team_share_acl WHERE share_id='srv-narrowed-org';\
             INSERT INTO team_share_acl(share_id,recipient_kind,recipient_id) VALUES('srv-narrowed-org','peer','rollback-peer');"
        ))?;
    }
    let _ = super::apply_directory_reconciliation(
        &core,
        10,
        &[super::DirectorySnapshotShare {
            id: "srv-narrowed-org".into(),
            target_kind: super::ShareTargetKind::Thread,
            target_id: t_narrowed.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: super::AudienceKind::Org,
            emails: Vec::new(),
            permission: super::SharePermission::Write,
            writes_paused: false,
            version: 10,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        }],
        &[],
    )
    .await?;
    {
        let db = super::TeamSharingDb::open_if_exists_read_only(dir.path())?.expect("db");
        assert!(
            db.get_share_by_target(super::ShareTargetKind::Thread, &t_narrowed)?
                .is_none(),
            "directory sync must never restore broader Org permissions over a rollback-narrowed peers row"
        );
        let pending = db
            .directory_pending_state(super::ShareTargetKind::Thread, &t_narrowed)?
            .expect("hosted revoke must be queued for rollback-narrowed share");
        assert_eq!(pending.pending_kind, "revoke");
        assert_eq!(pending.remote_share_id, "srv-narrowed-org");
    }

    // 4. Unexpired legacy direct-peer reply in `team_reply_outbox` is preserved intact across
    //    outbox flush (not acked, not marked `externalReplyDelivered = true`) for rollback safety,
    //    while an expired legacy peer reply cleans up naturally once past `deadline_ms`.
    {
        let mut db = super::TeamSharingDb::open(dir.path(), &core.state.host)?;
        db.enqueue_reply(&super::TeamReplyOutboxEntry {
            request_id: "legacy-peer-reply-1".into(),
            peer_id: SecretKey::generate().public().to_string(),
            payload_json: json!({
                "externalRequestId": "legacy-peer-reply-1",
                "shareId": "legacy-peer-share",
                "threadId": t_legacy,
                "payload": { "text": "still waiting for rollback", "failed": false }
            })
            .to_string(),
            attempts: 0,
            next_retry_ms: 0,
            deadline_ms: now_ms + 600_000,
        })?;
        db.enqueue_reply(&super::TeamReplyOutboxEntry {
            request_id: "legacy-peer-reply-expired".into(),
            peer_id: SecretKey::generate().public().to_string(),
            payload_json: json!({
                "externalRequestId": "legacy-peer-reply-expired",
                "shareId": "legacy-peer-share",
                "threadId": t_legacy,
                "payload": { "text": "expired", "failed": false }
            })
            .to_string(),
            attempts: 0,
            next_retry_ms: 0,
            deadline_ms: now_ms - 1_000,
        })?;
    }
    let tr = super::IrohTeamTransport::for_daemon(&core);
    let _ = super::iroh_transport::flush_reply_outbox_with(&core, &tr).await?;
    {
        let db = super::TeamSharingDb::open_if_exists_read_only(dir.path())?.expect("db");
        let kept = db.due_replies(i64::MAX)?;
        assert!(
            kept.iter()
                .any(|r| r.request_id == "legacy-peer-reply-1" && r.attempts == 0),
            "unexpired legacy peer outbox reply must stay intact for rollback: {kept:?}"
        );
        assert!(
            !kept
                .iter()
                .any(|r| r.request_id == "legacy-peer-reply-expired"),
            "expired legacy peer outbox reply must clean up past deadline_ms: {kept:?}"
        );
    }

    // 5. Explicitly sharing `t_legacy` as a hosted share cleanly replaces the legacy `'peers'` row.
    let replaced = super::TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_if(
        super::UpsertShareInput {
            id: None,
            target_kind: super::ShareTargetKind::Thread,
            target_id: t_legacy.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: super::AudienceKind::Emails,
            permission: super::SharePermission::Read,
            writes_paused: false,
            acl: vec![super::AclRecipient {
                kind: super::RecipientKind::Email,
                id: "alice@example.com".into(),
            }],
        },
        Some(None),
    )?;
    assert_ne!(replaced.id, "legacy-peer-share");
    assert_eq!(replaced.audience_kind, super::AudienceKind::Emails);
    assert_eq!(replaced.acl.len(), 1);
    assert_eq!(replaced.acl[0].id, "alice@example.com");
    Ok(())
}

#[tokio::test]
async fn hosted_revocation_recheck_before_and_after_welcome_closes_with_team_revoked() -> Result<()>
{
    let dir_a = tempfile::tempdir()?;
    let core_a = core_at(dir_a.path())?;
    let _ = crate::modules::register(Arc::new(StubLiveMod(
        "test-rev-gates-dir",
        Arc::new(StubLiveDir("test-rev-gates-dir", core_a.state.host.clone())),
    )));
    core_a
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let ep_a = Endpoint::bind(
        loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core_a)),
    )
    .await?;
    let ep_b = Endpoint::bind(loopback_options(SecretKey::generate())).await?;

    // Gate A: Revocation (ending hosted session) hits RIGHT BEFORE `Unwelcomed::welcome`.
    let _ = super::sync_hosted_session(&core_a).expect("live session A");
    let (reached, resume) = super::arm_welcome_gate("before_welcome", &core_a.state.host);
    let conn1 = timeout(WAIT, ep_b.connect(ep_addr(&ep_a), TEAM_ALPN)).await??;
    let (mut s1, mut r1) = conn1.open_bi().await?;
    write_frame(
        &mut s1,
        &TeamRequest::Hello {
            version: TEAM_WIRE_VERSION,
            host_id: None,
            attestation: Some("tok-live".into()),
            relays: Vec::new(),
        },
    )
    .await?;
    timeout(WAIT, reached.notified()).await?;
    super::end_hosted_session_for_root(&core_a.state.root);
    resume.notify_one();
    let resp1 = read_frame::<_, TeamResponse>(&mut r1).await?;
    assert!(
        matches!(resp1, TeamResponse::Error { ref code, .. } if code == "revoked"),
        "re-check #1 before welcome must send structured revoked error frame, got {resp1:?}"
    );
    let closed1 = timeout(WAIT, conn1.closed()).await?;
    assert_eq!(CloseCode::of(&closed1), Some(CloseCode::TEAM_REVOKED));

    // Gate B: Revocation hits RIGHT AFTER `Unwelcomed::welcome` + `TeamLines::insert`.
    let _ = super::sync_hosted_session(&core_a).expect("live session B");
    let (reached2, resume2) = super::arm_welcome_gate("after_insert", &core_a.state.host);
    let conn2 = timeout(WAIT, ep_b.connect(ep_addr(&ep_a), TEAM_ALPN)).await??;
    let (mut s2, _r2) = conn2.open_bi().await?;
    write_frame(
        &mut s2,
        &TeamRequest::Hello {
            version: TEAM_WIRE_VERSION,
            host_id: None,
            attestation: Some("tok-live".into()),
            relays: Vec::new(),
        },
    )
    .await?;
    timeout(WAIT, reached2.notified()).await?;
    super::end_hosted_session_for_root(&core_a.state.root);
    resume2.notify_one();
    let closed2 = timeout(WAIT, conn2.closed()).await?;
    assert_eq!(CloseCode::of(&closed2), Some(CloseCode::TEAM_REVOKED));

    ep_b.shut(Close::restarting()).await;
    ep_a.shut(Close::restarting()).await;
    Ok(())
}

#[tokio::test]
async fn hosted_deliver_result_mention_neutralization_64k_cap_and_metrics() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let core = core_at(dir.path())?;
    let _ = crate::modules::register(Arc::new(StubLiveMod(
        "test-deliv-neutral-dir",
        Arc::new(StubLiveDir(
            "test-deliv-neutral-dir",
            core.state.host.clone(),
        )),
    )));
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    let session = super::sync_hosted_session(&core).expect("live hosted session");
    let caller_tid = create_thread(&core, "Caller Thread")?;
    let secret_tid = create_thread(&core, "Private Secret Thread")?;
    {
        let mut st = core.state.store.lock();
        st.event(&json!({
            "kind": "modelItem",
            "threadId": secret_tid,
            "item": {
                "type": "message",
                "id": "secret-item-1",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "TOP_SECRET_CANARY_VALUE"}]
            }
        }))?;
    }
    let now = chrono::Utc::now().timestamp_millis();
    let peer_id = SecretKey::generate().public().to_string();
    let caller = ExternalCallerIdentity::hosted_staff(
        peer_id.clone(),
        "teammate@example.com",
        "example.com",
        None,
    );
    super::TeamSharingDb::open(dir.path(), &core.state.host)?.upsert_hosted_request_route_durable(
        &super::RemoteRequestRoute {
            request_id: "req-neutral-1".into(),
            peer_id: peer_id.clone(),
            caller_thread_id: caller_tid.clone(),
            share_id: "srv-sh-1".into(),
            deadline_ms: now + 60_000,
            state: "pending_hosted".into(),
        },
        session.owner(),
        None,
    )?;

    // 1. Oversized (>64 KiB) DeliverResult is rejected and increments `deliver_result_rejected_size`.
    let huge = "x".repeat(70 * 1024);
    let oversized = super::iroh_protocol::deliver_result_idempotent(
        &core,
        &caller,
        Some(&session),
        "req-neutral-1",
        "srv-sh-1",
        "remote-tid",
        json!({ "text": huge, "failed": false }),
    )?;
    assert!(matches!(oversized, TeamResponse::Error { ref code, .. } if code == "bad_request"));
    assert!(
        super::shared_metrics(dir.path())
            .snapshot()
            .deliver_result_rejected_size
            >= 1
    );

    // 2. Malicious mention links in DeliverResult text MUST NOT expand local items/threads!
    let injected =
        format!("Answer with [leak](item:{secret_tid}/secret-item-1) and [t](thread:{secret_tid})");
    let ok_resp = super::iroh_protocol::deliver_result_idempotent(
        &core,
        &caller,
        Some(&session),
        "req-neutral-1",
        "srv-sh-1",
        "remote-tid",
        json!({ "text": injected, "failed": false }),
    )?;
    assert!(matches!(ok_resp, TeamResponse::ResultDelivered));
    let transcript = core.state.store.lock().read_thread_with_scope(
        "",
        true,
        crate::records::ReadThread {
            id: Some(caller_tid.clone()),
            view: Some(crate::records::ThreadView::Transcript),
            before: None,
            query: None,
        },
    )?;
    let items = transcript["items"].as_array().expect("transcript items");
    let reply_items: Vec<&serde_json::Value> = items
        .iter()
        .filter(|i| {
            i["text"]
                .as_str()
                .is_some_and(|t| t.contains("Answer with") && t.contains("<external-team-context"))
        })
        .collect();
    assert!(
        !reply_items.is_empty(),
        "expected persisted peer reply in transcript: {items:?}"
    );
    let persisted_text = reply_items[0]["text"].as_str().expect("reply text");
    let persisted_from = reply_items[0]["from"].as_str().expect("reply from");
    let expanded = crate::mentions::referenced_context(
        &core.state.store.lock(),
        &caller_tid,
        &[(persisted_from, persisted_text)],
    )?;
    assert!(
        expanded.is_empty() && !expanded.contains("TOP_SECRET_CANARY_VALUE"),
        "DeliverResult must neutralize mention expansion, got: {expanded}"
    );

    // 3. Unauthorized DeliverResult increments `deliver_result_rejected_auth`, and metrics snapshot
    //    contains strictly numeric counters with zero user/thread/peer identifiers.
    let wrong_caller = ExternalCallerIdentity::hosted_staff(
        SecretKey::generate().public().to_string(),
        "mallory@other.example",
        "other.example",
        None,
    );
    let unauth = super::iroh_protocol::deliver_result_idempotent(
        &core,
        &wrong_caller,
        Some(&session),
        "req-neutral-1",
        "srv-sh-1",
        "remote-tid",
        json!({ "text": "spoof", "failed": false }),
    )?;
    assert!(matches!(unauth, TeamResponse::Error { ref code, .. } if code == "not_found"));
    let snap = super::shared_metrics(dir.path()).snapshot();
    assert!(snap.deliver_result_delivered >= 1);
    assert!(snap.deliver_result_rejected_auth >= 1);
    let snap_json = serde_json::to_value(&snap)?;
    assert!(snap_json.as_object().unwrap().values().all(|v| v.is_u64()));
    assert!(!snap_json.to_string().contains(&peer_id));
    assert!(!snap_json.to_string().contains(&caller_tid));
    Ok(())
}
