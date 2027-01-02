use std::{path::Path, sync::Arc};

use anyhow::Result;
use parking_lot::Mutex;
use river_pilot_harness::{
    Event,
    item::{Content, Message, MessageTag, Role},
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::{
    action::Actor,
    agent::emit,
    app::{Core, Events, Install, NoopPlatform, State},
    config::Config,
    model::{Item, ItemKind, ItemState, RuntimeEvent, Status, ToolInfo, Workspace},
    records::{ReadThread, ThreadView},
    session::Request,
    state::StateQuery,
    store::Store,
};

#[derive(Default)]
struct Capture(Mutex<Vec<(String, Value)>>);

impl Events for Capture {
    fn emit(&self, name: &str, payload: Value) -> Result<()> {
        self.0.lock().push((name.to_owned(), payload));
        Ok(())
    }
}

fn workspace(path: &Path) -> Workspace {
    Workspace {
        cwd: path.to_string_lossy().into_owned(),
        repository: None,
        branch: None,
        head: None,
        dirty: false,
        observed_at: String::new(),
        remote: None,
    }
}

fn make_core(root: &Path) -> Result<(Core, String)> {
    let mut store = Store::open(root)?;
    let id = uuid::Uuid::new_v4().to_string();
    store.create(&id, "Live running items test", workspace(root))?;
    let state = Arc::new(State::new(
        Install {
            root: root.to_path_buf(),
            resource_dir: root.to_path_buf(),
            system_config_dir: root.to_path_buf(),
            version: "test".into(),
        },
        store,
        Config::default(),
        None,
    )?);
    Ok((
        Core::new(state, Arc::new(Capture::default()), Arc::new(NoopPlatform)),
        id,
    ))
}

fn make_ui_item(
    thread_id: &str,
    id: &str,
    kind: ItemKind,
    text: &str,
    state: ItemState,
    tool: Option<ToolInfo>,
) -> Item {
    Item {
        id: id.to_owned(),
        thread_id: thread_id.to_owned(),
        kind,
        text: text.to_owned(),
        state,
        request: None,
        tool,
        at: None,
        done_at: None,
        attachments: Vec::new(),
        answer_to: None,
        message: None,
        from: None,
        interrupted_at: None,
        display: Default::default(),
        notification: false,
        answers: None,
        needs: Vec::new(),
        reply: false,
        reply_to: None,
        unacked: None,
        scheduled: false,
        to: None,
        peer: None,
        awaits_read: false,
        read_at: None,
    }
}

#[tokio::test]
async fn all_readers_resolve_newer_live_running_item_and_preserve_invariants() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (core, tid) = make_core(root.path())?;
    core.state.store.lock().event(&json!({
        "kind": "status", "threadId": tid, "status": "running", "turn": true
    }))?;
    crate::projector::reconcile(&core, std::slice::from_ref(&tid))?;
    crate::projector::backfill(&core)?;

    let reply_id = "reply-1";
    let reason_id = "reason-1";
    let call_id = "call-1";
    emit(
        &core,
        &tid,
        RuntimeEvent::Item {
            item: Box::new(make_ui_item(
                &tid,
                reply_id,
                ItemKind::Assistant,
                "db-reply",
                ItemState::Running,
                None,
            )),
        },
    );
    emit(
        &core,
        &tid,
        RuntimeEvent::Item {
            item: Box::new(make_ui_item(
                &tid,
                reason_id,
                ItemKind::Reasoning,
                "db-reason",
                ItemState::Running,
                None,
            )),
        },
    );
    emit(
        &core,
        &tid,
        RuntimeEvent::Item {
            item: Box::new(make_ui_item(
                &tid,
                call_id,
                ItemKind::Tool,
                "write_file {\"path\":\"a",
                ItemState::Running,
                Some(ToolInfo {
                    name: "write_file".into(),
                    arguments: json!("{\"path\":\"a"),
                    output: Some("db-output".into()),
                    exit_code: None,
                    exec_trace: None,
                }),
            )),
        },
    );
    crate::turn_rows::catch_up(&core, &tid)?;

    let db_reply_seq: i64 = core.state.reader.lock().conn.query_row(
        "SELECT seq FROM items WHERE thread_id=?1 AND id=?2",
        rusqlite::params![&tid, reply_id],
        |row| row.get(0),
    )?;
    let db_call_seq: i64 = core.state.reader.lock().conn.query_row(
        "SELECT seq FROM items WHERE thread_id=?1 AND id=?2",
        rusqlite::params![&tid, call_id],
        |row| row.get(0),
    )?;
    let db_reply = core.state.reader.lock().item(&tid, reply_id)?.unwrap();
    let db_reason = core.state.reader.lock().item(&tid, reason_id)?.unwrap();
    let db_call = core.state.reader.lock().item(&tid, call_id)?.unwrap();
    let reply_rev = db_reply["rev"].as_u64().unwrap();
    let reason_rev = db_reason["rev"].as_u64().unwrap();
    let call_rev = db_call["rev"].as_u64().unwrap();

    // Install newer in-memory live copies (rev = db_rev + 10) with bogus/missing `seq`
    // to prove `resolve` always preserves the DB row's authoritative `seq`.
    let live_reply_text = "newer live reply text from memory with chunking payload";
    let live_reason_text = "newer live reasoning text from memory";
    let live_call_args = "{\"path\":\"src/lib.rs\",\"content\":\"live";
    let live_call_text = format!("write_file {live_call_args}");

    let mut live_reply = db_reply.clone();
    live_reply["text"] = json!(live_reply_text);
    live_reply["rev"] = json!(reply_rev + 10);
    live_reply["seq"] = json!(999_999);
    core.state
        .agent
        .live_running
        .set(&tid, reply_id, 1, live_reply);

    let mut live_reason = db_reason.clone();
    live_reason["text"] = json!(live_reason_text);
    live_reason["rev"] = json!(reason_rev + 10);
    core.state
        .agent
        .live_running
        .set(&tid, reason_id, 1, live_reason);

    let mut live_call = db_call.clone();
    live_call["text"] = json!(live_call_text);
    live_call["tool"]["arguments"] = json!(live_call_args);
    live_call["rev"] = json!(call_rev + 10);
    core.state
        .agent
        .live_running
        .set(&tid, call_id, 1, live_call);

    // Reader 1: `sync::turns` (`full = true`, rows-mode second desktop window).
    let turns_full =
        crate::sync::answer(&core, "turns", json!({"threadId": tid, "full": true})).await?;
    let shown_reply = turns_full["entries"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|e| {
            e["row"]["body"]["entries"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .find(|entry| entry["id"] == reply_id)
        .expect("reply in turns(full=true)");
    assert_eq!(shown_reply["text"], live_reply_text);
    assert_eq!(shown_reply["rev"], reply_rev + 10);
    assert_eq!(shown_reply["seq"], db_reply_seq);

    // `sync::turns` (`full = false`) keeps running text blank as designed.
    let turns_compact =
        crate::sync::answer(&core, "turns", json!({"threadId": tid, "full": false})).await?;
    let compact_reply = turns_compact["entries"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|e| {
            e["row"]["body"]["entries"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .find(|entry| entry["id"] == reply_id)
        .expect("reply in turns(full=false)");
    assert_eq!(compact_reply["text"], "");

    // Reader 2: `session::transcript_page_with_stale` (legacy desktop + phone transcript_page).
    let page = crate::session::transcript_page_with_stale(&core, tid.clone(), None, true).await?;
    let page_items = page["items"].as_array().unwrap();
    let page_reply = page_items.iter().find(|i| i["id"] == reply_id).unwrap();
    assert_eq!(page_reply["text"], live_reply_text);
    assert_eq!(page_reply["seq"], db_reply_seq);
    assert_eq!(
        page_items.iter().find(|i| i["id"] == reason_id).unwrap()["text"],
        live_reason_text
    );
    assert_eq!(
        page_items.iter().find(|i| i["id"] == call_id).unwrap()["text"],
        live_call_text
    );

    // Reader 3: `Request::TranscriptRange` (both span expand and single-item findItem).
    let range = crate::session::handle(
        &core,
        Actor::User,
        Request::TranscriptRange {
            thread_id: tid.clone(),
            from: Some(0),
            through: None,
            item: None,
            lean: false,
        },
    )
    .await?;
    assert_eq!(
        range["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == reason_id)
            .unwrap()["text"],
        live_reason_text
    );
    let found = crate::session::handle(
        &core,
        Actor::User,
        Request::TranscriptRange {
            thread_id: tid.clone(),
            from: None,
            through: None,
            item: Some(reply_id.into()),
            lean: false,
        },
    )
    .await?;
    assert_eq!(found["items"][0]["text"], live_reply_text);
    assert_eq!(found["items"][0]["seq"], db_reply_seq);

    // Reader 4: `Request::ItemsSince` (both `items_since` and `items_page`, peer catch-up).
    let since = crate::session::handle(
        &core,
        Actor::User,
        Request::ItemsSince {
            thread_id: tid.clone(),
            after_seq: 0,
            refresh: Vec::new(),
            gone_after: None,
            confirm: Vec::new(),
            limit_bytes: None,
            changed: false,
        },
    )
    .await?;
    let since_reply = since["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == reply_id)
        .unwrap();
    assert_eq!(since_reply["text"], live_reply_text);
    assert_eq!(since_reply["seq"], db_reply_seq);
    let paged = crate::session::handle(
        &core,
        Actor::User,
        Request::ItemsSince {
            thread_id: tid.clone(),
            after_seq: 0,
            refresh: Vec::new(),
            gone_after: None,
            confirm: Vec::new(),
            limit_bytes: Some(1 << 20),
            changed: false,
        },
    )
    .await?;
    assert_eq!(
        paged["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == reply_id)
            .unwrap()["text"],
        live_reply_text
    );

    // Reader 5: `remote_control` `"body"` (full + byte-range chunking) and `"items"` headers.
    let body_text = crate::remote_control::answer(
        &core,
        "body",
        json!({"threadId": tid, "itemId": reply_id, "part": "text", "offset": 0}),
    )
    .await?;
    assert_eq!(body_text["text"], live_reply_text);
    assert_eq!(body_text["bytes"], live_reply_text.len());
    // Chunked read over live text: offset > 0 + limitBytes (>= MIN_BYTES=1024) + next + hash.
    let chunked_live_text = "chunked-live-body-".repeat(90); // 1620 B > 1024 B MIN_BYTES
    let mut chunked_live = db_reply.clone();
    chunked_live["text"] = json!(chunked_live_text);
    chunked_live["rev"] = json!(reply_rev + 11);
    core.state
        .agent
        .live_running
        .set(&tid, reply_id, 1, chunked_live);
    let chunk1 = crate::remote_control::answer(
        &core,
        "body",
        json!({"threadId": tid, "itemId": reply_id, "part": "text", "offset": 0, "limitBytes": 1024}),
    )
    .await?;
    let next = chunk1["next"].as_u64().expect("chunk1 has next offset");
    let chunk2 = crate::remote_control::answer(
        &core,
        "body",
        json!({"threadId": tid, "itemId": reply_id, "part": "text", "offset": next}),
    )
    .await?;
    assert_eq!(
        format!(
            "{}{}",
            chunk1["text"].as_str().unwrap(),
            chunk2["text"].as_str().unwrap()
        ),
        chunked_live_text
    );
    assert_eq!(chunk1["hash"], chunk2["hash"]);
    assert_eq!(chunk1["bytes"], chunked_live_text.len());
    assert!(chunk2["next"].is_null());
    // Restore original short live_reply_text for subsequent assertions.
    let mut restored_live = db_reply.clone();
    restored_live["text"] = json!(live_reply_text);
    restored_live["rev"] = json!(reply_rev + 10);
    core.state
        .agent
        .live_running
        .set(&tid, reply_id, 1, restored_live);

    // `Part::Output` is unaffected by live text.
    let body_output = crate::remote_control::answer(
        &core,
        "body",
        json!({"threadId": tid, "itemId": call_id, "part": "output", "offset": 0}),
    )
    .await?;
    assert_eq!(body_output["text"], "db-output");

    // `remote_control` `"items"` (`item_pages::headers_with_live`) resolves live `tool.arguments`
    // and `rev` while `turns::entry` keeps running `text` blanked.
    let headers = crate::remote_control::answer(
        &core,
        "items",
        json!({"threadId": tid, "from": 0, "through": db_call_seq + 10}),
    )
    .await?;
    let call_header = headers["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == call_id)
        .expect("call header in items");
    assert_eq!(call_header["tool"]["arguments"], live_call_args);
    assert_eq!(call_header["tool"]["outputBytes"], "db-output".len());
    assert!(call_header["tool"].get("output").is_none());
    assert_eq!(call_header["rev"], call_rev + 10);
    assert_eq!(call_header["text"], "");

    // Reader 6: `Store::read_thread(view=transcript)`, `Store::item`, and `state::last_messages_by_thread`.
    let read_tx = core.state.reader.lock().read_thread(
        "",
        ReadThread {
            id: Some(tid.clone()),
            view: Some(ThreadView::Transcript),
            before: None,
            query: None,
        },
    )?;
    assert_eq!(
        read_tx["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == reply_id)
            .unwrap()["text"],
        live_reply_text
    );
    assert_eq!(
        core.state.reader.lock().item(&tid, reply_id)?.unwrap()["text"],
        live_reply_text
    );
    let sidebar = core
        .state
        .reader
        .lock()
        .sidebar_scoped(StateQuery::default(), false)?;
    let sidebar_thread = sidebar["threads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == tid)
        .expect("thread in sidebar");
    assert_eq!(
        sidebar_thread["lastMessage"]["excerpt"], live_reply_text,
        "state::last_messages_by_thread must see live running assistant text"
    );

    // Readers 7–10: All four open-item snapshot/pull readers resolve live running `tool` items.
    let startup = core.state.reader.lock().startup_snapshot()?;
    let startup_call = startup["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == call_id)
        .expect("running tool in startup_snapshot");
    assert_eq!(startup_call["text"], live_call_text);
    assert_eq!(startup_call["tool"]["arguments"], live_call_args);
    assert_eq!(startup_call["seq"], db_call_seq);

    let phone_snap = core.state.reader.lock().phone_live_snapshot()?;
    let phone_call = phone_snap
        .items
        .iter()
        .find(|i| i["id"] == call_id)
        .expect("running tool in phone_live_snapshot");
    assert_eq!(phone_call["text"], live_call_text);
    assert_eq!(phone_call["tool"]["arguments"], live_call_args);
    assert_eq!(phone_call["seq"], db_call_seq);

    let (generation, _) = core.state.reader.lock().retired_change_seqs()?;
    let snap_since = crate::session::handle(
        &core,
        Actor::User,
        Request::SnapshotSince {
            generation: generation.clone(),
            after: 0,
            refresh: vec![tid.clone()],
            need_digests: None,
            repos_digest: None,
        },
    )
    .await?;
    let snap_since_call = snap_since["openItems"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == call_id)
        .expect("running tool in SnapshotSince.openItems");
    assert_eq!(snap_since_call["text"], live_call_text);
    assert_eq!(snap_since_call["tool"]["arguments"], live_call_args);
    assert_eq!(snap_since_call["seq"], db_call_seq);

    let dir = crate::sync::answer(&core, "sync", json!({"replica": true, "boot": ""})).await?;
    let thread_row = dir["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["tbl"] == "thread" && e["key"] == tid)
        .expect("thread entry in sync boot");
    let sync_call = thread_row["row"]["openItems"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == call_id)
        .expect("running tool in sync thread_entry openItems");
    assert_eq!(sync_call["text"], live_call_text);
    assert_eq!(sync_call["tool"]["arguments"], live_call_args);
    assert_eq!(sync_call["seq"], db_call_seq);

    // Byte-limit boundaries with a large resolved live item:
    // (1) `items_page`: DB rows are small, but resolved live item pushes page over limit -> `more == true`.
    let huge_text = "x".repeat(4096);
    let mut huge_live = db_reason.clone();
    huge_live["text"] = json!(huge_text);
    huge_live["rev"] = json!(reason_rev + 30);
    core.state
        .agent
        .live_running
        .set(&tid, reason_id, 1, huge_live);
    let tight_page = core.state.reader.lock().items_page(&tid, 0, 2000)?;
    assert_eq!(
        tight_page["more"], true,
        "items_page must account for resolved live item byte size"
    );
    assert_eq!(
        tight_page["items"].as_array().unwrap().len(),
        1,
        "items_page stops before the oversized resolved live item"
    );

    // (2) `sync::turns(full=true)` byte-limit truncation with a large resolved live item.
    let tight_turns = crate::sync::answer(
        &core,
        "turns",
        json!({"threadId": tid, "full": true, "limitBytes": 2000}),
    )
    .await?;
    assert!(
        tight_turns["entries"].as_array().unwrap().len() <= 1,
        "turns(full=true) respects limitBytes after resolving live running items"
    );

    // Monotonicity & safety guards inside `LiveRunningItems::resolve`:
    // (a) Strictly older and equal live `rev` never overwrite DB copy.
    for stale_rev in [reply_rev.saturating_sub(1), reply_rev] {
        let mut stale_live = db_reply.clone();
        stale_live["text"] = json!("stale rev");
        stale_live["rev"] = json!(stale_rev);
        core.state
            .agent
            .live_running
            .set(&tid, reply_id, 1, stale_live);
        assert_eq!(
            core.state.reader.lock().item(&tid, reply_id)?.unwrap()["text"],
            "db-reply"
        );
    }

    // (b) Non-running live entry never replaces a running DB row.
    let mut non_running_live = db_reply.clone();
    non_running_live["state"] = json!("complete");
    non_running_live["text"] = json!("fake complete");
    non_running_live["rev"] = json!(reply_rev + 50);
    core.state
        .agent
        .live_running
        .set(&tid, reply_id, 1, non_running_live);
    assert_eq!(
        core.state.reader.lock().item(&tid, reply_id)?.unwrap()["text"],
        "db-reply"
    );

    // (c) Inherited item (`originThreadId` non-null) is never replaced — in both `resolve`
    //     and `item_pages::body_with_live` — and malformed non-integer `$.rev` never errors.
    let mut newer_live = db_reply.clone();
    newer_live["text"] = json!("should not touch inherited");
    newer_live["rev"] = json!(reply_rev + 60);
    core.state
        .agent
        .live_running
        .set(&tid, reply_id, 1, newer_live.clone());
    let mut inherited_probe = db_reply.clone();
    inherited_probe["originThreadId"] = json!("parent-thread");
    core.state
        .agent
        .live_running
        .resolve(Some(&tid), std::slice::from_mut(&mut inherited_probe));
    assert_eq!(inherited_probe["text"], "db-reply");

    {
        let store = core.state.store.lock();
        store.conn.execute(
            "INSERT INTO items(thread_id, id, seq, body) VALUES(?1, ?2, 9001, ?3)",
            rusqlite::params![
                &tid,
                "inherited-running",
                json!({
                    "id": "inherited-running",
                    "threadId": tid,
                    "originThreadId": "parent-thread",
                    "kind": "assistant",
                    "state": "running",
                    "text": "from-parent",
                    "rev": 1
                })
                .to_string()
            ],
        )?;
        store.conn.execute(
            "INSERT INTO items(thread_id, id, seq, body) VALUES(?1, ?2, 9002, ?3)",
            rusqlite::params![
                &tid,
                "bad-rev-running",
                json!({
                    "id": "bad-rev-running",
                    "threadId": tid,
                    "kind": "assistant",
                    "state": "running",
                    "text": "bad-rev-db",
                    "rev": "not-an-integer"
                })
                .to_string()
            ],
        )?;
    }
    core.state.agent.live_running.set(
        &tid,
        "inherited-running",
        1,
        json!({"id":"inherited-running","threadId":tid,"kind":"assistant","state":"running","text":"live-override","rev":999}),
    );
    let inherited_body = crate::remote_control::answer(
        &core,
        "body",
        json!({"threadId": tid, "itemId": "inherited-running", "part": "text", "offset": 0}),
    )
    .await?;
    assert_eq!(
        inherited_body["text"], "from-parent",
        "body_with_live must preserve resolve's originThreadId guard"
    );
    let bad_rev_body = crate::remote_control::answer(
        &core,
        "body",
        json!({"threadId": tid, "itemId": "bad-rev-running", "part": "text", "offset": 0}),
    )
    .await?;
    assert_eq!(
        bad_rev_body["text"], "bad-rev-db",
        "body_with_live must not error on malformed non-integer rev"
    );

    // (d) Complete DB row clears live_running unconditionally (even if live_rev > written_rev)
    //     and `resolve` refuses to downgrade a complete row even if stale live data is re-injected.
    let before_complete = core.state.agent.live_running.len();
    emit(
        &core,
        &tid,
        RuntimeEvent::Item {
            item: Box::new(make_ui_item(
                &tid,
                reply_id,
                ItemKind::Assistant,
                "finished reply",
                ItemState::Complete,
                None,
            )),
        },
    );
    assert_eq!(
        core.state.agent.live_running.len(),
        before_complete - 1,
        "completing reply_id must unconditionally remove its live_running entry even when live_rev > written_rev"
    );
    assert!(
        core.state.reader.lock().item(&tid, reply_id)?.unwrap()["state"] == "complete",
        "reply_id must be complete"
    );
    newer_live["rev"] = json!(u64::MAX - 1);
    core.state
        .agent
        .live_running
        .set(&tid, reply_id, 1, newer_live);
    let after_complete = core.state.reader.lock().item(&tid, reply_id)?.unwrap();
    assert_eq!(after_complete["state"], "complete");
    assert_eq!(after_complete["text"], "finished reply");
    Ok(())
}

#[tokio::test]
async fn live_running_map_clears_across_write_retry_delegating_session_end_and_abort() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (core, tid) = make_core(root.path())?;
    core.state.store.lock().event(&json!({
        "kind": "status", "threadId": tid, "status": "running", "turn": true
    }))?;

    // 1. Running update clears entries with rev <= written_rev, and KEEPS strictly newer live_rev.
    emit(
        &core,
        &tid,
        RuntimeEvent::Item {
            item: Box::new(make_ui_item(
                &tid,
                "m1",
                ItemKind::Assistant,
                "start",
                ItemState::Running,
                None,
            )),
        },
    );
    let mut older_live = core.state.reader.lock().item(&tid, "m1")?.unwrap();
    older_live["text"] = json!("older");
    older_live["rev"] = json!(1u64);
    core.state.agent.live_running.set(&tid, "m1", 1, older_live);
    assert_eq!(core.state.agent.live_running.len(), 1);
    emit(
        &core,
        &tid,
        RuntimeEvent::Item {
            item: Box::new(make_ui_item(
                &tid,
                "m1",
                ItemKind::Assistant,
                "start updated",
                ItemState::Running,
                None,
            )),
        },
    );
    assert_eq!(
        core.state.agent.live_running.len(),
        0,
        "update_running_item fast path must clear older live_running entry"
    );

    // Strictly newer live rev survives a running update with a smaller rev.
    let mut newer_live = core.state.reader.lock().item(&tid, "m1")?.unwrap();
    newer_live["text"] = json!("strictly newer");
    newer_live["rev"] = json!(u64::MAX - 1);
    core.state.agent.live_running.set(&tid, "m1", 1, newer_live);
    emit(
        &core,
        &tid,
        RuntimeEvent::Item {
            item: Box::new(make_ui_item(
                &tid,
                "m1",
                ItemKind::Assistant,
                "older running write",
                ItemState::Running,
                None,
            )),
        },
    );
    assert_eq!(
        core.state.agent.live_running.len(),
        1,
        "strictly newer live_rev must survive an older running write"
    );
    assert_eq!(
        core.state.reader.lock().item(&tid, "m1")?.unwrap()["text"],
        "strictly newer"
    );

    // 2. Retry { discarded } clears discarded live_running entries unconditionally.
    emit(
        &core,
        &tid,
        RuntimeEvent::Retry {
            retry: None,
            discarded: vec!["m1".into()],
        },
    );
    assert_eq!(
        core.state.agent.live_running.len(),
        0,
        "Retry discarded must clear live_running entry"
    );

    // 3. Settling statuses (Idle / Failed / Killed) clear live_running immediately outside a session.
    for settled in [Status::Idle, Status::Failed, Status::Killed] {
        core.state.store.lock().event(&json!({
            "kind": "status", "threadId": tid, "status": "running", "turn": true
        }))?;
        core.state.agent.live_running.set(
            &tid,
            "m-settle",
            1,
            json!({"id":"m-settle","threadId":tid,"kind":"assistant","state":"running","text":"live","rev":99}),
        );
        assert_eq!(core.state.agent.live_running.len(), 1);
        emit(
            &core,
            &tid,
            RuntimeEvent::Status {
                status: settled,
                turn: false,
                failed_on: None,
            },
        );
        assert_eq!(
            core.state.agent.live_running.len(),
            0,
            "non-busy status {settled:?} must clear live_running for the thread"
        );
    }

    // 4. Turn settling into `Status::Delegating` (open delegated child) must also clear
    //    live_running even though `Status::Delegating.busy()` is true and the session stays alive.
    let child_id = uuid::Uuid::new_v4().to_string();
    {
        let mut store = core.state.store.lock();
        let warp = store.create_warp("Delegating test warp")?;
        store.assign_warp(&tid, Some(&warp.id))?;
        store.create(&child_id, "Delegated child", workspace(root.path()))?;
        store.assign_warp(&child_id, Some(&warp.id))?;
        store.set_parent(&child_id, &tid)?;
        store.event(&json!({
            "kind": "status", "threadId": tid, "status": "running", "turn": true
        }))?;
    }
    let (tx_del, rx_del) = mpsc::channel(8);
    let fwd_del = tokio::spawn(crate::agent::forward(
        core.clone(),
        tid.clone(),
        11,
        0,
        100_000,
        80_000,
        rx_del,
    ));
    // Install a live entry for session 11 AND another for a hypothetical replacement session 12
    // so we prove BOTH Delegating clearing AND session-scoping inside `SESSION`.
    core.state.agent.live_running.set(
        &tid,
        "del-item",
        11,
        json!({"id":"del-item","threadId":tid,"kind":"assistant","state":"running","text":"live","rev":10}),
    );
    core.state.agent.live_running.set(
        &tid,
        "other-session-item",
        12,
        json!({"id":"other-session-item","threadId":tid,"kind":"assistant","state":"running","text":"other","rev":10}),
    );
    tx_del
        .send(Event::Status(river_pilot_harness::Status::Idle))
        .await?;
    // Wait for `Status::Delegating` to commit while session 11 is still alive (channel still open).
    for _ in 0..400 {
        if core.state.store.lock().thread(&tid)?.status == Status::Delegating {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(
        core.state.store.lock().thread(&tid)?.status,
        Status::Delegating
    );
    assert_eq!(
        core.state.agent.live_running.len(),
        1,
        "Status::Delegating must clear session 11's entry while leaving session 12 intact"
    );
    drop(tx_del);
    fwd_del.await?;
    core.state.agent.live_running.clear_session(&tid, 12);
    assert_eq!(core.state.agent.live_running.len(), 0);
    // Clear delegation so subsequent checks settle to Idle normally.
    core.state
        .store
        .lock()
        .finish_delegation(&child_id, Some(&tid))?;

    // 5. Aborting `forward_with` before `finish_session` still clears `live_running` via `ClearLiveSession`.
    let (tx_abort, rx_abort) = mpsc::channel(8);
    let fwd_abort = tokio::spawn(crate::agent::forward(
        core.clone(),
        tid.clone(),
        15,
        0,
        100_000,
        80_000,
        rx_abort,
    ));
    tokio::task::yield_now().await;
    core.state.agent.live_running.set(
        &tid,
        "aborted-item",
        15,
        json!({"id":"aborted-item","threadId":tid,"kind":"assistant","state":"running","text":"live","rev":10}),
    );
    core.state.agent.live_running.set(
        &tid,
        "survivor-item",
        16,
        json!({"id":"survivor-item","threadId":tid,"kind":"assistant","state":"running","text":"live","rev":10}),
    );
    fwd_abort.abort();
    let _ = fwd_abort.await;
    drop(tx_abort);
    assert_eq!(
        core.state.agent.live_running.len(),
        1,
        "aborted forward task must clear only its own session 15, leaving session 16 intact"
    );
    core.state.agent.live_running.clear_session(&tid, 16);
    assert_eq!(core.state.agent.live_running.len(), 0);

    // 6. Behavior-neutral check on a normal streaming turn: settles to Idle identically.
    core.state.store.lock().event(&json!({
        "kind": "status", "threadId": tid, "status": "running", "turn": true
    }))?;
    let epoch = core.state.agent.kill_epoch(&tid);
    let (tx2, rx2) = mpsc::channel(8);
    let fwd2 = tokio::spawn(crate::agent::forward(
        core.clone(),
        tid.clone(),
        19,
        epoch,
        100_000,
        80_000,
        rx2,
    ));
    tx2.send(Event::ItemAdded(river_pilot_harness::Item::Message(
        Message {
            kind: MessageTag::Message,
            role: Role::Assistant,
            content: vec![Content::output_text("hello")],
            phase: None,
            native_step: None,
            id: Some("normal-item-2".into()),
        },
    )))
    .await?;
    tx2.send(Event::Status(river_pilot_harness::Status::Idle))
        .await?;
    drop(tx2);
    fwd2.await?;
    assert_eq!(
        core.state.store.lock().thread(&tid)?.status,
        Status::Idle,
        "behavior-neutral: streaming turn settles to Idle identically"
    );
    assert_eq!(core.state.agent.live_running.len(), 0);
    Ok(())
}
