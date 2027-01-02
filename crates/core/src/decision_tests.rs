use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::OriginalUri,
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::{get, post},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

use crate::{
    app::{Core, Events, Install, NoopPlatform, State},
    config::{Config, DecisionApi, DecisionModel},
    decision::{
        self, APPROVAL_TEXT_MAX, ApprovalReview, DECISION_TIMEOUT, DecisionReply, INSTRUCTIONS_MAX,
        REASON_MAX, USER_REQUEST_MAX, parse_reply, review_hook,
    },
    model::{ApprovalRule, Status, Workspace},
    provider::Provider,
    store::Store,
};

struct Quiet;

impl Events for Quiet {
    fn emit(&self, _name: &str, _payload: Value) -> Result<()> {
        Ok(())
    }
}

fn provider(id: &str, api: &str, base_url: &str) -> Provider {
    serde_json::from_value(json!({"id": id, "api": api, "baseUrl": base_url})).unwrap()
}

fn core_for(root: &TempDir, providers: Vec<Provider>, decision: DecisionModel) -> Result<Core> {
    let state = State::new(
        Install {
            root: root.path().into(),
            resource_dir: root.path().into(),
            system_config_dir: root.path().into(),
            version: "test".into(),
        },
        Store::open(root.path())?,
        Config::default(),
        None,
    )?;
    {
        let mut config = state.config.lock();
        config.providers = providers;
        config.decision = decision;
    }
    Ok(Core::new(
        Arc::new(state),
        Arc::new(Quiet),
        Arc::new(NoopPlatform),
    ))
}

fn thread(core: &Core, root: &std::path::Path) -> Result<String> {
    let id = uuid::Uuid::new_v4().to_string();
    let mut store = core.state.store.lock();
    store.create(
        &id,
        "Thread",
        Workspace {
            cwd: root.to_string_lossy().into_owned(),
            repository: None,
            branch: None,
            head: None,
            dirty: false,
            observed_at: String::new(),
            remote: None,
        },
    )?;
    store.patch(json!({
        "id": id,
        "title": "Fix the build",
        "instructions": "Run tests inside the workspace."
    }))?;
    store.event(&json!({
        "kind": "item",
        "threadId": id,
        "item": {"id": "latest-user", "threadId": id, "kind": "user", "state": "complete", "text": "Please run cargo test."}
    }))?;
    store.event(&json!({
        "kind": "item",
        "threadId": id,
        "item": {"id": "secret-tool", "threadId": id, "kind": "tool", "state": "complete", "text": "other-thread-secret-marker"}
    }))?;
    let mut row = store.thread(&id)?;
    row.status = Status::Running;
    store.save_thread(&row)?;
    Ok(id)
}

fn tool_call(
    core: &Core,
    thread: &str,
    name: &str,
    class: river_pilot_harness::Class,
) -> JoinHandle<bool> {
    let core = core.clone();
    let thread = thread.to_owned();
    let request = river_pilot_harness::Approval {
        id: name.to_owned(),
        call_id: format!("call-{name}"),
        tool: "bash".to_owned(),
        arguments: json!({"command": "cargo test"}),
        class,
    };
    let epoch = core.state.agent.kill_epoch(&thread);
    tokio::spawn(async move {
        crate::agent::with_session_for_test(&thread, epoch, async {
            core.state
                .agent
                .tool_approval(&core, &thread, request)
                .await
        })
        .await
    })
}

async fn asked(core: &Core, thread: &str, id: &str) -> Value {
    for _ in 0..2000 {
        let item = {
            let store = core.state.store.lock();
            crate::store::rows(
                &store.conn,
                "SELECT body FROM items WHERE thread_id=?1 AND json_extract(body,'$.id')=?2 AND json_extract(body,'$.state')='pending'",
                [thread, id],
            )
            .unwrap()
            .pop()
        };
        if let Some(item) = item {
            return item;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("{id} never asked");
}

async fn settled(call: JoinHandle<bool>) -> bool {
    tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .expect("the call was answered")
        .unwrap()
}

type Served = (String, HeaderMap, Value);

struct Stand {
    url: String,
    posted: mpsc::UnboundedReceiver<(Served, oneshot::Sender<StatusCode>)>,
    task: JoinHandle<()>,
}

impl Drop for Stand {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn stand(models: &'static [&'static str], reply: &'static str) -> Result<Stand> {
    let (tx, posted) = mpsc::unbounded_channel();
    let answer = move |OriginalUri(uri): OriginalUri,
                       headers: HeaderMap,
                       Json(body): Json<Value>| {
        let tx = tx.clone();
        async move {
            let path = uri.path().to_owned();
            let (release, wait) = oneshot::channel::<StatusCode>();
            tx.send(((path.clone(), headers, body), release)).unwrap();
            let status = wait.await.unwrap();
            if !status.is_success() {
                return (status, String::new()).into_response();
            }
            if path.ends_with("/decisions") {
                return (
                    status,
                    [(header::CONTENT_TYPE, "application/json")],
                    reply.to_owned(),
                )
                    .into_response();
            }
            let events = if path.ends_with("/chat/completions") {
                let chunk = json!({
                    "id": "chatcmpl-decision",
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {"role": "assistant", "content": reply}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4}
                });
                format!("data: {chunk}\n\ndata: [DONE]\n\n")
            } else if path.ends_with("/responses") {
                let item = json!({"type":"message","role":"assistant","id":"a","content":[{"type":"output_text","text":reply}]});
                let events = vec![
                    json!({"type":"response.output_item.done","item":item}),
                    json!({"type":"response.completed","response":{"id":"r"}}),
                ];
                events
                    .into_iter()
                    .map(|event| format!("data: {event}\n\n"))
                    .collect::<String>()
            } else {
                let events = vec![
                    json!({"type":"message_start","message":{"id":"m","usage":{"input_tokens":2}}}),
                    json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":reply}}),
                    json!({"type":"content_block_stop","index":0}),
                    json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}),
                    json!({"type":"message_stop"}),
                ];
                events
                    .into_iter()
                    .map(|event| format!("data: {event}\n\n"))
                    .collect::<String>()
            };
            (
                status,
                [(header::CONTENT_TYPE, "text/event-stream")],
                events,
            )
                .into_response()
        }
    };
    let list_models = move || async move {
        Json(json!({
            "data": models.iter().map(|id| json!({"id": id, "owned_by": "vendor"})).collect::<Vec<_>>(),
            "models": models.iter().map(|id| json!({"name": id, "supportedGenerationMethods": ["generateContent"]})).collect::<Vec<_>>(),
        }))
    };
    let app = Router::new()
        .route("/v1/models", get(list_models))
        .route("/v1/chat/completions", post(answer.clone()))
        .route("/v1/responses", post(answer.clone()))
        .route("/v1/decisions", post(answer.clone()))
        .route("/v1/messages", post(answer));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/v1", listener.local_addr()?);
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Ok(Stand { url, posted, task })
}

async fn next_posted(stand: &mut Stand) -> Result<(Served, oneshot::Sender<StatusCode>)> {
    tokio::time::timeout(Duration::from_secs(5), stand.posted.recv())
        .await
        .context("a decision request was sent")?
        .context("the stand closed")
}

#[test]
fn only_exact_json_allow_or_ask_with_a_short_reason_is_accepted() {
    assert_eq!(
        parse_reply(Some(
            r#"{"decision":"allow","reason":"Runs cargo test in the workspace"}"#
        )),
        DecisionReply::Allow {
            reason: "Runs cargo test in the workspace".to_owned()
        }
    );
    assert_eq!(
        parse_reply(Some(r#"{"decision":"ask","reason":"Touches the network"}"#)),
        DecisionReply::Ask
    );
    // Control characters are removed, and whitespace is normalized.
    assert_eq!(
        parse_reply(Some(
            "{\"decision\":\"allow\",\"reason\":\"  Runs\\n\\t cargo test  \"}"
        )),
        DecisionReply::Allow {
            reason: "Runs cargo test".to_owned()
        }
    );
    let long_ok = "a".repeat(REASON_MAX);
    let allow = |reason: String| format!(r#"{{"decision":"allow","reason":"{reason}"}}"#);
    assert!(matches!(
        parse_reply(Some(&allow(long_ok))),
        DecisionReply::Allow { .. }
    ));
    let too_long = allow("a".repeat(REASON_MAX + 1));
    let cases: [Option<&str>; 14] = [
        None,
        Some(""),
        Some("   "),
        Some("allow"),
        Some("{}"),
        Some(r#"{"decision":"allow"}"#),
        Some(r#"{"decision":"allow","reason":""}"#),
        Some(r#"{"decision":"allow","reason":"   "}"#),
        Some(r#"{"decision":"allow","reason":"ok","extra":1}"#),
        Some(r#"{"decision":"allow","reason":"ok"} trailing"#),
        Some("```json\n{\"decision\":\"allow\",\"reason\":\"ok\"}\n```"),
        Some(r#"{"decision":"decline","reason":"no"}"#),
        Some(r#"{"decision":"ALLOW","reason":"ok"}"#),
        Some(too_long.as_str()),
    ];
    for raw in cases {
        assert_eq!(parse_reply(raw), DecisionReply::Ask, "{:?}", raw);
    }
    // Unicode is counted in characters, not bytes.
    let unicode_ok = allow("é".repeat(REASON_MAX));
    assert!(matches!(
        parse_reply(Some(unicode_ok.as_str())),
        DecisionReply::Allow { .. }
    ));
}

#[test]
fn a_decisions_api_reply_allows_only_a_confident_allow_choice() {
    let allow = |probability: f64| {
        format!(
            r#"{{"answers":[{{"type":"choice","name":"decision","choice":"allow","probabilities":[{{"value":"allow","probability":{probability}}},{{"value":"ask","probability":{}}}]}}]}}"#,
            1.0 - probability
        )
    };
    assert_eq!(
        decision::parse_decisions_reply(&allow(0.97)),
        Ok(DecisionReply::Allow {
            reason: "Decisions API allow (probability 0.97)".to_owned()
        })
    );
    // A confident allow exactly at the threshold is enough; below it, the
    // answer leaves the request to the user.
    assert!(matches!(
        decision::parse_decisions_reply(&allow(decision::ALLOW_PROBABILITY_MIN)),
        Ok(DecisionReply::Allow { .. })
    ));
    for probability in [0.79, 0.543, 0.0] {
        assert_eq!(
            decision::parse_decisions_reply(&allow(probability)),
            Ok(DecisionReply::Ask),
            "{probability}"
        );
    }
    let ask = r#"{"answers":[{"type":"choice","name":"decision","choice":"ask","probabilities":[{"value":"allow","probability":0.02},{"value":"ask","probability":0.98}]}]}"#;
    assert_eq!(decision::parse_decisions_reply(ask), Ok(DecisionReply::Ask));
    // The answer named `decision` is the one read, wherever it sits.
    let named = r#"{"answers":[{"type":"choice","name":"other","choice":"ask","probabilities":[{"value":"ask","probability":0.99}]},{"type":"choice","name":"decision","choice":"allow","probabilities":[{"value":"allow","probability":0.99}]}]}"#;
    assert!(matches!(
        decision::parse_decisions_reply(named),
        Ok(DecisionReply::Allow { .. })
    ));
    for raw in [
        "",
        "not json",
        "{}",
        r#"{"answers":[]}"#,
        r#"{"answers":[{"type":"predicate","name":"decision","probability":0.99}]}"#,
        r#"{"answers":[{"type":"choice","name":"decision","choice":"allow"}]}"#,
        r#"{"answers":[{"type":"choice","name":"decision","choice":"allow","probabilities":[{"value":"ask","probability":0.99}]}]}"#,
        r#"{"answers":[{"type":"choice","name":"decision","choice":true,"probabilities":[{"value":"allow","probability":0.99}]}]}"#,
    ] {
        assert!(decision::parse_decisions_reply(raw).is_err(), "{raw}");
    }
}

#[test]
fn a_tool_name_is_taken_only_from_grantable_tool_approvals() {
    assert_eq!(
        decision::approval_tool_name(Some(ApprovalRule::Shell), "bash\n{\"command\":\"ls\"}"),
        Some("bash".to_owned())
    );
    assert_eq!(
        decision::approval_tool_name(
            Some(ApprovalRule::Edits),
            "edit_file\n{\"path\":\"src/main.rs\"}"
        ),
        Some("edit_file".to_owned())
    );
    assert_eq!(
        decision::approval_tool_name(Some(ApprovalRule::SimulatorAction), "Install an app"),
        None
    );
    assert_eq!(
        decision::approval_tool_name(Some(ApprovalRule::Shell), "not a tool name!\n{}"),
        None
    );
    assert_eq!(decision::approval_tool_name(None, "bash\n{}"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn payload_carries_only_bounded_context_and_refuses_oversized_requests() -> Result<()> {
    let root = tempfile::tempdir()?;
    let core = core_for(&root, Vec::new(), DecisionModel::default())?;
    let thread = thread(&core, root.path())?;
    // A long latest message is excerpted, keeping its beginning and end.
    let long = format!("BEGIN-{}-END", "x".repeat(USER_REQUEST_MAX * 2));
    core.state.store.lock().event(&json!({
        "kind": "item",
        "threadId": thread,
        "item": {"id": "long-user", "threadId": thread, "kind": "user", "state": "complete", "text": long}
    }))?;
    let review = ApprovalReview {
        thread_id: thread.clone(),
        item_id: format!("{thread}:r"),
        generation: 1,
        rule: ApprovalRule::Shell,
        text: "bash\n{\"command\":\"cargo test\"}".to_owned(),
        tool: Some("bash".to_owned()),
    };
    let payload = decision::approval_payload(&core, &review)?.expect("payload");
    let value: Value = serde_json::from_str(&payload)?;
    assert_eq!(value["kind"], "approval");
    assert_eq!(value["rule"], "shell");
    assert_eq!(value["request"], review.text);
    assert_eq!(value["thread"]["title"], "Fix the build");
    assert_eq!(
        value["thread"]["workspace"],
        root.path().to_string_lossy().as_ref()
    );
    assert_eq!(value["instructions"], "Run tests inside the workspace.");
    let user = value["userRequest"].as_str().unwrap();
    assert!(user.starts_with("BEGIN-"), "{user}");
    assert!(user.ends_with("-END"), "{user}");
    assert!(user.len() <= USER_REQUEST_MAX, "{}", user.len());
    assert!(!payload.contains("other-thread-secret-marker"));
    assert!(!payload.contains("secret-tool"));

    // An approval text over the cap is not sent.
    let oversized = ApprovalReview {
        text: "x".repeat(APPROVAL_TEXT_MAX + 1),
        ..review.clone()
    };
    assert!(decision::approval_payload(&core, &oversized)?.is_none());
    // Instructions over the cap are not sent.
    let instructions = "i".repeat(INSTRUCTIONS_MAX + 1);
    core.state
        .store
        .lock()
        .patch(json!({"id": thread, "instructions": instructions}))?;
    assert!(decision::approval_payload(&core, &review)?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn decision_model_allows_a_routine_shell_approval_without_a_thread_grant() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut server = stand(
        &["gpt-main"],
        r#"{"decision":"allow","reason":"Runs tests in the workspace"}"#,
    )
    .await?;
    let core = core_for(
        &root,
        vec![provider("chat", "chat", &server.url)],
        DecisionModel {
            model: "chat/gpt-main".into(),
            approvals: true,
            ..DecisionModel::default()
        },
    )?;
    let thread = thread(&core, root.path())?;
    let watch = review_hook::watch(&thread);
    let call = tool_call(
        &core,
        &thread,
        "run-tests",
        river_pilot_harness::Class::Shell,
    );
    let item = asked(&core, &thread, &format!("{thread}:run-tests")).await;
    assert_eq!(item["state"], "pending");
    assert_eq!(item["request"]["reason"], "shell");
    // The approval card is recorded before the model answers, and the call is
    // not finished while the decision is in flight.
    assert!(!call.is_finished());
    let ((path, _, body), release) = next_posted(&mut server).await?;
    assert_eq!(path, "/v1/chat/completions");
    assert_eq!(body["model"], "gpt-main");
    assert_eq!(body["stream"], true);
    assert_eq!(body["max_tokens"], 768);
    assert!(body.get("prompt_cache_key").is_none());
    assert!(body.get("tools").is_none());
    assert_eq!(body["messages"][0]["role"], "system");
    assert!(
        body["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("decision model for River Pilot")
    );
    let payload: Value = serde_json::from_str(body["messages"][1]["content"].as_str().unwrap())?;
    assert_eq!(payload["kind"], "approval");
    assert_eq!(payload["rule"], "shell");
    assert!(payload["request"].as_str().unwrap().contains("bash"));
    assert!(payload["request"].as_str().unwrap().contains("cargo test"));
    assert_eq!(payload["thread"]["title"], "Fix the build");
    assert_eq!(
        payload["thread"]["workspace"],
        root.path().to_string_lossy().as_ref()
    );
    assert_eq!(payload["userRequest"], "Please run cargo test.");
    assert_eq!(payload["instructions"], "Run tests inside the workspace.");
    assert!(!body.to_string().contains("other-thread-secret-marker"));
    let _ = release.send(StatusCode::OK);
    assert!(settled(call).await);
    tokio::time::timeout(Duration::from_secs(5), watch).await??;

    let store = core.state.store.lock();
    let item = crate::store::rows(
        &store.conn,
        "SELECT body FROM items WHERE thread_id=?1 AND json_extract(body,'$.id')=?2",
        [&thread, &format!("{thread}:run-tests")],
    )?
    .pop()
    .expect("resolved item");
    assert_eq!(item["state"], "resolved");
    assert_eq!(item["text"], "Approved by decision model");
    assert!(store.thread(&thread)?.allowed.is_empty());
    let journal = crate::store::rows(
        &store.conn,
        "SELECT data FROM journal WHERE thread_id=?1 AND kind='decision_model'",
        [&thread],
    )?;
    assert_eq!(journal.len(), 1);
    assert_eq!(journal[0]["tool"], "bash");
    assert_eq!(journal[0]["rule"], "shell");
    assert_eq!(journal[0]["reason"], "Runs tests in the workspace");
    assert!(!journal[0].to_string().contains("cargo test"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_manual_decision_model_is_asked_on_the_decisions_api() -> Result<()> {
    let decisions_allow = r#"{"answers":[{"type":"choice","name":"decision","choice":"allow","probabilities":[{"value":"allow","probability":0.97},{"value":"ask","probability":0.03}],"confidence":0.89}],"model":"pplx-decider-v1.3"}"#;
    for (reference, api, sent_model, name) in [
        (
            "chat/codiv/pplx-decider-v1.3",
            DecisionApi::Auto,
            "codiv/pplx-decider-v1.3",
            "manual",
        ),
        (
            "chat/gpt-main",
            DecisionApi::Decisions,
            "gpt-main",
            "forced",
        ),
    ] {
        let root = tempfile::tempdir()?;
        let mut server = stand(&["gpt-main"], decisions_allow).await?;
        let core = core_for(
            &root,
            vec![provider("chat", "chat", &server.url)],
            DecisionModel {
                model: reference.into(),
                approvals: true,
                api,
            },
        )?;
        let thread = thread(&core, root.path())?;
        let watch = review_hook::watch(&thread);
        let call = tool_call(&core, &thread, name, river_pilot_harness::Class::Shell);
        asked(&core, &thread, &format!("{thread}:{name}")).await;
        let ((path, _, body), release) = next_posted(&mut server).await?;
        assert_eq!(path, "/v1/decisions", "{reference}");
        assert_eq!(body["model"], sent_model, "{reference}");
        assert_eq!(body["questions"][0]["type"], "choice");
        assert_eq!(body["questions"][0]["name"], "decision");
        let choices: Vec<&str> = body["questions"][0]["choices"]
            .as_array()
            .expect("choices")
            .iter()
            .map(|choice| choice["value"].as_str().unwrap())
            .collect();
        assert_eq!(choices, ["allow", "ask"]);
        let payload: Value = serde_json::from_str(body["input"].as_str().unwrap())?;
        assert_eq!(payload["kind"], "approval");
        assert_eq!(payload["rule"], "shell");
        assert!(payload["request"].as_str().unwrap().contains("cargo test"));
        assert_eq!(payload["thread"]["title"], "Fix the build");
        assert_eq!(payload["userRequest"], "Please run cargo test.");
        assert_eq!(payload["instructions"], "Run tests inside the workspace.");
        assert!(!body.to_string().contains("other-thread-secret-marker"));
        let _ = release.send(StatusCode::OK);
        assert!(settled(call).await);
        tokio::time::timeout(Duration::from_secs(5), watch).await??;
        let store = core.state.store.lock();
        let item = crate::store::rows(
            &store.conn,
            "SELECT body FROM items WHERE thread_id=?1 AND json_extract(body,'$.id')=?2",
            [&thread, &format!("{thread}:{name}")],
        )?
        .pop()
        .expect("resolved item");
        assert_eq!(item["state"], "resolved");
        assert_eq!(item["text"], "Approved by decision model");
        assert!(store.thread(&thread)?.allowed.is_empty());
        let journal = crate::store::rows(
            &store.conn,
            "SELECT data FROM journal WHERE thread_id=?1 AND kind='decision_model'",
            [&thread],
        )?;
        assert_eq!(journal.len(), 1);
        assert_eq!(journal[0]["tool"], "bash");
        assert_eq!(journal[0]["rule"], "shell");
        assert_eq!(
            journal[0]["reason"],
            "Decisions API allow (probability 0.97)"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn low_confidence_or_failed_decisions_api_replies_leave_the_user_in_charge() -> Result<()> {
    for (status, reply) in [
        (
            StatusCode::OK,
            r#"{"answers":[{"type":"choice","name":"decision","choice":"allow","probabilities":[{"value":"allow","probability":0.54},{"value":"ask","probability":0.46}]}]}"#,
        ),
        (
            StatusCode::OK,
            r#"{"answers":[{"type":"choice","name":"decision","choice":"ask","probabilities":[{"value":"allow","probability":0.01},{"value":"ask","probability":0.99}]}]}"#,
        ),
        (StatusCode::OK, "{}"),
        (StatusCode::INTERNAL_SERVER_ERROR, ""),
    ] {
        let root = tempfile::tempdir()?;
        let mut server = stand(&["gpt-main"], reply).await?;
        let core = core_for(
            &root,
            vec![provider("chat", "chat", &server.url)],
            DecisionModel {
                model: "chat/codiv/pplx-decider-v1.3".into(),
                approvals: true,
                ..DecisionModel::default()
            },
        )?;
        let thread = thread(&core, root.path())?;
        let watch = review_hook::watch(&thread);
        let call = tool_call(
            &core,
            &thread,
            "run-tests",
            river_pilot_harness::Class::Shell,
        );
        asked(&core, &thread, &format!("{thread}:run-tests")).await;
        let ((path, _, _), release) = next_posted(&mut server).await?;
        assert_eq!(path, "/v1/decisions");
        let _ = release.send(status);
        tokio::time::timeout(Duration::from_secs(5), watch).await??;
        assert!(!call.is_finished(), "{status} {reply}");
        // The user can still answer the pending approval.
        core.state
            .agent
            .approve_in(&thread, &format!("{thread}:run-tests"), true)?;
        assert!(settled(call).await, "{status} {reply}");
        let store = core.state.store.lock();
        let item = crate::store::rows(
            &store.conn,
            "SELECT body FROM items WHERE thread_id=?1 AND json_extract(body,'$.id')=?2",
            [&thread, &format!("{thread}:run-tests")],
        )?
        .pop()
        .unwrap();
        assert_eq!(item["text"], "Approved");
        let journal = crate::store::rows(
            &store.conn,
            "SELECT data FROM journal WHERE thread_id=?1 AND kind='decision_model'",
            [&thread],
        )?;
        assert!(journal.is_empty(), "{status} {reply}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_responses_provider_gets_no_store_cache_or_tools() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut server = stand(
        &["gpt-main"],
        r#"{"decision":"allow","reason":"Runs tests in the workspace"}"#,
    )
    .await?;
    let core = core_for(
        &root,
        vec![provider("stand", "responses", &server.url)],
        DecisionModel {
            model: "stand/gpt-main".into(),
            approvals: true,
            ..DecisionModel::default()
        },
    )?;
    let thread = thread(&core, root.path())?;
    let watch = review_hook::watch(&thread);
    let call = tool_call(
        &core,
        &thread,
        "run-tests",
        river_pilot_harness::Class::Shell,
    );
    asked(&core, &thread, &format!("{thread}:run-tests")).await;
    let ((path, _, body), release) = next_posted(&mut server).await?;
    assert_eq!(path, "/v1/responses");
    assert_eq!(body["model"], "gpt-main");
    assert_eq!(body["store"], false);
    assert!(body.get("prompt_cache_key").is_none());
    assert_eq!(body["tools"], json!([]));
    assert_eq!(body["max_output_tokens"], 768);
    assert_eq!(body["include"], json!([]));
    let payload = body["input"]
        .as_array()
        .expect("input items")
        .iter()
        .filter_map(|item| {
            item["content"]
                .as_array()?
                .iter()
                .filter_map(|part| part["text"].as_str())
                .find_map(|text| serde_json::from_str::<Value>(text).ok())
        })
        .find(|value| value["kind"] == "approval")
        .expect("approval payload in responses input");
    assert_eq!(payload["rule"], "shell");
    assert!(payload["request"].as_str().unwrap().contains("bash"));
    assert_eq!(payload["thread"]["title"], "Fix the build");
    assert!(!body.to_string().contains("other-thread-secret-marker"));
    let _ = release.send(StatusCode::OK);
    assert!(settled(call).await);
    tokio::time::timeout(Duration::from_secs(5), watch).await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ask_invalid_and_failed_decisions_leave_the_user_in_charge() -> Result<()> {
    for (status, reply) in [
        (
            StatusCode::OK,
            r#"{"decision":"ask","reason":"Needs a human"}"#,
        ),
        (
            StatusCode::OK,
            r#"{"decision":"allow","reason":"ok","extra":1}"#,
        ),
        (StatusCode::OK, "not json"),
        (StatusCode::INTERNAL_SERVER_ERROR, ""),
    ] {
        let root = tempfile::tempdir()?;
        let mut server = stand(&["gpt-main"], reply).await?;
        let core = core_for(
            &root,
            vec![provider("chat", "chat", &server.url)],
            DecisionModel {
                model: "chat/gpt-main".into(),
                approvals: true,
                ..DecisionModel::default()
            },
        )?;
        let thread = thread(&core, root.path())?;
        let watch = review_hook::watch(&thread);
        let call = tool_call(
            &core,
            &thread,
            "run-tests",
            river_pilot_harness::Class::Shell,
        );
        asked(&core, &thread, &format!("{thread}:run-tests")).await;
        let (_, release) = next_posted(&mut server).await?;
        let _ = release.send(status);
        tokio::time::timeout(Duration::from_secs(5), watch).await??;
        assert!(!call.is_finished(), "{status} {reply}");
        // The user can still answer the pending approval.
        core.state
            .agent
            .approve_in(&thread, &format!("{thread}:run-tests"), true)?;
        assert!(settled(call).await, "{status} {reply}");
        let store = core.state.store.lock();
        let item = crate::store::rows(
            &store.conn,
            "SELECT body FROM items WHERE thread_id=?1 AND json_extract(body,'$.id')=?2",
            [&thread, &format!("{thread}:run-tests")],
        )?
        .pop()
        .unwrap();
        assert_eq!(item["text"], "Approved");
        let journal = crate::store::rows(
            &store.conn,
            "SELECT data FROM journal WHERE thread_id=?1 AND kind='decision_model'",
            [&thread],
        )?;
        assert!(journal.is_empty(), "{status} {reply}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_user_answer_while_the_model_decides_wins_and_is_recorded_as_the_user() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut server = stand(
        &["gpt-main"],
        r#"{"decision":"allow","reason":"Runs tests"}"#,
    )
    .await?;
    let core = core_for(
        &root,
        vec![provider("chat", "chat", &server.url)],
        DecisionModel {
            model: "chat/gpt-main".into(),
            approvals: true,
            ..DecisionModel::default()
        },
    )?;
    let thread = thread(&core, root.path())?;
    let watch = review_hook::watch(&thread);
    let call = tool_call(
        &core,
        &thread,
        "run-tests",
        river_pilot_harness::Class::Shell,
    );
    asked(&core, &thread, &format!("{thread}:run-tests")).await;
    let (_, release) = next_posted(&mut server).await?;
    core.state
        .agent
        .approve_in(&thread, &format!("{thread}:run-tests"), true)?;
    assert!(settled(call).await);
    let _ = release.send(StatusCode::OK);
    tokio::time::timeout(Duration::from_secs(5), watch).await??;
    let store = core.state.store.lock();
    let item = crate::store::rows(
        &store.conn,
        "SELECT body FROM items WHERE thread_id=?1 AND json_extract(body,'$.id')=?2",
        [&thread, &format!("{thread}:run-tests")],
    )?
    .pop()
    .unwrap();
    assert_eq!(item["text"], "Approved");
    let journal = crate::store::rows(
        &store.conn,
        "SELECT data FROM journal WHERE thread_id=?1 AND kind='decision_model'",
        [&thread],
    )?;
    assert!(journal.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turning_the_setting_off_during_a_decision_leaves_the_approval_pending() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut server = stand(
        &["gpt-main"],
        r#"{"decision":"allow","reason":"Runs tests"}"#,
    )
    .await?;
    let core = core_for(
        &root,
        vec![provider("chat", "chat", &server.url)],
        DecisionModel {
            model: "chat/gpt-main".into(),
            approvals: true,
            ..DecisionModel::default()
        },
    )?;
    let thread = thread(&core, root.path())?;
    let watch = review_hook::watch(&thread);
    let call = tool_call(
        &core,
        &thread,
        "run-tests",
        river_pilot_harness::Class::Shell,
    );
    asked(&core, &thread, &format!("{thread}:run-tests")).await;
    let (_, release) = next_posted(&mut server).await?;
    core.state.config.lock().decision.approvals = false;
    let _ = release.send(StatusCode::OK);
    tokio::time::timeout(Duration::from_secs(5), watch).await??;
    assert!(!call.is_finished());
    core.state
        .agent
        .approve_in(&thread, &format!("{thread}:run-tests"), true)?;
    assert!(settled(call).await);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_decision_request_is_sent_for_grantable_only_guards_or_unconfigured_models() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let mut server = stand(
        &["gpt-main"],
        r#"{"decision":"allow","reason":"Runs tests"}"#,
    )
    .await?;
    let url = server.url.clone();

    // Non-grantable rules never reach a model.
    let core = core_for(
        &root,
        vec![provider("chat", "chat", &url)],
        DecisionModel {
            model: "chat/gpt-main".into(),
            approvals: true,
            ..DecisionModel::default()
        },
    )?;
    let thread = thread(&core, root.path())?;
    for rule in [
        ApprovalRule::RestrictedEdit,
        ApprovalRule::Share,
        ApprovalRule::External,
        ApprovalRule::SensitiveRead,
        ApprovalRule::RemoteSpawn,
        ApprovalRule::SimulatorDevice,
    ] {
        let review = ApprovalReview {
            thread_id: thread.clone(),
            item_id: format!("{thread}:{rule:?}"),
            generation: 1,
            rule,
            text: "something".to_owned(),
            tool: None,
        };
        decision::review_approval(&core, review).await;
        assert!(server.posted.try_recv().is_err(), "{rule:?}");
    }
    // Shared daemons never use a decision model.
    core.state.config.lock().shared_daemon.enabled = true;
    let review = ApprovalReview {
        thread_id: thread.clone(),
        item_id: format!("{thread}:shared"),
        generation: 1,
        rule: ApprovalRule::Shell,
        text: "bash\n{\"command\":\"cargo test\"}".to_owned(),
        tool: Some("bash".to_owned()),
    };
    decision::review_approval(&core, review).await;
    assert!(server.posted.try_recv().is_err());
    core.state.config.lock().shared_daemon.enabled = false;

    // An unlisted model is off when only chat is allowed; nothing is sent
    // and the user answers.
    core.state.config.lock().decision.model = "chat/not-listed".into();
    core.state.config.lock().decision.api = DecisionApi::Chat;
    let watch = review_hook::watch(&thread);
    let call = tool_call(
        &core,
        &thread,
        "unlisted",
        river_pilot_harness::Class::Shell,
    );
    asked(&core, &thread, &format!("{thread}:unlisted")).await;
    tokio::time::timeout(Duration::from_secs(5), watch).await??;
    assert!(server.posted.try_recv().is_err());
    core.state
        .agent
        .approve_in(&thread, &format!("{thread}:unlisted"), true)?;
    assert!(settled(call).await);

    // A model whose provider is not configured sends nothing either.
    core.state.config.lock().decision.api = DecisionApi::Auto;
    core.state.config.lock().decision.model = "missing/not-listed".into();
    let watch = review_hook::watch(&thread);
    let call = tool_call(
        &core,
        &thread,
        "no-provider",
        river_pilot_harness::Class::Shell,
    );
    asked(&core, &thread, &format!("{thread}:no-provider")).await;
    tokio::time::timeout(Duration::from_secs(5), watch).await??;
    assert!(server.posted.try_recv().is_err());
    core.state
        .agent
        .approve_in(&thread, &format!("{thread}:no-provider"), true)?;
    assert!(settled(call).await);
    core.state.config.lock().decision.api = DecisionApi::Auto;

    // Approvals off: nothing is sent and the user answers.
    core.state.config.lock().decision.model = "chat/gpt-main".into();
    core.state.config.lock().decision.approvals = false;
    let call = tool_call(&core, &thread, "off", river_pilot_harness::Class::Shell);
    asked(&core, &thread, &format!("{thread}:off")).await;
    assert!(server.posted.try_recv().is_err());
    core.state
        .agent
        .approve_in(&thread, &format!("{thread}:off"), true)?;
    assert!(settled(call).await);

    // A non-grantable tool class does not spawn a decision either.
    core.state.config.lock().decision.approvals = true;
    let call = tool_call(
        &core,
        &thread,
        "restricted",
        river_pilot_harness::Class::RestrictedEdit,
    );
    asked(&core, &thread, &format!("{thread}:restricted")).await;
    assert!(server.posted.try_recv().is_err());
    core.state
        .agent
        .approve_in(&thread, &format!("{thread}:restricted"), true)?;
    assert!(settled(call).await);
    Ok(())
}

#[test]
fn timeouts_stay_below_the_suggestion_budget() {
    assert!(DECISION_TIMEOUT >= Duration::from_secs(1));
    assert!(DECISION_TIMEOUT <= Duration::from_secs(10));
}
