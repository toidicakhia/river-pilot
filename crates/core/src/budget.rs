//! Per-thread and per-warp token budgets from `budgets.toml`.
//!
//! After the model call that records usage, `enforce` warns once at the soft
//! threshold and pauses the thread (and its queue) when a hard limit is met.
//! The user sees a Needs-you card explaining how to raise the limit and
//! resume. Budgets only count model tokens; tool output and prompt caching are
//! priced by the provider as usual.

use std::{collections::HashSet, sync::LazyLock};

use parking_lot::Mutex;

use crate::{app::Core, delegation::PeerKind};

static WARNED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);

pub(crate) async fn enforce(
    core: &Core,
    thread_id: &str,
    thread_total: u64,
    warp: Option<(String, u64)>,
) {
    let budgets = core.state.config.lock().budgets;
    if budgets.max_thread_tokens == 0 && budgets.max_warp_tokens == 0 {
        return;
    }
    let warn_percent = budgets.warn_percent.min(100) as u64;
    let mut hard = Vec::new();
    let mut warnings = Vec::new();

    if budgets.max_thread_tokens > 0 {
        let limit = budgets.max_thread_tokens;
        if thread_total >= limit {
            hard.push(format!("thread used {thread_total} of {limit} tokens"));
        } else if warn_percent > 0
            && thread_total.saturating_mul(100) >= limit.saturating_mul(warn_percent)
        {
            let key = format!("thread:{thread_id}:{limit}:{warn_percent}");
            if WARNED.lock().insert(key) {
                warnings.push(format!(
                    "this thread has used {thread_total} of {limit} tokens ({warn_percent}% warning threshold)"
                ));
            }
        }
    }
    if let Some((warp_id, total)) = warp.as_ref()
        && budgets.max_warp_tokens > 0
    {
        let limit = budgets.max_warp_tokens;
        if *total >= limit {
            hard.push(format!("warp used {total} of {limit} tokens"));
        } else if warn_percent > 0
            && total.saturating_mul(100) >= limit.saturating_mul(warn_percent)
        {
            let key = format!("warp:{warp_id}:{limit}:{warn_percent}");
            if WARNED.lock().insert(key) {
                warnings.push(format!(
                    "this warp has used {total} of {limit} tokens ({warn_percent}% warning threshold)"
                ));
            }
        }
    }

    if !warnings.is_empty() {
        let mut events = Vec::new();
        {
            let mut store = core.state.store.lock();
            if store.thread(thread_id).is_ok() {
                for warning in warnings {
                    let text = format!(
                        "Token budget warning: {warning}. Finish up soon, or raise maxThreadTokens/maxWarpTokens in budgets.toml beside config.toml."
                    );
                    if let Ok(event) =
                        store.post_peer(thread_id, "script:budget", None, PeerKind::Message, &text)
                    {
                        events.push(event);
                    }
                }
            }
        }
        for event in events {
            crate::delegation::emit_peers(core, thread_id, std::slice::from_ref(&event));
        }
    }

    if hard.is_empty() {
        return;
    }
    let reason = hard.join("; ");
    if let Err(error) = crate::action::stop_for_budget(core, thread_id).await {
        crate::errors::internal(
            core,
            Some(thread_id),
            "Stopping a thread at its token budget failed",
            &error,
        );
    }
    let text = format!(
        "Thread stopped because it reached its token budget ({reason}). Raise maxThreadTokens or maxWarpTokens in budgets.toml beside config.toml, then Resume the thread."
    );
    crate::errors::needs_you(core, "Token budget reached", &text);
}

#[cfg(test)]
mod tests {
    use anyhow::Result;

    use super::*;

    #[tokio::test]
    async fn budget_warns_once_then_pauses_at_the_limit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let core = crate::projector_tests::core(dir.path())?;
        let id = crate::projector_tests::thread(&core, "Budgeted")?;
        core.state.config.lock().budgets = crate::config::Budgets {
            max_thread_tokens: 100,
            max_warp_tokens: 0,
            warn_percent: 50,
        };
        enforce(&core, &id, 50, None).await;
        {
            let mut store = core.state.store.lock();
            let (peers, _) = store.take_peers(&id, None)?;
            assert_eq!(peers.len(), 1, "one warning at the soft threshold");
        }
        // A second call above the warning threshold adds no second note.
        enforce(&core, &id, 60, None).await;
        {
            let mut store = core.state.store.lock();
            let (peers, _) = store.take_peers(&id, None)?;
            assert!(peers.is_empty(), "warning is posted once");
        }
        enforce(&core, &id, 100, None).await;
        let store = core.state.store.lock();
        assert!(store.thread(&id)?.queue_paused);
        drop(store);
        assert!(
            core.state
                .notices
                .lock()
                .iter()
                .any(|notice| notice.title == "Token budget reached")
        );
        core.state.agent.shutdown();
        Ok(())
    }
}
