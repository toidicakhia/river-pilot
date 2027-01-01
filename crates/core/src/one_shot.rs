//! One-shot, tool-less requests to a model outside any thread's turn: Tab
//! suggestions (`crate::next_message`) and the decision model
//! (`crate::decision`). A request goes only to a configured provider whose
//! model is listed now, with a credential pinned to the account it was
//! chosen under, and never keeps or ties anything to a conversation.

use std::sync::Arc;

use anyhow::Result;
use river_pilot_harness::{
    ChatClient, HttpClient, InteractionsClient, MessagesClient, RetryPolicy, SessionAuth,
};

use crate::{
    app::State,
    config::Config,
    provider::{Api, Provider},
    providers::{Accounts, Route},
};

/// A credential pinned for one request, and the identity it was pinned to;
/// neither for a provider whose credential names no account.
pub(crate) struct Pinned {
    pub session: Option<Arc<dyn SessionAuth>>,
    pub identity: Option<String>,
}

pub(crate) fn pin(accounts: &Accounts, provider: &Provider) -> Option<Pinned> {
    let Some(name) = provider.account() else {
        return Some(Pinned {
            session: None,
            identity: None,
        });
    };
    let account = accounts.get(name)?;
    if !account.pins() {
        return None;
    }
    let (session, identity) = account.pinned()?;
    Some(Pinned {
        session: Some(session),
        identity: Some(identity),
    })
}

/// The identity `provider`'s account would pin now (`Account::identity`).
pub(crate) fn identity(accounts: &Accounts, provider: &Provider) -> Option<String> {
    accounts.get(provider.account()?)?.identity()
}

/// Whether `provider` may serve a one-shot request: a Chat Completions
/// provider when `allow_chat` says so, and one whose credential needs no
/// sign-in, or names a ready account that can be pinned (`Account::pinned`),
/// so a request is never sent under another account than the one it was
/// asked under. Another sign-in is not offered until it can be pinned.
pub(crate) fn provider_can_answer(
    accounts: &Accounts,
    provider: &Provider,
    allow_chat: bool,
) -> bool {
    (allow_chat || provider.api != Api::Chat)
        && provider.account().is_none_or(|name| {
            accounts
                .get(name)
                .is_some_and(|account| account.pins() && account.ready())
        })
}

/// Whether `reference` runs at its plain context window: no window override
/// that sends another model id or header, which a one-shot request would not
/// send.
pub(crate) fn plain_window(config: &Config, reference: &str) -> bool {
    !config
        .model_info(reference)
        .windows
        .get(&config.window(reference, 0).to_string())
        .is_some_and(|over| over.header.is_some() || over.model_id.is_some())
}

/// Where a one-shot request for the model `reference` names goes now, or
/// `None` when it is not, or no longer, eligible: a saved model that a
/// sign-out, a changed listing or a hand edit made ineligible is off, never
/// another one.
pub(crate) async fn target<F>(
    state: &State,
    reference: &str,
    allow_chat: bool,
    eligible: F,
) -> Option<Route>
where
    F: Fn(&Config, &Provider, &str) -> bool,
{
    let config = state.config.lock().clone();
    let (provider, model) = crate::provider::split(&config.providers, reference)?;
    if !eligible(&config, provider, model) {
        return None;
    }
    if !provider_can_answer(&state.catalog.accounts, provider, allow_chat) {
        return None;
    }
    if !plain_window(&config, reference) {
        return None;
    }
    let listed = state.catalog.models(provider, false).await.ok()?;
    if !listed.iter().any(|entry| entry.id == model) {
        return None;
    }
    let route = state.catalog.route(&config, reference).await.ok()?;
    (route.provider == *provider && route.model == model).then_some(route)
}

/// The low reasoning effort for a request when the provider lists it; unset
/// lets the model choose its default.
pub(crate) fn supported_low_effort(route: &Route) -> Option<&'static str> {
    route
        .dialect
        .efforts
        .iter()
        .any(|effort| effort == "low")
        .then_some("low")
}

/// One tool-less text completion to `route`, with the pinned credential:
/// sent once, never refreshed or retried, its stream cut and its output
/// capped (`river_pilot_harness`'s `preview_text`).
pub(crate) async fn preview_text(
    route: &Route,
    session: Option<Arc<dyn SessionAuth>>,
    instructions: &str,
    input: String,
    effort: Option<&str>,
) -> Result<Option<String>> {
    let endpoint = route.provider.endpoint();
    let retry = RetryPolicy::default();
    let dialect = route.dialect.clone();
    match route.provider.api {
        Api::Responses => {
            HttpClient::new(endpoint, retry)?
                .with_extra_headers(route.provider.headers.iter())?
                .with_dialect(dialect)
                .with_session(session)
                .preview_text(&route.model, instructions, input, effort)
                .await
        }
        Api::Messages => {
            MessagesClient::new(endpoint, retry)?
                .with_extra_headers(route.provider.headers.iter())?
                .with_dialect(dialect)?
                .with_session(session)
                .preview_text(&route.model, instructions, input)
                .await
        }
        Api::Interactions => {
            InteractionsClient::new(endpoint, retry)?
                .with_extra_headers(route.provider.headers.iter())?
                .with_dialect(dialect)
                .with_session(session)
                .preview_text(&route.model, instructions, input, effort)
                .await
        }
        Api::Chat => {
            ChatClient::new(endpoint, retry)?
                .with_extra_headers(route.provider.headers.iter())?
                .with_dialect(dialect)
                .with_session(session)
                .preview_text(&route.model, instructions, input, effort)
                .await
        }
    }
}
