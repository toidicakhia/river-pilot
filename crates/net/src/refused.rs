//! Leaves a relay that refuses this endpoint. iroh stays with the relay that
//! answers its questions about the network best, even if that relay does not
//! let it connect.

use std::{collections::VecDeque, convert::Infallible, future::pending, sync::Arc, time::Duration};

use iroh::{RelayConfig, Watcher as _};
use tokio::time::{Instant, sleep_until};
use tracing::info;

/// How long a relay stays off the list. It may refuse for minutes, or until
/// the next day.
pub(crate) const LEFT_FOR: Duration = Duration::from_secs(60 * 60);
/// How long none is left once all of them refused.
pub(crate) const PAUSE: Duration = Duration::from_secs(5 * 60);
/// How long without any relay until all that were left come back early. That
/// happens at most once per pause.
pub(crate) const ALONE_FOR: Duration = Duration::from_secs(60);

/// Runs beside `endpoint`, which uses `relays`. Only a relay's own answer
/// counts as a refusal: iroh deals with one that does not answer.
pub(crate) async fn leave(
    endpoint: iroh::Endpoint,
    relays: Vec<Arc<RelayConfig>>,
    left_for: Duration,
    pause: Duration,
    alone_for: Duration,
) -> Infallible {
    if relays.len() < 2 {
        return pending().await;
    }
    let mut status = endpoint.home_relay_status();
    // Each with when it comes back, the earliest first.
    let mut left: VecDeque<(Instant, Arc<RelayConfig>)> = VecDeque::new();
    let mut stay_until = Instant::now();
    // Since when it has had no relay, or has had one fewer to try.
    let mut alone = None;
    let mut early_from = Instant::now();
    loop {
        let now = Instant::now();
        let early = alone.map(|since: Instant| (since + alone_for).max(early_from));
        if !left.is_empty() && early.is_some_and(|early| early <= now) {
            info!("no relay is connected; trying all again");
            left.iter_mut().for_each(|(back, _)| *back = now);
            early_from = now + pause;
        }
        while let Some((_, relay)) = left.pop_front_if(|(back, _)| *back <= now) {
            endpoint.insert_relay(relay.url.clone(), relay).await;
        }
        let back = left.front();
        let back = back.map(|(back, _)| early.map_or(*back, |early| early.min(*back)));
        let status = tokio::select! {
            updated = status.updated() => match updated {
                Ok(status) => status,
                Err(_) => return pending().await,
            },
            // Until iroh tries again, it goes on reporting the last refusal,
            // which must not count twice.
            () = sleep_until(back.unwrap_or(now)), if back.is_some() => continue,
        };
        let now = Instant::now();
        let connected = status.iter().any(|relay| relay.is_connected());
        alone = (!connected).then(|| alone.unwrap_or(now));
        let refused = status.into_iter().find_map(|relay| {
            relay.auth_denied_reason()?;
            let place = relays.iter().position(|known| known.url == *relay.url())?;
            (!left.iter().any(|(_, left)| left.url == *relay.url())).then_some(place)
        });
        if let Some(place) = refused
            && stay_until <= now
        {
            // Neither its address nor its reason: that text is a stranger's.
            let relay = format!("relay {} of {}", place + 1, relays.len());
            if left.len() + 1 < relays.len() {
                info!("{relay} refused this computer; using another for an hour");
                endpoint.remove_relay(&relays[place].url).await;
                left.push_back((now + left_for, relays[place].clone()));
                alone = Some(now);
            } else {
                info!("{relay} refused this computer, as all others did; trying all again");
                for (_, relay) in left.drain(..) {
                    endpoint.insert_relay(relay.url.clone(), relay).await;
                }
                stay_until = now + pause;
            }
        }
    }
}
