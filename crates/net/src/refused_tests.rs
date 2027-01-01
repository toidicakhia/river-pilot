//! With real relays on loopback, which refuse whoever the test says.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use iroh::{
    EndpointAddr, RelayConfig, RelayMap, RelayMode, RelayUrl, SecretKey, Watcher,
    endpoint::{RelayStatus, presets},
    test_utils::run_relay_server_with_access,
    tls::CaTlsConfig,
};
use iroh_relay::server::{Access, AccessControl, ClientRequest, Server};
use tokio::time::{Instant, sleep_until};

use crate::{
    endpoint::{Endpoint, Options},
    refused::{ALONE_FOR, LEFT_FOR, PAUSE, leave},
    settings::{Connections, Listen, Lookup, Relays},
};

#[derive(Debug, Default)]
struct Door {
    refuses: AtomicBool,
    /// Whoever comes hears neither yes nor no.
    holds: AtomicBool,
    refused: AtomicUsize,
}

impl AccessControl for Door {
    async fn on_connect(&self, _: &ClientRequest) -> Access {
        while self.holds.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if !self.refuses.load(Ordering::SeqCst) {
            return Access::Allow;
        }
        self.refused.fetch_add(1, Ordering::SeqCst);
        Access::Deny {
            reason: Some("refused by the test".into()),
        }
    }
}

struct Relay {
    door: Arc<Door>,
    url: RelayUrl,
    config: Arc<RelayConfig>,
    server: Option<Server>,
}

impl Relay {
    async fn start() -> Self {
        let door = Arc::new(Door::default());
        let relay = run_relay_server_with_access(false, door.clone()).await;
        let (map, url, server) = relay.expect("the test relay starts");
        let config = map.get(&url).expect("it is on its own map");
        Self {
            door,
            url,
            config,
            server: Some(server),
        }
    }

    /// Ends every connection, and takes none any more.
    async fn turns_away(&self, endpoint: iroh::EndpointId) {
        self.door.refuses.store(true, Ordering::SeqCst);
        self.disconnects(endpoint).await;
    }

    fn holds(&self, holds: bool) {
        self.door.holds.store(holds, Ordering::SeqCst);
    }

    async fn disconnects(&self, endpoint: iroh::EndpointId) {
        let server = self.server.as_ref().expect("it runs");
        let service = server.relay_service().expect("it serves relays");
        // It lets a device in a moment before it can end its connection.
        until(|| service.clients().disconnect(endpoint, None)).await;
    }

    async fn stops(&mut self) {
        let server = self.server.take().expect("it runs");
        within(server.shutdown()).await.expect("the relay stops");
    }
}

async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .expect("a step that should finish did not")
}

/// A computer that reaches anything only through these relays, and is
/// connected to one of them unless both refuse. With it, the list that iroh
/// uses, as it changes.
async fn computer(relays: &[Relay]) -> (iroh::Endpoint, RelayMap) {
    let map = RelayMap::from_iter(relays.iter().map(|relay| relay.config.clone()));
    let computer = iroh::Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Custom(map.clone()))
        .clear_ip_transports()
        .ca_tls_config(CaTlsConfig::insecure_skip_verify())
        .bind()
        .await
        .expect("the computer binds");
    (computer, map)
}

fn leaves(
    endpoint: &iroh::Endpoint,
    relays: &[Relay],
    left_for: Duration,
    pause: Duration,
    alone_for: Duration,
) -> impl Sized + use<> {
    let relays = relays.iter().map(|relay| relay.config.clone()).collect();
    let task = tokio::spawn(leave(endpoint.clone(), relays, left_for, pause, alone_for));
    struct Ends(tokio::task::JoinHandle<Infallible>);
    impl Drop for Ends {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    Ends(task)
}

/// Waits until it is connected to `relay` as its own.
async fn uses(mut status: impl Watcher<Value = Vec<RelayStatus>>, relay: &Relay) {
    within(async {
        while !status
            .get()
            .iter()
            .any(|now| *now.url() == relay.url && now.is_connected())
        {
            status.updated().await.expect("the endpoint is open");
        }
    })
    .await;
}

/// The relay it uses, and the other one.
fn used<'a>(at: &EndpointAddr, relays: &'a [Relay; 2]) -> (&'a Relay, &'a Relay) {
    let [first, second] = relays;
    match at.relay_urls().any(|url| *url == first.url) {
        true => (first, second),
        false => (second, first),
    }
}

async fn until(done: impl Fn() -> bool) {
    within(async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_daemons_endpoint_leaves_a_relay_that_refuses_it() {
    let mut relays = [Relay::start().await, Relay::start().await];
    // Then iroh cannot move by itself.
    relays[1].stops().await;
    let settings = Connections {
        relays: Relays::Custom(relays.iter().map(|relay| relay.url.clone()).collect()),
        lookup: Some(Lookup::None),
        listen: Listen::Addresses(vec![[127, 0, 0, 1].into()]),
        ..Default::default()
    };
    let mut options = Options::new(settings, SecretKey::generate());
    options.test.insecure_relay_tls = true;
    options.test.relay_only = true;
    let daemon = within(Endpoint::bind(options)).await;
    let daemon = daemon.expect("the endpoint binds");
    within(daemon.online()).await;
    let list = daemon.relay_map.clone().expect("it uses relays");
    relays[0].turns_away(daemon.id()).await;
    until(|| !list.contains(&relays[0].url)).await;
    assert!(list.contains(&relays[1].url));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_computer_leaves_a_relay_that_refuses_it_and_comes_back() {
    let relays = [Relay::start().await, Relay::start().await];
    let (computer, list) = computer(&relays).await;
    let left_for = Duration::from_secs(10);
    let _leaves = leaves(&computer, &relays, left_for, PAUSE, Duration::from_secs(6));
    within(computer.online()).await;
    let at = computer.addr();
    let (first, other) = used(&at, &relays);
    first.turns_away(computer.id()).await;
    until(|| !list.contains(&first.url)).await;
    let left = Instant::now();
    uses(computer.home_relay_status(), other).await;
    assert!(list.contains(&other.url));
    // The timer puts it back without anyone's doing, but not early: the
    // computer has a relay.
    first.door.refuses.store(false, Ordering::SeqCst);
    until(|| list.contains(&first.url)).await;
    assert!(left.elapsed() > Duration::from_secs(8));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_refusal_does_not_count_again_once_the_relay_is_back() {
    let mut relays = [Relay::start().await, Relay::start().await];
    // Then iroh goes on trying the relay that refuses, less and less often.
    relays[1].stops().await;
    let (computer, list) = computer(&relays).await;
    let left_for = Duration::from_secs(8);
    let _leaves = leaves(&computer, &relays, left_for, PAUSE, ALONE_FOR);
    within(computer.online()).await;
    let first = &relays[0];
    first.turns_away(computer.id()).await;
    until(|| !list.contains(&first.url)).await;
    let back = Instant::now() + left_for;
    sleep_until(back - Duration::from_millis(500)).await;
    first.door.refuses.store(false, Ordering::SeqCst);
    sleep_until(back + Duration::from_secs(1)).await;
    uses(computer.home_relay_status(), first).await;
    assert!(list.contains(&first.url));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_that_does_not_answer_stays_on_the_list() {
    let mut relays = [Relay::start().await, Relay::start().await];
    let (computer, list) = computer(&relays).await;
    let _leaves = leaves(&computer, &relays, LEFT_FOR, PAUSE, ALONE_FOR);
    within(computer.online()).await;
    let first = used(&computer.addr(), &relays).0.url.clone();
    let gone = relays.iter_mut().find(|relay| relay.url == first);
    gone.expect("it uses one of them").stops().await;
    // iroh tries it many times meanwhile.
    for _ in 0..25 {
        assert!(list.contains(&first));
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_list_is_never_empty_when_every_relay_refuses() {
    let relays = [Relay::start().await, Relay::start().await];
    for relay in &relays {
        relay.door.refuses.store(true, Ordering::SeqCst);
    }
    let (computer, list) = computer(&relays).await;
    let _leaves = leaves(&computer, &relays, LEFT_FOR, PAUSE, ALONE_FOR);
    let refused = |relay: &Relay| relay.door.refused.load(Ordering::SeqCst) > 0;
    let all_listed = || relays.iter().all(|relay| list.contains(&relay.url));
    until(|| relays.iter().all(refused) && all_listed()).await;
    // None is left again at once, though they go on refusing.
    for _ in 0..25 {
        assert!(all_listed());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // And the computer is back once one of them lets it in.
    for relay in &relays {
        relay.door.refuses.store(false, Ordering::SeqCst);
    }
    within(computer.online()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_any_relay_it_tries_the_one_it_left_early_but_only_once() {
    let mut relays = [Relay::start().await, Relay::start().await];
    let (computer, list) = computer(&relays).await;
    let alone_for = Duration::from_secs(6);
    let _leaves = leaves(&computer, &relays, LEFT_FOR, PAUSE, alone_for);
    within(computer.online()).await;
    if used(&computer.addr(), &relays).0.url == relays[1].url {
        relays.swap(0, 1);
    }
    let [first, other] = &mut relays;
    first.turns_away(computer.id()).await;
    until(|| !list.contains(&first.url)).await;
    // Else it could be left again before anyone sees it back.
    first.holds(true);
    uses(computer.home_relay_status(), other).await;
    // The rule sees that connection, too, before it ends.
    tokio::time::sleep(Duration::from_millis(500)).await;
    other.stops().await;
    let stopped = Instant::now();
    until(|| list.contains(&first.url)).await;
    // iroh goes on trying the other one, which must not start the time again.
    let most = alone_for + Duration::from_secs(4);
    assert!((alone_for / 2..most).contains(&stopped.elapsed()));
    // A new refusal counts at once.
    first.holds(false);
    until(|| !list.contains(&first.url)).await;
    let end = Instant::now() + alone_for + Duration::from_secs(2);
    while Instant::now() < end {
        assert!(!list.contains(&first.url));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn whenever_it_leaves_one_the_others_get_their_full_time() {
    let mut relays = [Relay::start().await, Relay::start().await];
    relays[1].stops().await;
    let (computer, list) = computer(&relays).await;
    let alone_for = Duration::from_secs(6);
    let _leaves = leaves(
        &computer,
        &relays,
        LEFT_FOR,
        Duration::from_secs(1),
        alone_for,
    );
    within(computer.online()).await;
    let first = &relays[0];
    // Without any for longer than that already when it refuses.
    first.holds(true);
    first.turns_away(computer.id()).await;
    tokio::time::sleep(alone_for + Duration::from_secs(1)).await;
    // The second time shows that it comes back after each pause.
    for _ in 0..2 {
        first.holds(false);
        until(|| !list.contains(&first.url)).await;
        let left = Instant::now();
        first.holds(true);
        until(|| list.contains(&first.url)).await;
        assert!(left.elapsed() > alone_for / 2);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_any_relay_all_it_left_come_back_together() {
    let mut relays = [
        Relay::start().await,
        Relay::start().await,
        Relay::start().await,
    ];
    relays[2].stops().await;
    let (computer, list) = computer(&relays).await;
    // More than the 5 seconds that iroh may take to find the second one.
    let (pause, alone_for) = (Duration::from_secs(16), Duration::from_secs(8));
    let _leaves = leaves(&computer, &relays, LEFT_FOR, pause, alone_for);
    within(computer.online()).await;
    let refusing = &relays[..2];
    for relay in refusing {
        relay.door.refuses.store(true, Ordering::SeqCst);
    }
    let at = computer.addr();
    let mut home = refusing.iter();
    let home = home.find(|relay| at.relay_urls().any(|url| *url == relay.url));
    let home = home.expect("it uses one of them");
    home.disconnects(computer.id()).await;
    let is_back = |relay: &Relay| list.contains(&relay.url);
    until(|| !refusing.iter().any(is_back)).await;
    for relay in refusing {
        relay.holds(true);
    }
    until(|| refusing.iter().any(is_back)).await;
    let all = until(|| refusing.iter().all(is_back));
    let all = tokio::time::timeout(pause / 2, all).await;
    all.expect("the other comes back with it");
}
