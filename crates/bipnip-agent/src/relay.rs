//! Publishing binding events to relays and reading them back.
//!
//! Relays are untrusted: every event read back is run through the full binding checks
//! (`SignedStatement::from_event`) and anything that fails is dropped, so a relay can withhold a
//! binding but cannot invent one.

use std::collections::HashSet;
use std::time::Duration;

use mostro_core::lease_order::{KIND_LEASE_ORDER, LeaseOrder};
use mostro_core::node_binding::{
    Action as BindingAction, KIND_NODE_BINDING, Network, SignedStatement,
};
use mostro_core::prelude::NOSTR_INFO_EVENT_KIND;
use mostro_core::ring_order::RingOrder;
use nostr_sdk::prelude::{Client, Event, Filter, Kind, PublicKey, Timestamp};
use uuid::Uuid;

use crate::config::{Config, InstanceConfig, InstanceEntry, MAX_POW_BITS};

/// How long to wait for relays to connect, accept an event or answer a query.
pub const RELAY_TIMEOUT: Duration = Duration::from_secs(20);

/// Events asked for per page when reading a trade key's messages.
pub const PAGE_EVENTS: usize = 500;
/// Requests per relay in one read. A relay that caps a page below [`PAGE_EVENTS`] gives
/// fewer events per request, so this bounds requests, not events: at most
/// `MAX_PAGES * PAGE_EVENTS` events from each relay.
pub const MAX_PAGES: usize = 8;

/// What one paged read brought back.
#[derive(Debug, Default)]
pub struct Paged {
    /// Every event read, each once.
    pub events: Vec<Event>,
    /// True when every relay that answered was read to the end: each one's last page came back
    /// empty, in time. False when a relay stopped answering part-way, or the page budget ran
    /// out first, so older events (an answer a flood pushed back) may not have been read.
    ///
    /// A relay that does not answer its first request at all (down, refusing, too slow) is
    /// left out, as an unreachable relay always was: what it holds is not in the read either
    /// way, and the offer's grace after its expiry is what covers an answer only it holds.
    pub complete: bool,
}

/// Reads `filter` from each of the client's relays separately, newest first, one page of at
/// most `page` events at a time, each page ending where that relay's previous one did, for
/// at most `max_pages` pages per relay.
///
/// A relay answers a `limit` with its newest events, so anyone who floods a trade key could
/// otherwise push its real messages out of a single capped read. Each relay keeps its own
/// cursor (relays hold different events), and a relay is read to the end only when a page
/// comes back empty: a short page is not proof, since a relay may cap pages below `page`.
/// A page that brings nothing new (a full page in one second) moves the cursor one second
/// back; events past the relay's cap within that one second are not read.
pub async fn fetch_paged(
    client: &Client,
    filter: Filter,
    page: usize,
    max_pages: usize,
) -> Result<Paged, String> {
    let relays = client.relays().await;
    if relays.is_empty() {
        return Err("no relays".into());
    }
    let mut paged = Paged {
        events: Vec::new(),
        complete: true,
    };
    let mut seen = HashSet::new();
    let mut answered = 0usize;
    let mut last_error = None;
    for (url, relay) in relays {
        let mut until: Option<Timestamp> = None;
        let mut mine = HashSet::new();
        let mut reached_end = false;
        let mut pages_answered = 0usize;
        for _ in 0..max_pages {
            let mut one = filter.clone().limit(page);
            if let Some(until) = until {
                one = one.until(until);
            }
            let started = std::time::Instant::now();
            let events = match relay.fetch_events(one).timeout(RELAY_TIMEOUT).await {
                Ok(events) => events,
                Err(e) => {
                    last_error = Some(format!("{url}: {e}"));
                    break;
                }
            };
            // The SDK ends a request that times out as if it had finished, with what it
            // had by then: a page that took the whole timeout is not an answer.
            if started.elapsed() + Duration::from_millis(500) >= RELAY_TIMEOUT {
                last_error = Some(format!("{url}: timed out"));
                break;
            }
            pages_answered += 1;
            if events.is_empty() {
                reached_end = true;
                break;
            }
            let mut oldest: Option<Timestamp> = None;
            let mut new = 0usize;
            for event in events {
                oldest = Some(oldest.map_or(event.created_at, |o| o.min(event.created_at)));
                if mine.insert(event.id) {
                    new += 1;
                }
                if seen.insert(event.id) {
                    paged.events.push(event);
                }
            }
            let Some(oldest) = oldest else { break };
            until = Some(if new == 0 {
                // Nothing new: every event this relay gives at `oldest` is in hand.
                match oldest.as_secs().checked_sub(1) {
                    Some(earlier) => Timestamp::from(earlier),
                    None => {
                        reached_end = true;
                        break;
                    }
                }
            } else {
                oldest
            });
        }
        if pages_answered == 0 {
            // Unreachable this round: left out (see `Paged::complete`).
            continue;
        }
        answered += 1;
        paged.complete &= reached_end;
    }
    if answered == 0 {
        return Err(format!(
            "fetch: {}",
            last_error.unwrap_or_else(|| "no relay answered".into())
        ));
    }
    Ok(paged)
}

/// Which relays took an event and which did not.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublishReport {
    /// Relays that accepted the event.
    pub accepted: Vec<String>,
    /// Relays that refused or did not answer, with the reason.
    pub failed: Vec<(String, String)>,
}

/// A client connected to `relays`, or an error when there are none.
pub(crate) async fn connected(relays: &[String]) -> Result<Client, String> {
    if relays.is_empty() {
        return Err("no relays configured".into());
    }
    let client = Client::default();
    for url in relays {
        client
            .add_relay(url.as_str())
            .await
            .map_err(|e| format!("relay {url}: {e}"))?;
    }
    client.connect().and_wait(RELAY_TIMEOUT).await;
    Ok(client)
}

/// Sends `event` to every relay and reports each one's answer. `Ok` means at least one accepted.
pub async fn publish(event: &Event, relays: &[String]) -> Result<PublishReport, String> {
    let client = connected(relays).await?;
    let sent = tokio::time::timeout(RELAY_TIMEOUT, client.send_event(event)).await;
    client.shutdown().await;
    let output = match sent {
        Err(_) => return Err("no relay answered in time".into()),
        Ok(Err(e)) => return Err(format!("publish: {e}")),
        Ok(Ok(output)) => output,
    };
    let mut report = PublishReport {
        accepted: output.success.keys().map(ToString::to_string).collect(),
        failed: output
            .failed
            .iter()
            .map(|(url, why)| (url.to_string(), why.to_string()))
            .collect(),
    };
    report.accepted.sort();
    report.failed.sort();
    if report.accepted.is_empty() {
        return Err(format!("no relay accepted the event: {:?}", report.failed));
    }
    Ok(report)
}

/// Every verified binding statement the relays hold for `node_pubkey` (66 hex), binds and
/// revocations alike, for `node_binding::is_bound` to resolve.
pub async fn fetch_statements(
    node_pubkey: &str,
    relays: &[String],
) -> Result<Vec<SignedStatement>, String> {
    let client = connected(relays).await?;
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_NODE_BINDING))
        .identifier(node_pubkey);
    let fetched = client.fetch_events(filter).timeout(RELAY_TIMEOUT).await;
    client.shutdown().await;
    let events = fetched.map_err(|e| format!("fetch: {e}"))?;
    let mut statements: Vec<SignedStatement> = events
        .iter()
        .filter_map(|event| SignedStatement::from_event(event).ok())
        .filter(|s| s.statement.node_pubkey.to_string() == node_pubkey)
        .collect();
    statements.sort_by_key(|s| s.statement.created_at);
    statements.dedup();
    Ok(statements)
}

/// The node `instance` runs on `network`, by its own published binding (66 hex), if the relays
/// hold one. Only statements that verify count: signed by the instance's key and by the node
/// they name. The newest decides, so a revocation ends an older binding. A relay can withhold
/// the binding, but cannot point it at another node.
pub async fn fetch_instance_node(
    instance: &PublicKey,
    network: Network,
    relays: &[String],
) -> Result<Option<String>, String> {
    let client = connected(relays).await?;
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_NODE_BINDING))
        .author(*instance);
    let fetched = client.fetch_events(filter).timeout(RELAY_TIMEOUT).await;
    client.shutdown().await;
    let events = fetched.map_err(|e| format!("fetch: {e}"))?;
    Ok(newest_instance_node(
        events
            .iter()
            .filter(|event| event.pubkey == *instance)
            .filter_map(|event| SignedStatement::from_event(event).ok()),
        instance,
        network,
    ))
}

/// The node the newest of `statements` binds to `instance` on `network`; none if that newest
/// statement is a revocation.
fn newest_instance_node(
    statements: impl Iterator<Item = SignedStatement>,
    instance: &PublicKey,
    network: Network,
) -> Option<String> {
    let instance = instance.to_hex();
    statements
        .map(|signed| signed.statement)
        .filter(|statement| statement.nostr_pubkey == instance && statement.network == network)
        .max_by_key(|statement| statement.created_at)
        .filter(|statement| statement.action == BindingAction::Bind)
        .map(|statement| statement.node_pubkey.to_string())
}

/// The proof of work an instance's info event asks for, in bits: the larger of its `pow` and
/// `pow_first_contact` tags, since every run talks to the instance under a key it has not seen.
/// `None` when the event names neither.
fn pow_of_info(event: &Event) -> Option<u8> {
    let tag = |name: &str| -> Option<u8> {
        event
            .tags
            .iter()
            .map(|tag| tag.as_slice())
            .find(|tag| tag.first().map(String::as_str) == Some(name))
            .and_then(|tag| tag.get(1))
            .and_then(|value| value.parse().ok())
    };
    match (tag("pow"), tag("pow_first_contact")) {
        (None, None) => None,
        (base, first) => Some(base.unwrap_or(0).max(first.unwrap_or(0))),
    }
}

/// The proof of work `instance` asks for, read from the newest info event it signed. A relay
/// can serve an older event or none; it cannot forge one. An instance that asks for more than
/// [`MAX_POW_BITS`] is refused: a message would take hours to make.
pub async fn fetch_instance_pow(instance: &PublicKey, relays: &[String]) -> Result<u8, String> {
    let client = connected(relays).await?;
    let filter = Filter::new()
        .kind(Kind::Custom(NOSTR_INFO_EVENT_KIND))
        .author(*instance);
    let fetched = client.fetch_events(filter).timeout(RELAY_TIMEOUT).await;
    client.shutdown().await;
    let events = fetched.map_err(|e| format!("fetch: {e}"))?;
    let newest = events
        .iter()
        .filter(|event| event.pubkey == *instance && event.verify().is_ok())
        .max_by_key(|event| event.created_at);
    let pow = newest.and_then(pow_of_info).ok_or(
        "the relays hold no info event from this instance that states its proof of work \
         (set pow in the config to fix it by hand)",
    )?;
    if pow > MAX_POW_BITS {
        return Err(format!(
            "the instance asks for {pow} bits of proof of work; this agent does at most \
             {MAX_POW_BITS}"
        ));
    }
    Ok(pow)
}

/// Settles an instance's proof of work: what the configuration fixes, or else what the
/// instance's info event asks for.
pub async fn resolve_instance(
    entry: &InstanceEntry,
    config: &Config,
) -> Result<InstanceConfig, String> {
    let pow = match entry.pow {
        Some(pow) => pow,
        None => fetch_instance_pow(&entry.pubkey, &config.relays).await?,
    };
    Ok(InstanceConfig {
        pubkey: entry.pubkey,
        pow,
    })
}

/// An open order as an instance published it.
#[derive(Debug, Clone)]
pub enum OpenOrder {
    /// Liquidity offered for lease.
    Lease(LeaseOrder),
    /// A ring with slots left.
    Ring(RingOrder),
}

/// The newest version of every order in `events` that one of `instances` signed, kept when it is
/// open at `now`, with the instance that published it. An event signed by anyone else, or that
/// does not verify as a lease or ring order, is passed over. Orders are told apart by instance
/// and order id together, so two instances cannot shadow each other's orders.
pub fn newest_open_orders(
    events: &[Event],
    instances: &[PublicKey],
    now: u64,
) -> Vec<(PublicKey, OpenOrder)> {
    let mut newest: Vec<&Event> = Vec::new();
    for event in events
        .iter()
        .filter(|event| instances.contains(&event.pubkey))
    {
        let id = event.tags.identifier();
        match newest
            .iter_mut()
            .find(|known| known.pubkey == event.pubkey && known.tags.identifier() == id)
        {
            Some(known) if known.created_at < event.created_at => *known = event,
            Some(_) => {}
            None => newest.push(event),
        }
    }
    let mut orders = Vec::new();
    for event in newest {
        if let Ok(order) = LeaseOrder::from_event(event) {
            if order.is_open(now) {
                orders.push((event.pubkey, OpenOrder::Lease(order)));
            }
        } else if let Ok(order) = RingOrder::from_event(event)
            && order.is_open(now)
        {
            orders.push((event.pubkey, OpenOrder::Ring(order)));
        }
    }
    orders
}

/// Every outcome event (kind 8735) that names any of `nodes` (66 hex each) in an `n` tag, as the
/// relays hold them, in one request. Nothing is checked here: [`crate::record::read`] does that.
pub async fn fetch_outcomes(client: &Client, nodes: &[String]) -> Result<Vec<Event>, String> {
    use mostro_core::outcome::KIND_LIQUIDITY_OUTCOME;
    use nostr_sdk::prelude::SingleLetterTag;
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_LIQUIDITY_OUTCOME))
        .custom_tags(SingleLetterTag::LOWERCASE_N, nodes.iter().cloned());
    let events = client
        .fetch_events(filter)
        .timeout(RELAY_TIMEOUT)
        .await
        .map_err(|e| format!("fetch: {e}"))?;
    Ok(events.into_iter().collect())
}

/// What one request for every instance's orders found.
#[derive(Debug, Default)]
pub struct Books {
    /// Every open order, with the instance that published it.
    pub orders: Vec<(PublicKey, OpenOrder)>,
    /// Instances the relays held no order event from at all.
    pub silent: Vec<PublicKey>,
    /// Relays the client is not connected to.
    pub relays_down: Vec<String>,
}

/// Every open order of `instances` at `now`, in one request through `client` (already
/// connected). A relay that is down is named in the answer instead of failing it; the request
/// fails only when it fails as a whole.
pub async fn fetch_books(
    client: &Client,
    instances: &[PublicKey],
    now: u64,
) -> Result<Books, String> {
    if instances.is_empty() {
        return Ok(Books::default());
    }
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_LEASE_ORDER))
        .authors(instances.iter().copied());
    let events = client
        .fetch_events(filter)
        .timeout(RELAY_TIMEOUT)
        .await
        .map_err(|e| format!("fetch: {e}"))?;
    let events: Vec<Event> = events.into_iter().collect();
    let silent = instances
        .iter()
        .filter(|instance| !events.iter().any(|event| event.pubkey == **instance))
        .copied()
        .collect();
    let mut relays_down: Vec<String> = Vec::new();
    for (url, relay) in client.relays().await {
        if !relay.status().is_connected() {
            relays_down.push(url.to_string());
        }
    }
    relays_down.sort();
    Ok(Books {
        orders: newest_open_orders(&events, instances, now),
        silent,
        relays_down,
    })
}

/// The newest lease order `instance` published under `order_id`, if the relays hold one. Only
/// events that verify, are signed by `instance` and name that order count, so a relay can
/// withhold an order or serve an older one, but cannot invent one or change its terms.
pub async fn fetch_lease_order(
    order_id: Uuid,
    instance: &PublicKey,
    relays: &[String],
) -> Result<Option<LeaseOrder>, String> {
    let client = connected(relays).await?;
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_LEASE_ORDER))
        .author(*instance)
        .identifier(order_id.to_string());
    let fetched = client.fetch_events(filter).timeout(RELAY_TIMEOUT).await;
    client.shutdown().await;
    let events = fetched.map_err(|e| format!("fetch: {e}"))?;
    Ok(events
        .iter()
        .filter(|event| event.pubkey == *instance)
        .filter_map(|event| {
            let order = LeaseOrder::from_event(event).ok()?;
            (order.id == order_id).then_some((event.created_at, order))
        })
        .max_by_key(|(created_at, _)| *created_at)
        .map(|(_, order)| order))
}

/// The newest ring order `instance` published under `order_id`, if the relays hold one. As
/// [`fetch_lease_order`]: only events that verify, are signed by `instance` and name that order
/// count.
pub async fn fetch_ring_order(
    order_id: Uuid,
    instance: &PublicKey,
    relays: &[String],
) -> Result<Option<RingOrder>, String> {
    let client = connected(relays).await?;
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_LEASE_ORDER))
        .author(*instance)
        .identifier(order_id.to_string());
    let fetched = client.fetch_events(filter).timeout(RELAY_TIMEOUT).await;
    client.shutdown().await;
    let events = fetched.map_err(|e| format!("fetch: {e}"))?;
    Ok(events
        .iter()
        .filter(|event| event.pubkey == *instance)
        .filter_map(|event| {
            let order = RingOrder::from_event(event).ok()?;
            (order.id == order_id).then_some((event.created_at, order))
        })
        .max_by_key(|(created_at, _)| *created_at)
        .map(|(_, order)| order))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mostro_core::node_binding::{Action, Network, Statement, is_bound, sign_ln_message};
    use nostr_sdk::local_relay::MockRelay;
    use nostr_sdk::prelude::{EventBuilder, FinalizeEvent, Keys, Tag};
    use secp256k1::{Secp256k1, SecretKey};

    fn node_key(n: u8) -> (SecretKey, secp256k1::PublicKey) {
        let mut b = [0u8; 32];
        b[31] = n;
        let sk = SecretKey::from_slice(&b).expect("key");
        let pk = secp256k1::PublicKey::from_secret_key(&Secp256k1::signing_only(), &sk);
        (sk, pk)
    }

    fn binding(keys: &Keys, node: u8, action: Action, at: u64) -> Event {
        let (sk, pk) = node_key(node);
        let statement = Statement::new(
            action,
            Network::Regtest,
            &keys.public_key().to_hex(),
            pk,
            at,
        )
        .expect("statement");
        let node_signature = sign_ln_message(statement.text().as_bytes(), &sk);
        SignedStatement {
            statement,
            node_signature,
        }
        .to_event_builder()
        .finalize(keys)
        .expect("sign")
    }

    async fn notes(relays: &[String], keys: &Keys, times: &[u64]) {
        for (i, at) in times.iter().enumerate() {
            let event = EventBuilder::new(Kind::TextNote, format!("note {i}"))
                .custom_created_at(Timestamp::from(*at))
                .finalize(keys)
                .expect("sign");
            publish(&event, relays).await.expect("publish");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_paged_read_reaches_the_oldest_event_or_says_it_did_not() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let keys = Keys::generate();
        let times: Vec<u64> = (0..25).map(|i| 1_000 + i).collect();
        notes(&relays, &keys, &times).await;
        let client = connected(&relays).await.expect("connect");
        let filter = Filter::new().kind(Kind::TextNote).author(keys.public_key());

        // Pages of 10: the read goes on until a page comes back empty.
        let all = fetch_paged(&client, filter.clone(), 10, 8)
            .await
            .expect("read");
        assert!(all.complete);
        assert_eq!(all.events.len(), 25);
        assert!(
            all.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000))
        );

        // A budget of two pages stops short of the oldest and says so.
        let short = fetch_paged(&client, filter.clone(), 10, 2)
            .await
            .expect("read");
        assert!(!short.complete);
        assert!(
            !short
                .events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000))
        );

        // Three pages bring all 25 events, but no empty page yet: not proof of the end.
        let unproven = fetch_paged(&client, filter, 10, 3).await.expect("read");
        assert_eq!(unproven.events.len(), 25);
        assert!(!unproven.complete, "a short page is not the end");
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_flood_in_one_second_does_not_hide_an_older_answer() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let keys = Keys::generate();
        // An answer, then a flood all in one later second, more than a page.
        notes(&relays, &keys, &[1_000]).await;
        notes(&relays, &keys, &[2_000; 12]).await;
        let client = connected(&relays).await.expect("connect");
        let filter = Filter::new().kind(Kind::TextNote).author(keys.public_key());
        let read = fetch_paged(&client, filter, 10, 8).await.expect("read");
        assert!(
            read.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000)),
            "the answer behind the flood is read"
        );
        assert!(read.complete);
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_relay_is_paged_on_its_own() {
        // A holds the answer behind a run of newer events; B holds one old event. A cursor
        // shared between them would jump from A's page straight to B's old event.
        let a = MockRelay::run().await.expect("relay a");
        let b = MockRelay::run().await.expect("relay b");
        let on_a = vec![a.url().await.to_string()];
        let on_b = vec![b.url().await.to_string()];
        let keys = Keys::generate();
        let mut times = vec![1_000];
        times.extend((1..=25).map(|i| 1_000 + i));
        notes(&on_a, &keys, &times).await;
        notes(&on_b, &keys, &[100]).await;
        let both = [on_a, on_b].concat();
        let client = connected(&both).await.expect("connect");
        let filter = Filter::new().kind(Kind::TextNote).author(keys.public_key());
        let read = fetch_paged(&client, filter, 10, 8).await.expect("read");
        assert!(read.complete);
        assert!(
            read.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000))
        );
        assert!(
            read.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(100))
        );
        assert_eq!(read.events.len(), 27);
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn publishes_and_reads_back_verified_statements() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let keys = Keys::generate();
        let (_, node) = node_key(1);
        let node_hex = node.to_string();

        let report = publish(&binding(&keys, 1, Action::Bind, 1_000), &relays)
            .await
            .expect("publish");
        assert_eq!(report.accepted.len(), 1);
        assert!(report.failed.is_empty());

        let seen = fetch_statements(&node_hex, &relays).await.expect("fetch");
        assert_eq!(seen.len(), 1);
        assert!(is_bound(
            &node,
            &keys.public_key().to_hex(),
            Network::Regtest,
            seen.iter(),
            1_000
        ));
        // Another node's bindings are not returned for this node.
        publish(&binding(&keys, 2, Action::Bind, 1_000), &relays)
            .await
            .expect("publish");
        assert_eq!(
            fetch_statements(&node_hex, &relays)
                .await
                .expect("fetch")
                .len(),
            1
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn forged_events_on_a_relay_are_dropped() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let (_, node) = node_key(1);
        let node_hex = node.to_string();
        // Same kind and `d` tag, signed by a stranger, with no valid node signature.
        let forged = EventBuilder::new(Kind::Custom(KIND_NODE_BINDING), "")
            .tags([
                Tag::identifier(node_hex.clone()),
                Tag::custom("node", vec![node_hex.clone()]),
                Tag::custom("network", vec!["regtest".to_string()]),
                Tag::custom("statement", vec!["nostr-node-binding:v1:bind".to_string()]),
                Tag::custom("node_sig", vec!["y".repeat(104)]),
            ])
            .finalize(&Keys::generate())
            .expect("sign");
        publish(&forged, &relays)
            .await
            .expect("the relay stores it");
        assert!(
            fetch_statements(&node_hex, &relays)
                .await
                .expect("fetch")
                .is_empty()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_the_newest_order_the_instance_signed_and_nothing_forged() {
        use mostro_core::lease_message::LeaseOffer;
        use mostro_core::lease_order::LeaseOrderStatus;
        use nostr_sdk::prelude::Timestamp;

        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let (instance, seller, forger) = (Keys::generate(), Keys::generate(), Keys::generate());
        let (_, node) = node_key(1);
        let offer = LeaseOffer {
            network: Network::Regtest,
            seller_node: node.to_string(),
            binding: binding(&seller, 1, Action::Bind, 1_000).as_json(),
            min_capacity_sat: 1_000_000,
            max_capacity_sat: 5_000_000,
            duration_blocks: 4_320,
            fee_base_sat: 1_000,
            fee_ppm: 2_500,
            upfront_percent: 100,
            min_confirmations: 3,
            announce: true,
            expires_at: 2_000_000_000,
            bond_sat: 0,
            rules: Default::default(),
        };
        let id = Uuid::new_v4();
        let order = |status, at: u64, keys: &Keys| {
            LeaseOrder::from_offer(id, status, &offer)
                .expect("order")
                .to_event_builder()
                .custom_created_at(Timestamp::from(at))
                .finalize(keys)
                .expect("event")
        };

        let none = fetch_lease_order(id, &instance.public_key(), &relays).await;
        assert_eq!(none, Ok(None));

        publish(&order(LeaseOrderStatus::Pending, 1_000, &instance), &relays)
            .await
            .expect("publish");
        // A later "order" under the same id from someone else changes nothing.
        let mut cheaper = offer.clone();
        cheaper.fee_ppm = 1;
        let forged = LeaseOrder::from_offer(id, LeaseOrderStatus::Pending, &cheaper)
            .expect("order")
            .to_event_builder()
            .custom_created_at(Timestamp::from(5_000))
            .finalize(&forger)
            .expect("event");
        publish(&forged, &relays).await.expect("publish");
        let found = fetch_lease_order(id, &instance.public_key(), &relays)
            .await
            .expect("fetch")
            .expect("the order");
        assert_eq!(found.status, LeaseOrderStatus::Pending);
        assert_eq!(found.fee_ppm, 2_500);
        assert_eq!(found.seller_node, node);

        // The instance's own newer status replaces the old one.
        publish(
            &order(LeaseOrderStatus::InProgress, 2_000, &instance),
            &relays,
        )
        .await
        .expect("publish");
        let found = fetch_lease_order(id, &instance.public_key(), &relays)
            .await
            .expect("fetch")
            .expect("the order");
        assert_eq!(found.status, LeaseOrderStatus::InProgress);
        // Another order id is not found.
        let other = fetch_lease_order(Uuid::new_v4(), &instance.public_key(), &relays).await;
        assert_eq!(other, Ok(None));
    }

    #[tokio::test]
    async fn no_relays_is_an_error() {
        let event = binding(&Keys::generate(), 1, Action::Bind, 1_000);
        assert!(publish(&event, &[]).await.is_err());
        assert!(fetch_statements("02", &[]).await.is_err());
    }

    #[test]
    fn the_instances_node_is_the_one_its_newest_binding_names() {
        let instance = Keys::generate();
        let statements = |events: &[Event]| {
            events
                .iter()
                .map(|event| SignedStatement::from_event(event).expect("verifies"))
                .collect::<Vec<_>>()
                .into_iter()
        };
        let node = |n: u8| node_key(n).1.to_string();
        let pick = |events: &[Event]| {
            newest_instance_node(statements(events), &instance.public_key(), Network::Regtest)
        };
        assert_eq!(pick(&[]), None);
        let first = binding(&instance, 1, Action::Bind, 100);
        assert_eq!(pick(std::slice::from_ref(&first)), Some(node(1)));
        // A newer binding wins, whatever order the relays return them in.
        let moved = binding(&instance, 2, Action::Bind, 300);
        assert_eq!(pick(&[moved.clone(), first.clone()]), Some(node(2)));
        assert_eq!(pick(&[first.clone(), moved.clone()]), Some(node(2)));
        // A newer revocation leaves the instance without a node.
        let revoked = binding(&instance, 2, Action::Revoke, 400);
        assert_eq!(pick(&[first.clone(), moved, revoked]), None);
        // Someone else's binding and another network's do not count.
        let other = binding(&Keys::generate(), 3, Action::Bind, 900);
        assert_eq!(pick(&[first.clone(), other]), Some(node(1)));
        assert_eq!(
            newest_instance_node(
                statements(&[first]),
                &instance.public_key(),
                Network::Signet
            ),
            None
        );
    }
}
