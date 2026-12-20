//! Publishing binding events to relays and reading them back.
//!
//! Relays are untrusted: every event read back is run through the full binding checks
//! (`SignedStatement::from_event`) and anything that fails is dropped, so a relay can withhold a
//! binding but cannot invent one.

use std::time::Duration;

use mostro_core::lease_order::{KIND_LEASE_ORDER, LeaseOrder};
use mostro_core::node_binding::{
    Action as BindingAction, KIND_NODE_BINDING, Network, SignedStatement,
};
use mostro_core::prelude::NOSTR_INFO_EVENT_KIND;
use mostro_core::ring_order::RingOrder;
use nostr_sdk::prelude::{Client, Event, Filter, Kind, PublicKey};
use uuid::Uuid;

use crate::config::{Config, InstanceConfig, InstanceEntry, MAX_POW_BITS};

/// How long to wait for relays to connect, accept an event or answer a query.
pub const RELAY_TIMEOUT: Duration = Duration::from_secs(20);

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

/// The liquidity revision an instance's info event advertises in its `liquidity_revision` tag
/// (#115). `None` when the event names none, or a value that is not a whole number.
fn liquidity_revision_of_info(event: &Event) -> Option<u32> {
    event
        .tags
        .iter()
        .map(|tag| tag.as_slice())
        .find(|tag| tag.first().map(String::as_str) == Some("liquidity_revision"))
        .and_then(|tag| tag.get(1))
        .and_then(|value| value.parse().ok())
}

/// What an instance's newest info event says, as far as the agent needs it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InstanceInfo {
    /// The proof of work it asks for ([`pow_of_info`]); `None` when it states none.
    pub pow: Option<u8>,
    /// The liquidity revision it advertises; `None` when it advertises none.
    pub liquidity_revision: Option<u32>,
    /// When the event was made (unix seconds).
    pub created_at: u64,
}

/// What the newest of `events` that `instance` signed says. `None` when there is none. A relay
/// can serve an older event or none; it cannot forge one. Of events made in the same second,
/// the one with the lowest liquidity revision (none lowest), whatever order the relays gave.
fn newest_instance_info(events: &[Event], instance: &PublicKey) -> Option<InstanceInfo> {
    events
        .iter()
        .filter(|event| event.pubkey == *instance && event.verify().is_ok())
        .max_by_key(|event| {
            (
                event.created_at,
                std::cmp::Reverse(liquidity_revision_of_info(event)),
            )
        })
        .map(|event| InstanceInfo {
            pow: pow_of_info(event),
            liquidity_revision: liquidity_revision_of_info(event),
            created_at: event.created_at.as_secs(),
        })
}

/// Reads the newest info event `instance` signed through `client`, a connection already made.
/// `Ok(None)` when the relays hold none; an error when they could not be asked.
pub async fn read_instance_info(
    client: &Client,
    instance: &PublicKey,
) -> Result<Option<InstanceInfo>, String> {
    let filter = Filter::new()
        .kind(Kind::Custom(NOSTR_INFO_EVENT_KIND))
        .author(*instance);
    let events: Vec<Event> = client
        .fetch_events(filter)
        .timeout(RELAY_TIMEOUT)
        .await
        .map_err(|e| format!("fetch: {e}"))?
        .into_iter()
        .collect();
    Ok(newest_instance_info(&events, instance))
}

/// The liquidity revision `instance` has after its info event was read again, with when the
/// event it came from was made: what the event found says, tag or no tag, unless it is older
/// than the one the instance's revision came from ([`InstanceConfig::info_at`]). A relay that
/// missed the newest event can still serve an older one, and an instance that took its tag
/// away must not get it back that way. An event made in the same second replaces the revision
/// only with a lower one, so two such events never take turns. A read that failed, or found no
/// event, keeps what the
/// instance had: relays that do not answer in time end the read with no event and no error,
/// and that says nothing about the instance (#115).
pub fn revision_after_read(
    instance: &InstanceConfig,
    read: &Result<Option<InstanceInfo>, String>,
) -> (Option<u32>, Option<u64>) {
    match read {
        Ok(Some(info))
            if instance.info_at.is_none_or(|at| {
                info.created_at > at
                    || (info.created_at == at
                        && info.liquidity_revision < instance.liquidity_revision)
            }) =>
        {
            (info.liquidity_revision, Some(info.created_at))
        }
        _ => (instance.liquidity_revision, instance.info_at),
    }
}

/// [`read_instance_info`] over a connection to `relays` of its own.
pub async fn fetch_instance_info(
    instance: &PublicKey,
    relays: &[String],
) -> Result<Option<InstanceInfo>, String> {
    let client = connected(relays).await?;
    let read = read_instance_info(&client, instance).await;
    client.shutdown().await;
    read
}

/// The proof of work an info event asks for, checked: an instance whose newest info event names
/// none cannot be talked to, and one that asks for more than [`MAX_POW_BITS`] is refused, since
/// a message would take hours to make.
fn checked_pow(info: Option<InstanceInfo>) -> Result<u8, String> {
    let pow = info.and_then(|info| info.pow).ok_or(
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

/// Settles an instance from what its newest info event says (`fetched`, as
/// [`fetch_instance_info`] returned it): its proof of work, unless the configuration fixes it,
/// and its liquidity revision. Without a readable event the revision is `None`, so the agent
/// sends no offer or take to it twice ([`crate::config::Repeats`]); only a proof of work that
/// is neither fixed nor read is an error.
pub fn instance_from_info(
    entry: &InstanceEntry,
    fetched: Result<Option<InstanceInfo>, String>,
) -> Result<InstanceConfig, String> {
    let (pow, info) = match (entry.pow, fetched) {
        (Some(pow), fetched) => (pow, fetched.ok().flatten()),
        (None, fetched) => {
            let info = fetched?;
            (checked_pow(info)?, info)
        }
    };
    Ok(InstanceConfig {
        pubkey: entry.pubkey,
        pow,
        liquidity_revision: info.and_then(|info| info.liquidity_revision),
        info_at: info.map(|info| info.created_at),
    })
}

/// Settles an instance: its proof of work (what the configuration fixes, or else what its info
/// event asks for) and the liquidity revision its info event advertises.
pub async fn resolve_instance(
    entry: &InstanceEntry,
    config: &Config,
) -> Result<InstanceConfig, String> {
    let fetched = fetch_instance_info(&entry.pubkey, &config.relays).await;
    instance_from_info(entry, fetched)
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

    /// An info event (kind 38385) signed by `keys` at `at`, with `tags` as `[name, value]`.
    fn info(keys: &Keys, at: u64, tags: &[(&str, &str)]) -> Event {
        EventBuilder::new(Kind::Custom(NOSTR_INFO_EVENT_KIND), "")
            .tags(
                tags.iter()
                    .map(|(name, value)| Tag::custom(*name, vec![value.to_string()])),
            )
            .custom_created_at(nostr_sdk::prelude::Timestamp::from(at))
            .finalize(keys)
            .expect("sign")
    }

    /// The liquidity revision comes from the newest info event the instance signed, as its
    /// proof of work does (#115). A tag that is missing or not a number is no revision, and
    /// someone else's event says nothing.
    #[test]
    fn the_liquidity_revision_is_read_from_the_newest_info_event() {
        let instance = Keys::generate();
        let key = instance.public_key();
        let old = info(&instance, 100, &[("pow", "2")]);
        let new = info(&instance, 200, &[("pow", "3"), ("liquidity_revision", "1")]);
        let read = |events: &[Event]| newest_instance_info(events, &key);
        assert_eq!(read(&[]), None);
        let both = InstanceInfo {
            pow: Some(3),
            liquidity_revision: Some(1),
            created_at: 200,
        };
        assert_eq!(read(&[old.clone(), new.clone()]), Some(both));
        assert_eq!(read(&[new.clone(), old.clone()]), Some(both));
        assert_eq!(
            read(std::slice::from_ref(&old)),
            Some(InstanceInfo {
                pow: Some(2),
                liquidity_revision: None,
                created_at: 100,
            })
        );
        let garbled = info(
            &instance,
            300,
            &[("pow", "3"), ("liquidity_revision", "one")],
        );
        assert_eq!(
            read(&[new.clone(), garbled]).and_then(|info| info.liquidity_revision),
            None
        );
        // Two events made in the same second: the lower revision, in either order.
        let twin = info(&instance, 200, &[("pow", "3")]);
        for events in [[new.clone(), twin.clone()], [twin.clone(), new.clone()]] {
            assert_eq!(read(&events).and_then(|info| info.liquidity_revision), None);
        }
        let forged = info(&Keys::generate(), 900, &[("liquidity_revision", "1")]);
        assert_eq!(
            read(&[old, forged]).and_then(|info| info.liquidity_revision),
            None
        );
    }

    /// Read again, an instance's revision follows its info event, tag or no tag, but never back
    /// to an event older than the one it came from: a relay that missed the newest event can
    /// still serve an older one. A read that failed, or found no event (as when no relay
    /// answered in time), keeps what the instance had (#115).
    #[test]
    fn a_read_again_keeps_the_revision_of_the_newest_event_seen() {
        let instance = |liquidity_revision, info_at| InstanceConfig {
            pubkey: Keys::generate().public_key(),
            pow: 2,
            liquidity_revision,
            info_at,
        };
        let found = |liquidity_revision, created_at| {
            Ok(Some(InstanceInfo {
                pow: Some(2),
                liquidity_revision,
                created_at,
            }))
        };
        let after = |had: InstanceConfig, read| revision_after_read(&had, &read);
        // Nothing read yet: whatever is found.
        assert_eq!(
            after(instance(None, None), found(Some(1), 100)),
            (Some(1), Some(100))
        );
        // A newer event, or the same one again.
        let tagged = || instance(Some(1), Some(100));
        assert_eq!(after(tagged(), found(Some(2), 200)), (Some(2), Some(200)));
        assert_eq!(after(tagged(), found(Some(1), 100)), (Some(1), Some(100)));
        // The tag taken away in a newer event, then an older event with it, from a relay that
        // missed the newer one.
        assert_eq!(after(tagged(), found(None, 200)), (None, Some(200)));
        assert_eq!(
            after(instance(None, Some(200)), found(Some(1), 100)),
            (None, Some(200))
        );
        // Another event made in the same second: only a lower revision replaces it.
        assert_eq!(after(tagged(), found(None, 100)), (None, Some(100)));
        assert_eq!(
            after(instance(None, Some(100)), found(Some(1), 100)),
            (None, Some(100))
        );
        assert_eq!(after(tagged(), found(Some(2), 100)), (Some(1), Some(100)));
        // No event, or a failed read.
        assert_eq!(after(tagged(), Ok(None)), (Some(1), Some(100)));
        assert_eq!(after(instance(None, None), Ok(None)), (None, None));
        let failed = Err("fetch: closed".to_string());
        assert_eq!(after(tagged(), failed), (Some(1), Some(100)));
    }

    /// An instance is usable with a proof of work fixed in the configuration, or read from its
    /// info event. Its liquidity revision is only ever read: without a readable info event it has
    /// none, and no offer or take goes to it twice (#115).
    #[test]
    fn an_instance_is_settled_from_its_info_event_and_the_config() {
        let key = Keys::generate().public_key();
        let entry = |pow| InstanceEntry { pubkey: key, pow };
        let event = |pow, liquidity_revision| {
            Ok(Some(InstanceInfo {
                pow,
                liquidity_revision,
                created_at: 100,
            }))
        };

        let settled = instance_from_info(&entry(None), event(Some(4), Some(1))).expect("settled");
        assert_eq!(
            (settled.pow, settled.liquidity_revision, settled.info_at),
            (4, Some(1), Some(100))
        );
        assert_eq!(settled.repeats(), crate::config::Repeats::Answered);

        let fixed = instance_from_info(&entry(Some(0)), event(Some(4), Some(1))).expect("fixed");
        assert_eq!((fixed.pow, fixed.liquidity_revision), (0, Some(1)));

        // No info event, or relays that could not be asked: a fixed proof of work still serves,
        // with no revision; one left to the instance does not.
        for fetched in [Ok(None), Err("down".to_string())] {
            let fixed = instance_from_info(&entry(Some(0)), fetched.clone()).expect("fixed");
            assert_eq!(
                (fixed.pow, fixed.liquidity_revision, fixed.info_at),
                (0, None, None)
            );
            assert_eq!(fixed.repeats(), crate::config::Repeats::Once);
            assert!(instance_from_info(&entry(None), fetched).is_err());
        }
        // An info event with no revision, and one that asks too much work.
        let older = instance_from_info(&entry(None), event(Some(1), None)).expect("older");
        assert_eq!(older.repeats(), crate::config::Repeats::Once);
        assert!(instance_from_info(&entry(None), event(Some(MAX_POW_BITS + 1), Some(1))).is_err());
        assert!(instance_from_info(&entry(None), event(None, Some(1))).is_err());
    }
}
