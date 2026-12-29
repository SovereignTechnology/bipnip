//! The requests that only read the relays (`orders`, `record`), answered beside the engine rather
//! than by it. They touch no run, no key and no node; a relay can take up to
//! [`crate::relay::RELAY_TIMEOUT`] to answer, and while the engine waited for one it stepped no run
//! and answered no other request, an `approve` or a `deny` included. A [`Reader`] is a copy of what
//! such a request needs, handed to a task of its own.

use std::collections::{BTreeMap, BTreeSet};

use mostro_core::node_binding::Network;
use nostr_sdk::prelude::{Client, PublicKey};
use serde_json::{Value, json};

use super::api::{ApiError, Code, OrderKind, OrdersParams};
use crate::book;
use crate::lease::cmd::unix_now;
use crate::record::{self, Record};
use crate::relay::{self, OpenOrder};

/// What a read needs, copied out of the engine.
#[derive(Clone)]
pub struct Reader {
    /// The daemon's relay connection (a handle to it: the connection is shared).
    pub client: Client,
    /// The instances that are usable, in the order configured. They are the trusted authors of
    /// outcomes, and whose order books are read.
    pub instances: Vec<PublicKey>,
    /// The agent's network: orders on any other are left out.
    pub network: Network,
}

/// An order as a client sees it.
pub fn order_json(instance: &PublicKey, order: &OpenOrder) -> Value {
    match order {
        OpenOrder::Lease(order) => json!({
            "kind": "lease",
            "instance": instance.to_hex(),
            "order_id": order.id.to_string(),
            "seller_node": order.seller_node.to_string(),
            "min_capacity_sat": order.min_capacity_sat,
            "max_capacity_sat": order.max_capacity_sat,
            "duration_blocks": order.duration_blocks,
            "fee_base_sat": order.fee_base_sat,
            "fee_ppm": order.fee_ppm,
            "upfront_percent": order.upfront_percent,
            "min_confirmations": order.min_confirmations,
            "announce": order.announce,
            "bond_sat": order.bond_sat,
            "rules": order.rules,
            "expires_at": order.expires_at,
        }),
        OpenOrder::Ring(order) => json!({
            "kind": "ring",
            "instance": instance.to_hex(),
            "order_id": order.id.to_string(),
            "capacity_sat": order.capacity_sat,
            "slots": order.slots,
            "taken": order.taken,
            "announce": order.announce,
            "open_window_secs": order.open_window_secs,
            "bond_sat": order.bond_sat,
            "rules": order.rules,
            "expires_at": order.expires_at,
        }),
    }
}

impl Reader {
    /// One book over `only`, or over every usable instance: a single request through the shared
    /// relay connection, the newest version of each order, filtered and sorted
    /// ([`book::merge`]). With `records`, each lease also carries its seller's record, from one
    /// more read for all the sellers at once, and `records_complete` is false when that may not
    /// have brought all the relays hold. If it fails, the book is still answered and says so in
    /// `records_failed`.
    pub async fn orders(
        &self,
        params: &OrdersParams,
        only: Option<PublicKey>,
    ) -> Result<Value, ApiError> {
        let instances = match only {
            Some(key) => vec![key],
            None => self.instances.clone(),
        };
        let books = relay::fetch_books(&self.client, &instances, unix_now())
            .await
            .map_err(|e| ApiError::new(Code::Relay, e))?;
        let query = book::Query {
            leases: params.kind.map(|kind| kind == OrderKind::Lease),
            capacity_sat: params.capacity_sat,
            max_fee_sat: params.max_fee_sat,
        };
        let listed = book::merge(books.orders, self.network, &query);
        let mut orders: Vec<Value> = listed
            .iter()
            .map(|listed| {
                let mut value = order_json(&listed.instance, &listed.order);
                if let Some(price) = listed.price {
                    value["priced_capacity_sat"] = json!(price.capacity_sat);
                    value["fee_sat"] = json!(price.fee_sat);
                    value["ppb_per_block"] = json!(price.ppb_per_block);
                    value["seller_listings"] = json!(listed.seller_listings);
                }
                value
            })
            .collect();
        let mut answer = json!({
            "instances_silent": books.silent.iter().map(PublicKey::to_hex).collect::<Vec<_>>(),
            "relays_down": books.relays_down,
        });
        if params.records {
            let sellers: BTreeSet<secp256k1::PublicKey> = listed
                .iter()
                .filter_map(|listed| match &listed.order {
                    OpenOrder::Lease(order) => Some(order.seller_node),
                    OpenOrder::Ring(_) => None,
                })
                .collect();
            match self.records(&sellers).await {
                Ok((records, complete)) => {
                    answer["records_complete"] = json!(complete);
                    for (listed, value) in listed.iter().zip(orders.iter_mut()) {
                        if let OpenOrder::Lease(order) = &listed.order
                            && let Some(record) = records.get(&order.seller_node)
                        {
                            value["seller_record"] = json!(record);
                        }
                    }
                }
                Err(e) => answer["records_failed"] = json!(e.message),
            }
        }
        answer["orders"] = json!(orders);
        Ok(answer)
    }

    /// The records of `nodes`, from one read of the outcomes about any of them, read by
    /// [`record::read`] (the usable instances are the trusted ones) and counted per node, and
    /// whether that was all the relays hold ([`relay::fetch_outcomes`]).
    pub async fn records(
        &self,
        nodes: &BTreeSet<secp256k1::PublicKey>,
    ) -> Result<(BTreeMap<secp256k1::PublicKey, Record>, bool), ApiError> {
        if nodes.is_empty() {
            return Ok((BTreeMap::new(), true));
        }
        let hex: Vec<String> = nodes.iter().map(ToString::to_string).collect();
        let outcomes = relay::fetch_outcomes(&self.client, &hex, &self.instances)
            .await
            .map_err(|e| ApiError::new(Code::Relay, e))?;
        let stated = record::read(&outcomes.events, &self.instances, unix_now());
        let records = nodes
            .iter()
            .map(|node| (*node, record::summarize(node, &stated)))
            .collect();
        Ok((records, outcomes.complete))
    }

    /// `node`'s record: the outcomes about it on the relays, and whether all of them were read.
    pub async fn record(&self, node: &str) -> Result<Value, ApiError> {
        let key: secp256k1::PublicKey = node
            .parse()
            .map_err(|_| ApiError::bad_request("not a node key"))?;
        let hex = [node.to_string()];
        let outcomes = relay::fetch_outcomes(&self.client, &hex, &self.instances)
            .await
            .map_err(|e| ApiError::new(Code::Relay, e))?;
        let stated = record::read(&outcomes.events, &self.instances, unix_now());
        let summary = record::summarize(&key, &stated);
        Ok(json!({
            "node": node,
            "record": summary,
            "outcomes_read": stated.len(),
            "complete": outcomes.complete,
        }))
    }
}

#[cfg(test)]
mod tests {
    use bipnip_ln::hexutil;
    use mostro_core::node_binding::{Action, SignedStatement, Statement, sign_ln_message};
    use mostro_core::outcome::{
        ClosedBy, Deal, KIND_LIQUIDITY_OUTCOME, Outcome, OutcomeResult, Role,
    };
    use nostr_sdk::local_relay::LocalRelay;
    use nostr_sdk::prelude::{Event, EventBuilder, FinalizeEvent, Keys, Kind, Tag, Timestamp};
    use secp256k1::{Secp256k1, SecretKey};

    use super::*;

    /// What the relay gives at most for one request.
    const CAP: usize = 10;

    async fn relay() -> LocalRelay {
        let relay = LocalRelay::builder()
            .default_filter_limit(CAP)
            .max_filter_limit(CAP)
            .max_query_results(CAP)
            .build();
        relay.run().await.expect("the relay runs");
        relay
    }

    async fn store(relay: &LocalRelay, event: Event) {
        let stored = relay.add_event(event).await.expect("stored");
        assert!(stored.is_success());
    }

    fn node_key(n: u8) -> (SecretKey, secp256k1::PublicKey) {
        let mut b = [0u8; 32];
        b[31] = n;
        let sk = SecretKey::from_slice(&b).expect("key");
        (
            sk,
            secp256k1::PublicKey::from_secret_key(&Secp256k1::signing_only(), &sk),
        )
    }

    /// Node `n`'s binding of `keys`.
    fn bound(keys: &Keys, n: u8) -> String {
        let (sk, pk) = node_key(n);
        let key = keys.public_key().to_hex();
        let statement = Statement::new(Action::Bind, Network::Regtest, &key, pk, 1_000);
        let statement = statement.expect("statement");
        let node_signature = sign_ln_message(statement.text().as_bytes(), &sk);
        let signed = SignedStatement {
            statement,
            node_signature,
        };
        let event = signed.to_event_builder().finalize(keys);
        event.expect("sign").as_json()
    }

    /// An outcome between nodes 1 and 2, dated 2000: `keys` wrote it for `node`, or as an instance.
    fn outcome(deal: Deal, keys: &Keys, node: Option<u8>) -> Event {
        let (result, closer) = match deal {
            Deal::Lease => (
                OutcomeResult::ClosedEarly,
                Some(ClosedBy::Party(Role::Seller)),
            ),
            Deal::Ring => (OutcomeResult::Missing, None),
        };
        let outcome = Outcome {
            deal,
            subject: hexutil::encode(&[if closer.is_some() { 1 } else { 2 }; 32]),
            network: Network::Regtest,
            nodes: [node_key(1).1, node_key(2).1],
            result,
            closer,
            funding_height: closer.map(|_| 100),
            close_height: closer.map(|_| 150),
            outpoint: None,
            instance: None,
        };
        let content = node.map(|n| bound(keys, n)).unwrap_or_default();
        let event = outcome.to_event_builder(&content).expect("outcome");
        let event = event.custom_created_at(Timestamp::from(2_000));
        event.finalize(keys).expect("sign")
    }

    /// A node that closed a lease early and was missing in a ring. Strangers' events that name it
    /// must not make that disappear without a word, and never what a trusted instance says.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_bad_record_cannot_be_hidden_behind_strangers_events() {
        let relay = relay().await;
        let instance = Keys::generate();
        let client = relay::connected(&[relay.url().await.to_string()]).await;
        let reader = Reader {
            client: client.expect("connect"),
            instances: vec![instance.public_key()],
            network: Network::Regtest,
        };
        let key = node_key(1).1;
        let node = key.to_string();
        let read = async || {
            let answer = reader.record(&node).await.expect("answered");
            let (records, complete) = reader.records(&[key].into()).await.expect("answered");
            assert_eq!(json!(complete), answer["complete"]);
            assert_eq!(json!(records[&key]), answer["record"]);
            let count = |of: &str| answer["record"][of].as_u64().expect("a number");
            let read = answer["outcomes_read"].as_u64().expect("a number");
            (complete, read, count("closed_early"), count("missing"))
        };
        // Nobody has said anything about it: that is all there is.
        assert_eq!(read().await, (true, 0, 0, 0));
        for n in [1, 2] {
            store(&relay, outcome(Deal::Lease, &Keys::generate(), Some(n))).await;
        }
        store(&relay, outcome(Deal::Ring, &instance, None)).await;
        assert_eq!(read().await, (true, 3, 1, 1));

        let stranger = Keys::generate();
        let junk = async |from: u64, n: u64| {
            for at in from..from + n {
                let event = EventBuilder::new(Kind::Custom(KIND_LIQUIDITY_OUTCOME), "")
                    .tag(Tag::custom("n", vec![node.clone()]))
                    .custom_created_at(Timestamp::from(at));
                store(&relay, event.finalize(&stranger).expect("sign")).await;
            }
        };
        // More than the relay gives for one request.
        junk(3_000, 2 * CAP as u64).await;
        assert_eq!(read().await, (true, 3, 1, 1));
        // More than is read: the parties' word is gone, and the answer says that something is.
        junk(4_000, (relay::MAX_PAGES * CAP) as u64).await;
        assert_eq!(read().await, (false, 1, 0, 1));
        reader.client.shutdown().await;
    }
}
