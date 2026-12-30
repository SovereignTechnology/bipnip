//! Lease tests on a two-node simulator: hold invoices are real, signed BOLT 11 invoices; payments,
//! invoice states and channels live in one shared table both nodes read and write.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bipnip_ln::{ChannelType, NodeInfo};
use bitcoin::hashes::{Hash, sha256};
use bitcoin::secp256k1::{PublicKey, Secp256k1, SecretKey};
use lightning_invoice::{InvoiceBuilder, PaymentSecret};
use mostro_core::node_binding::{Action, SignedStatement, Statement, sign_ln_message};
use nostr_sdk::prelude::{EventBuilder, Keys};

use super::*;

mod run_tests;

pub(crate) use run_tests::owing_a_cancel;

pub(crate) const NOW: u64 = 1_794_800_000;

#[derive(Clone)]
pub(crate) struct Channel {
    pub(crate) opener: String,
    pub(crate) peer: String,
    pub(crate) outpoint: String,
    /// What the channel keeps through a splice. LND gives none.
    pub(crate) channel_id: Option<String>,
    pub(crate) capacity_sat: u64,
    pub(crate) announced: bool,
    pub(crate) confirmations: u32,
    /// Confirmed but never active, until a reconnect (#92).
    pub(crate) stalled: bool,
    /// What the node reports: anchors, unless a test says otherwise.
    pub(crate) channel_type: ChannelType,
}

#[derive(Default)]
pub(crate) struct World {
    pub(crate) invoices: HashMap<String, HoldState>,
    pub(crate) payments: HashMap<String, PaymentState>,
    pub(crate) channels: Vec<Channel>,
    /// How often a node was asked to reconnect to a peer.
    pub(crate) reconnects: u32,
    /// Every reconnect fails, as on a node that cannot do it.
    pub(crate) refuse_reconnects: bool,
    /// Every connect a node was asked for: the peer and the address dialed.
    pub(crate) dials: Vec<(String, String)>,
    /// Payment hashes of plain (not hold) invoices: paying one settles it at once.
    plain: HashSet<String>,
    /// When the nodes' invoices are dated, unix seconds; [`NOW`] unless a test sets it (one
    /// that runs on the real clock).
    pub(crate) clock: Option<u64>,
    /// The nodes delete an invoice once its time is up, paid or not.
    pub(crate) forgets_old_invoices: bool,
    /// Plain invoices the nodes give no answer about.
    pub(crate) unanswered_invoices: HashSet<String>,
    /// Channels that closed, by funding outpoint.
    pub(crate) closed: HashMap<String, bipnip_ln::ClosedChannel>,
    /// The nodes cannot list their closed channels (the call fails).
    pub(crate) closed_lookup_fails: bool,
    /// What the public graph shows of a node, by node key: public channels and capacity. A
    /// node not here is not in the graph.
    pub(crate) graph: HashMap<String, (u32, u64)>,
    /// Until when a node keeps back what the graph shows (unix seconds).
    pub(crate) graph_held_until: u64,
    /// The nodes' block height; 200 unless a test sets it.
    pub(crate) height: Option<u32>,
    /// What the nodes say of their height next, one answer after the other, before `height`: a
    /// block that comes in between two calls.
    pub(crate) next_heights: std::collections::VecDeque<u32>,
    /// When an accepted hold invoice's HTLC expires, by payment hash. A hash not here is one
    /// whose expiry the node cannot tell.
    pub(crate) lock_expiry: HashMap<String, u32>,
    /// How many channel opens to refuse next, as a peer with a pending channel already does.
    pub(crate) refuse_opens: u32,
    /// How many channel opens to fund and then answer with an error, as an answer lost on the way.
    pub(crate) lose_open_answers: u32,
    /// How many channel opens to leave without an answer and without a channel, as when the other
    /// node takes the connection and says nothing.
    pub(crate) unanswered_opens: u32,
    /// How many channel opens to fail next before the node is asked, as when it cannot reach the
    /// other node.
    pub(crate) fail_opens: u32,
    /// The node takes an open and says nothing, for as long as anybody waits.
    pub(crate) silent_opens: bool,
    /// How often a node was asked to open a channel.
    pub(crate) opens_asked: u32,
    /// What the nodes say of how long they may still go through with an unanswered open.
    pub(crate) open_ends_after: Option<std::time::Duration>,
    /// How many channel lists to fail next, as a node that does not answer.
    pub(crate) fail_channel_lists: u32,
    /// Peers whose channels the nodes give no answer about.
    pub(crate) unanswered_peers: HashSet<String>,
    /// How many channel lists to answer next without any channel, as a node that has not seen
    /// them yet.
    pub(crate) hide_channel_lists: u32,
    /// After how many more channel lists every channel is closed.
    pub(crate) close_after_lists: Option<u32>,
    /// How long a node takes for each channel list.
    pub(crate) channel_lists_take: std::time::Duration,
    /// How many payment lookups to fail next, as a node that does not answer.
    pub(crate) fail_payment_lookups: u32,
    /// The same for the question where a payment stands.
    pub(crate) fail_payment_states: u32,
    /// The same for a new plain invoice.
    pub(crate) fail_invoices: u32,
    /// The same for the question when a locked payment expires.
    pub(crate) fail_lock_expiries: u32,
    /// The same for the cancel of a hold invoice.
    pub(crate) fail_cancels: u32,
    /// What a node answers when it is asked to pay, if it does not pay.
    pub(crate) pays_nothing: Option<Result<PaymentState, BackendError>>,
    /// The node pays and says nothing, for as long as anybody waits.
    pub(crate) silent_payments: bool,
    /// How often a node was asked to pay and did not.
    pub(crate) tries: u32,
    /// How many times to fail next when a hold invoice is to be settled.
    pub(crate) fail_settles: u32,
}

pub(crate) struct Node {
    pub(crate) world: Arc<Mutex<World>>,
    pub(crate) secret: SecretKey,
    pub(crate) network: &'static str,
}

pub(crate) fn secret(n: u8) -> SecretKey {
    SecretKey::from_slice(&[n; 32]).expect("key")
}

fn pubkey(sk: &SecretKey) -> String {
    PublicKey::from_secret_key(&Secp256k1::signing_only(), sk).to_string()
}

/// A signed BOLT 11 invoice from `sk`.
fn invoice(
    sk: &SecretKey,
    currency: Currency,
    payment_hash: &str,
    amount_msat: u64,
    expiry_secs: u32,
    cltv_delta: u32,
) -> String {
    invoice_at(
        sk,
        currency,
        payment_hash,
        amount_msat,
        expiry_secs,
        cltv_delta,
        NOW,
        "test",
    )
}

/// A signed BOLT 11 invoice from `sk`, dated `at` (unix seconds).
#[allow(clippy::too_many_arguments)]
fn invoice_at(
    sk: &SecretKey,
    currency: Currency,
    payment_hash: &str,
    amount_msat: u64,
    expiry_secs: u32,
    cltv_delta: u32,
    at: u64,
    description: &str,
) -> String {
    let hash =
        sha256::Hash::from_slice(&hexutil::decode(payment_hash).expect("hex")).expect("hash");
    InvoiceBuilder::new(currency)
        .description(description.into())
        .payment_hash(hash)
        .payment_secret(PaymentSecret([7u8; 32]))
        .duration_since_epoch(Duration::from_secs(at))
        .min_final_cltv_expiry_delta(u64::from(cltv_delta))
        .expiry_time(Duration::from_secs(u64::from(expiry_secs)))
        .amount_milli_satoshis(amount_msat)
        .build_signed(|m| Secp256k1::signing_only().sign_ecdsa_recoverable(m, sk))
        .expect("invoice")
        .to_string()
}

impl Node {
    pub(crate) fn id(&self) -> String {
        pubkey(&self.secret)
    }

    /// What this node says of `key` at `at`, as an event that is still to be signed.
    pub(crate) fn says(
        &self,
        action: Action,
        network: Network,
        key: &Keys,
        at: u64,
    ) -> EventBuilder {
        let secret = secp256k1::SecretKey::from_slice(&self.secret.secret_bytes()).expect("key");
        let node = self.id().parse().expect("key");
        let key = key.public_key().to_hex();
        let statement = Statement::new(action, network, &key, node, at).expect("statement");
        SignedStatement {
            node_signature: sign_ln_message(statement.text().as_bytes(), &secret),
            statement,
        }
        .to_event_builder()
    }
}

/// A node of a kind that cannot hold a payment (as an LDK Server cannot): everything else is
/// the node inside.
pub(crate) struct NoHold(pub(crate) Node);

#[async_trait]
impl LightningBackend for NoHold {
    async fn node_info(&self) -> Result<NodeInfo, BackendError> {
        self.0.node_info().await
    }
    async fn sign_message(&self, msg: &[u8]) -> Result<String, BackendError> {
        self.0.sign_message(msg).await
    }
    async fn add_hold_invoice(&self, _: &HoldInvoiceRequest) -> Result<String, BackendError> {
        Err(BackendError::Unsupported("this node holds no payments"))
    }
    async fn hold_invoice_state(&self, _: &str) -> Result<HoldState, BackendError> {
        Err(BackendError::Unsupported("this node holds no payments"))
    }
    fn max_hold_cltv_delta(&self) -> Option<u32> {
        self.0.max_hold_cltv_delta()
    }
    async fn settle_hold_invoice(&self, _: &str) -> Result<(), BackendError> {
        Err(BackendError::Unsupported("this node holds no payments"))
    }
    async fn cancel_hold_invoice(&self, _: &str) -> Result<(), BackendError> {
        Err(BackendError::Unsupported("this node holds no payments"))
    }
    async fn pay_invoice(
        &self,
        bolt11: &str,
        max_fee_msat: u64,
        wait_secs: u32,
    ) -> Result<PaymentState, BackendError> {
        self.0.pay_invoice(bolt11, max_fee_msat, wait_secs).await
    }
    async fn payment_state(&self, hash: &str) -> Result<PaymentState, BackendError> {
        self.0.payment_state(hash).await
    }
    async fn payment_lookup(&self, hash: &str) -> Result<Option<PaymentState>, BackendError> {
        self.0.payment_lookup(hash).await
    }
    async fn add_invoice(
        &self,
        amount_msat: u64,
        expiry_secs: u32,
        description: &str,
    ) -> Result<String, BackendError> {
        self.0
            .add_invoice(amount_msat, expiry_secs, description)
            .await
    }
    async fn invoice_state(&self, bolt11: &str) -> Result<bipnip_ln::InvoiceStatus, BackendError> {
        self.0.invoice_state(bolt11).await
    }
    async fn closed_channel(
        &self,
        remote: &str,
        outpoint: &str,
    ) -> Result<Option<bipnip_ln::ClosedChannel>, BackendError> {
        self.0.closed_channel(remote, outpoint).await
    }
    fn close_lag_blocks(&self) -> u32 {
        self.0.close_lag_blocks()
    }
    async fn connect(&self, pubkey: &str, addr: &str) -> Result<(), BackendError> {
        self.0.connect(pubkey, addr).await
    }
    async fn reconnect(&self, pubkey: &str) -> Result<(), BackendError> {
        self.0.reconnect(pubkey).await
    }
    async fn open_channel(&self, req: &OpenRequest) -> Result<String, BackendError> {
        self.0.open_channel(req).await
    }
    async fn channels_with(&self, remote: &str) -> Result<Vec<ChannelView>, BackendError> {
        self.0.channels_with(remote).await
    }
    async fn graph_node(&self, node: &str) -> Result<Option<(u32, u64)>, BackendError> {
        self.0.graph_node(node).await
    }
    async fn graph_channels(
        &self,
        node: &str,
    ) -> Result<Vec<bipnip_ln::GraphChannel>, BackendError> {
        self.0.graph_channels(node).await
    }
}

#[async_trait]
impl LightningBackend for Node {
    async fn node_info(&self) -> Result<NodeInfo, BackendError> {
        let mut w = self.world.lock().expect("world");
        Ok(NodeInfo {
            node_pubkey: self.id(),
            network: self.network.to_string(),
            block_height: w.next_heights.pop_front().or(w.height).unwrap_or(200),
            synced: true,
        })
    }
    async fn sign_message(&self, msg: &[u8]) -> Result<String, BackendError> {
        // As a node's `signmessage` does, so a binding made through this node verifies.
        let secret = secp256k1::SecretKey::from_slice(&self.secret.secret_bytes()).expect("key");
        Ok(mostro_core::node_binding::sign_ln_message(msg, &secret))
    }
    async fn add_hold_invoice(&self, req: &HoldInvoiceRequest) -> Result<String, BackendError> {
        let mut w = self.world.lock().expect("world");
        w.invoices.insert(req.payment_hash.clone(), HoldState::Open);
        Ok(invoice_at(
            &self.secret,
            Currency::Regtest,
            &req.payment_hash,
            req.amount_msat,
            req.expiry_secs,
            req.cltv_delta,
            w.clock.unwrap_or(NOW),
            &req.description,
        ))
    }
    async fn hold_invoice_state(&self, hash: &str) -> Result<HoldState, BackendError> {
        let w = self.world.lock().expect("world");
        w.invoices
            .get(hash)
            .copied()
            .ok_or(BackendError::Rejected("no such invoice".into()))
    }
    async fn settle_hold_invoice(&self, preimage: &str) -> Result<(), BackendError> {
        let hash = sha256_hex(&hexutil::decode(preimage).expect("hex"));
        let mut w = self.world.lock().expect("world");
        if w.fail_settles > 0 {
            w.fail_settles -= 1;
            return Err(BackendError::Unavailable("no answer".into()));
        }
        match w.invoices.get(&hash) {
            Some(HoldState::Accepted) => {
                w.invoices.insert(hash.clone(), HoldState::Settled);
                w.payments.insert(
                    hash,
                    PaymentState::Succeeded {
                        preimage: preimage.to_string(),
                    },
                );
                Ok(())
            }
            _ => Err(BackendError::Rejected("invoice not accepted".into())),
        }
    }
    async fn hold_htlc_expiry(&self, hash: &str) -> Result<Option<u32>, BackendError> {
        let mut w = self.world.lock().expect("world");
        if w.fail_lock_expiries > 0 {
            w.fail_lock_expiries -= 1;
            return Err(BackendError::Rejected("the node does not answer".into()));
        }
        Ok(match w.invoices.get(hash) {
            Some(HoldState::Accepted) => w.lock_expiry.get(hash).copied(),
            _ => None,
        })
    }
    async fn cancel_hold_invoice(&self, hash: &str) -> Result<(), BackendError> {
        let mut w = self.world.lock().expect("world");
        if w.fail_cancels > 0 {
            w.fail_cancels -= 1;
            return Err(BackendError::Rejected("the node does not answer".into()));
        }
        w.invoices.insert(hash.to_string(), HoldState::Canceled);
        if w.payments.contains_key(hash) {
            w.payments.insert(
                hash.to_string(),
                PaymentState::Failed {
                    reason: "cancelled by the payee".into(),
                },
            );
        }
        Ok(())
    }
    async fn pay_invoice(
        &self,
        bolt11: &str,
        _: u64,
        _: u32,
    ) -> Result<PaymentState, BackendError> {
        let parsed = Bolt11Invoice::from_str(bolt11).expect("invoice");
        let hash = parsed.payment_hash().to_string();
        let silent = {
            let mut w = self.world.lock().expect("world");
            if w.silent_payments {
                w.payments.insert(hash.clone(), PaymentState::InFlight);
            }
            w.silent_payments
        };
        if silent {
            return std::future::pending().await;
        }
        let mut w = self.world.lock().expect("world");
        if let Some(answer) = w.pays_nothing.clone() {
            w.tries += 1;
            return answer;
        }
        if w.plain.contains(&hash) {
            let paid = PaymentState::Succeeded {
                preimage: "00".repeat(32),
            };
            w.invoices.insert(hash.clone(), HoldState::Settled);
            w.payments.insert(hash, paid.clone());
            return Ok(paid);
        }
        if w.invoices.get(&hash) == Some(&HoldState::Canceled) {
            let failed = PaymentState::Failed {
                reason: "the payee takes no payment for it".into(),
            };
            w.payments.insert(hash, failed.clone());
            return Ok(failed);
        }
        if w.invoices.get(&hash) == Some(&HoldState::Open) {
            w.invoices.insert(hash.clone(), HoldState::Accepted);
        }
        w.payments.insert(hash, PaymentState::InFlight);
        Ok(PaymentState::InFlight)
    }
    async fn payment_state(&self, hash: &str) -> Result<PaymentState, BackendError> {
        let mut w = self.world.lock().expect("world");
        if w.fail_payment_states > 0 {
            w.fail_payment_states -= 1;
            return Err(BackendError::Rejected("the node does not answer".into()));
        }
        w.payments
            .get(hash)
            .cloned()
            .ok_or(BackendError::Rejected("no such payment".into()))
    }
    async fn payment_lookup(&self, hash: &str) -> Result<Option<PaymentState>, BackendError> {
        let mut w = self.world.lock().expect("world");
        if w.fail_payment_lookups > 0 {
            w.fail_payment_lookups -= 1;
            return Err(BackendError::Rejected("the node does not answer".into()));
        }
        Ok(w.payments.get(hash).cloned())
    }
    async fn invoice_state(&self, bolt11: &str) -> Result<bipnip_ln::InvoiceStatus, BackendError> {
        let parsed = Bolt11Invoice::from_str(bolt11)
            .map_err(|_| BackendError::Rejected("not an invoice".into()))?;
        let hash = parsed.payment_hash().to_string();
        let w = self.world.lock().expect("world");
        if !w.plain.contains(&hash) {
            return Err(BackendError::Rejected("no such invoice".into()));
        }
        if w.unanswered_invoices.contains(bolt11) {
            return Err(BackendError::Rejected("the node does not answer".into()));
        }
        let now = w.clock.unwrap_or(NOW);
        let expires_at = parsed.expires_at().map_or(u64::MAX, |at| at.as_secs());
        Ok(match w.invoices.get(&hash) {
            _ if w.forgets_old_invoices && now >= expires_at => bipnip_ln::InvoiceStatus::Unknown,
            Some(HoldState::Settled) => bipnip_ln::InvoiceStatus::Paid,
            Some(HoldState::Canceled) => bipnip_ln::InvoiceStatus::Expired,
            _ if now >= expires_at => bipnip_ln::InvoiceStatus::Expired,
            _ => bipnip_ln::InvoiceStatus::Unpaid,
        })
    }
    async fn closed_channel(
        &self,
        _: &str,
        outpoint: &str,
    ) -> Result<Option<bipnip_ln::ClosedChannel>, BackendError> {
        let w = self.world.lock().expect("world");
        if w.closed_lookup_fails {
            return Err(BackendError::Rejected("closed channels unavailable".into()));
        }
        Ok(w.closed.get(outpoint).copied())
    }
    /// The simulated nodes drop a channel from their lists the moment it is closed.
    fn close_lag_blocks(&self) -> u32 {
        0
    }
    async fn add_invoice(
        &self,
        amount_msat: u64,
        expiry_secs: u32,
        description: &str,
    ) -> Result<String, BackendError> {
        let mut w = self.world.lock().expect("world");
        if w.fail_invoices > 0 {
            w.fail_invoices -= 1;
            return Err(BackendError::Rejected("the node does not answer".into()));
        }
        let hash = sha256_hex(format!("plain invoice {}", w.plain.len()).as_bytes());
        w.invoices.insert(hash.clone(), HoldState::Open);
        w.plain.insert(hash.clone());
        Ok(invoice_at(
            &self.secret,
            Currency::Regtest,
            &hash,
            amount_msat,
            expiry_secs,
            18,
            w.clock.unwrap_or(NOW),
            description,
        ))
    }
    async fn connect(&self, peer: &str, address: &str) -> Result<(), BackendError> {
        let mut w = self.world.lock().expect("world");
        w.dials.push((peer.to_string(), address.to_string()));
        Ok(())
    }
    /// Sets up again every stalled channel with the peer, and counts the reconnect.
    async fn reconnect(&self, remote: &str) -> Result<(), BackendError> {
        let me = self.id();
        let mut w = self.world.lock().expect("world");
        if w.refuse_reconnects {
            return Err(BackendError::Unsupported("reconnecting a peer"));
        }
        w.reconnects += 1;
        for c in w.channels.iter_mut().filter(|c| {
            (c.opener == me && c.peer == remote) || (c.peer == me && c.opener == remote)
        }) {
            c.stalled = false;
        }
        Ok(())
    }
    async fn open_channel(&self, req: &OpenRequest) -> Result<String, BackendError> {
        let silent = {
            let mut w = self.world.lock().expect("world");
            w.opens_asked += 1;
            w.silent_opens
        };
        if silent {
            return std::future::pending().await;
        }
        let mut w = self.world.lock().expect("world");
        if w.fail_opens > 0 {
            w.fail_opens -= 1;
            return Err(BackendError::Unavailable("no connection in time".into()));
        }
        if w.unanswered_opens > 0 {
            w.unanswered_opens -= 1;
            return Err(BackendError::MayOpen("no answer in time".into()));
        }
        if w.refuse_opens > 0 {
            w.refuse_opens -= 1;
            return Err(BackendError::Rejected(
                "Number of pending channels exceed maximum".into(),
            ));
        }
        let outpoint = format!("{}:{}", "cd".repeat(32), w.channels.len());
        w.channels.push(Channel {
            opener: self.id(),
            peer: req.remote_pubkey.clone(),
            outpoint: outpoint.clone(),
            channel_id: Some(sha256_hex(outpoint.as_bytes())),
            capacity_sat: req.capacity_sat,
            announced: req.announce,
            confirmations: 0,
            stalled: false,
            channel_type: ChannelType::Anchors,
        });
        if w.lose_open_answers > 0 {
            w.lose_open_answers -= 1;
            return Err(BackendError::MayOpen("the answer was lost".into()));
        }
        Ok(outpoint)
    }
    async fn may_still_open(
        &self,
        _: &str,
        ago: std::time::Duration,
    ) -> Result<bool, BackendError> {
        let w = self.world.lock().expect("world");
        Ok(w.open_ends_after.is_none_or(|after| ago < after))
    }
    async fn channels_with(&self, remote: &str) -> Result<Vec<ChannelView>, BackendError> {
        let me = self.id();
        let takes = self.world.lock().expect("world").channel_lists_take;
        std::thread::sleep(takes);
        let mut w = self.world.lock().expect("world");
        if w.fail_channel_lists > 0 {
            w.fail_channel_lists -= 1;
            return Err(BackendError::Unavailable("the node did not answer".into()));
        }
        if w.unanswered_peers.contains(remote) {
            return Err(BackendError::Unavailable("the node did not answer".into()));
        }
        if w.hide_channel_lists > 0 {
            w.hide_channel_lists -= 1;
            return Ok(Vec::new());
        }
        match w.close_after_lists {
            Some(0) => w.channels.clear(),
            left => w.close_after_lists = left.map(|left| left - 1),
        }
        Ok(w.channels
            .iter()
            .filter(|c| {
                (c.opener == me && c.peer == remote) || (c.peer == me && c.opener == remote)
            })
            .map(|c| ChannelView {
                remote_pubkey: remote.to_string(),
                funding_outpoint: c.outpoint.clone(),
                channel_id: c.channel_id.clone(),
                capacity_sat: c.capacity_sat,
                local_initiator: c.opener == me,
                announced: c.announced,
                confirmations: c.confirmations,
                active: c.confirmations > 0 && !c.stalled,
                channel_type: c.channel_type,
            })
            .collect())
    }
    async fn graph_node(&self, node: &str) -> Result<Option<(u32, u64)>, BackendError> {
        let held_until = self.world.lock().expect("world").graph_held_until;
        while cmd::unix_now() < held_until {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let w = self.world.lock().expect("world");
        Ok(w.graph.get(node).copied())
    }
    /// The simulated graph: every announced channel with six confirmations, as gossip would
    /// carry it.
    async fn graph_channels(
        &self,
        node: &str,
    ) -> Result<Vec<bipnip_ln::GraphChannel>, BackendError> {
        let w = self.world.lock().expect("world");
        Ok(w.channels
            .iter()
            .filter(|c| c.announced && c.confirmations >= 6 && (c.opener == node || c.peer == node))
            .map(|c| bipnip_ln::GraphChannel {
                peer: if c.opener == node {
                    c.peer.clone()
                } else {
                    c.opener.clone()
                },
                capacity_sat: c.capacity_sat,
                funding_outpoint: c.outpoint.clone(),
            })
            .collect())
    }
}

fn pair() -> (Node, Node, Arc<Mutex<World>>) {
    let world = Arc::new(Mutex::new(World::default()));
    let node = |n: u8| Node {
        world: world.clone(),
        secret: secret(n),
        network: "regtest",
    };
    (node(1), node(2), world)
}

fn terms() -> LeaseTerms {
    LeaseTerms {
        capacity_sat: 2_000_000,
        duration_blocks: 4_320,
        fee_base_sat: 1_000,
        fee_ppm: 2_500,
        upfront_percent: 50,
        min_confirmations: 3,
        announce: true,
    }
}

pub(crate) fn confirm(world: &Arc<Mutex<World>>, outpoint: &str, confirmations: u32) {
    let mut w = world.lock().expect("world");
    for c in w.channels.iter_mut().filter(|c| c.outpoint == outpoint) {
        c.confirmations = confirmations;
    }
}

/// Splices the channel at `outpoint` to `capacity_sat`, as both nodes show it once that is locked
/// in: under the outpoint of its new funding transaction, which the confirmations count from. The
/// new outpoint.
pub(crate) fn splice(world: &Arc<Mutex<World>>, outpoint: &str, capacity_sat: u64) -> String {
    let mut w = world.lock().expect("world");
    let mut channels = w.channels.iter_mut();
    let channel = channels
        .find(|c| c.outpoint == outpoint)
        .expect("an open channel");
    channel.outpoint = format!("{}:1", sha256_hex(outpoint.as_bytes()));
    channel.capacity_sat = capacity_sat;
    channel.confirmations = 6;
    channel.outpoint.clone()
}

/// Buyer and seller up to the point where the buyer's payment is locked.
async fn locked(seller: &Node, buyer: &Node) -> (BuyerLease, SellerLease) {
    let b = BuyerLease::start(buyer, &seller.id(), Network::Regtest, terms(), NOW)
        .await
        .expect("start");
    let s = SellerLease::accept(seller, &b.contract().text())
        .await
        .expect("accept");
    let bolt11 = s
        .upfront_invoice(seller, DEFAULT_SELLER_CLTV_DELTA)
        .await
        .expect("invoice");
    let state = b
        .pay_upfront(buyer, &bolt11, 10_000, DEFAULT_MAX_CLTV_DELTA)
        .await
        .expect("pay");
    assert_eq!(state, PaymentState::InFlight);
    (b, s)
}

#[tokio::test]
async fn a_lease_runs_end_to_end_and_the_preimage_leaves_only_after_the_check() {
    let (seller, buyer, world) = pair();
    let (b, s) = locked(&seller, &buyer).await;
    assert!(s.payment_locked(&seller).await.expect("locked"));

    let outpoint = s.open(&seller, None, 2).await.expect("open");
    // Unconfirmed: the buyer's node sees it, but the check refuses, so nothing can be released.
    let early = b
        .verify_channel(&buyer, &outpoint, None)
        .await
        .expect_err("too early");
    assert!(matches!(early, LeaseStepError::Channel(_)), "{early}");
    confirm(&world, &outpoint, 2);
    assert!(b.verify_channel(&buyer, &outpoint, None).await.is_err());

    confirm(&world, &outpoint, 3);
    let proof = b
        .verify_channel(&buyer, &outpoint, None)
        .await
        .expect("verified");
    assert_eq!(proof.funding_outpoint(), outpoint);
    let preimage = b.release(&proof).expect("release");
    s.settle(&seller, &preimage).await.expect("settle");

    assert_eq!(
        b.payment_state(&buyer).await.expect("state"),
        PaymentState::Succeeded { preimage }
    );
    assert!(
        !s.payment_locked(&seller)
            .await
            .expect("settled, not locked")
    );
}

#[tokio::test]
async fn the_seller_cannot_open_before_the_payment_is_locked() {
    let (seller, buyer, world) = pair();
    let b = BuyerLease::start(&buyer, &seller.id(), Network::Regtest, terms(), NOW)
        .await
        .expect("start");
    let s = SellerLease::accept(&seller, &b.contract().text())
        .await
        .expect("accept");
    s.upfront_invoice(&seller, DEFAULT_SELLER_CLTV_DELTA)
        .await
        .expect("invoice");
    let err = s.open(&seller, None, 2).await.expect_err("not locked");
    assert!(
        matches!(err, LeaseStepError::NotLocked(HoldState::Open)),
        "{err}"
    );
    assert!(world.lock().expect("world").channels.is_empty());
}

#[tokio::test]
async fn the_hold_invoice_must_outlast_the_confirmation_wait() {
    let (seller, buyer, world) = pair();
    let slow = LeaseTerms {
        min_confirmations: 120,
        ..terms()
    };
    let b = BuyerLease::start(&buyer, &seller.id(), Network::Regtest, slow, NOW)
        .await
        .expect("start");
    let s = SellerLease::accept(&seller, &b.contract().text())
        .await
        .expect("accept");
    let needed = 120 + SELLER_SETTLE_MARGIN_BLOCKS;
    // One day of blocks is not enough room for a 120-confirmation wait: no invoice is made.
    let err = s
        .upfront_invoice(&seller, DEFAULT_SELLER_CLTV_DELTA)
        .await
        .expect_err("too short");
    assert!(
        matches!(err, LeaseStepError::HoldWindow { cltv_delta, needed: n }
            if cltv_delta == DEFAULT_SELLER_CLTV_DELTA && n == needed),
        "{err}"
    );
    assert!(s.upfront_invoice(&seller, needed - 1).await.is_err());
    assert!(world.lock().expect("world").invoices.is_empty());
    // The smallest delta that fits is accepted, and the buyer's default limit still covers it.
    let bolt11 = s.upfront_invoice(&seller, needed).await.expect("invoice");
    assert!(needed <= DEFAULT_MAX_CLTV_DELTA);
    assert!(check_upfront_invoice(&bolt11, b.contract(), DEFAULT_MAX_CLTV_DELTA).is_ok());
}

#[tokio::test]
async fn invoices_that_differ_from_the_contract_are_never_paid() {
    let (seller, buyer, world) = pair();
    let b = BuyerLease::start(&buyer, &seller.id(), Network::Regtest, terms(), NOW)
        .await
        .expect("start");
    let hash = b.contract().payment_hash.clone();
    let upfront_msat = 3_000_000;
    let stranger = secret(9);
    let other_hash = "ef".repeat(32);
    let cases = [
        (
            invoice(
                &secret(1),
                Currency::Regtest,
                &hash,
                upfront_msat + 1,
                3600,
                144,
            ),
            "amount",
        ),
        (
            invoice(&stranger, Currency::Regtest, &hash, upfront_msat, 3600, 144),
            "payee",
        ),
        (
            invoice(
                &secret(1),
                Currency::Regtest,
                &other_hash,
                upfront_msat,
                3600,
                144,
            ),
            "hash",
        ),
        (
            invoice(
                &secret(1),
                Currency::Bitcoin,
                &hash,
                upfront_msat,
                3600,
                144,
            ),
            "network",
        ),
        (
            invoice(
                &secret(1),
                Currency::Regtest,
                &hash,
                upfront_msat,
                MAX_HOLD_SECS + 1,
                144,
            ),
            "expiry",
        ),
        (
            invoice(
                &secret(1),
                Currency::Regtest,
                &hash,
                upfront_msat,
                3600,
                289,
            ),
            "cltv",
        ),
        ("lnbcrt1notaninvoice".to_string(), "garbage"),
    ];
    for (bolt11, what) in cases {
        let err = b
            .pay_upfront(&buyer, &bolt11, 10_000, DEFAULT_MAX_CLTV_DELTA)
            .await
            .expect_err(what);
        assert!(matches!(err, LeaseStepError::Invoice(_)), "{what}: {err}");
    }
    assert!(
        world.lock().expect("world").payments.is_empty(),
        "nothing was paid"
    );
    // The matching invoice is accepted.
    let good = invoice(
        &secret(1),
        Currency::Regtest,
        &hash,
        upfront_msat,
        MAX_HOLD_SECS,
        288,
    );
    assert!(check_upfront_invoice(&good, b.contract(), DEFAULT_MAX_CLTV_DELTA).is_ok());
}

#[tokio::test]
async fn channels_that_differ_from_the_contract_release_nothing() {
    let (seller, buyer, world) = pair();
    let (b, _s) = locked(&seller, &buyer).await;
    let stranger = pubkey(&secret(9));
    let typed = |opener: &str, peer: &str, capacity_sat: u64, announced: bool, kind| {
        let mut w = world.lock().expect("world");
        let outpoint = format!("{}:{}", "cd".repeat(32), w.channels.len());
        w.channels.push(Channel {
            opener: opener.to_string(),
            peer: peer.to_string(),
            outpoint: outpoint.clone(),
            channel_id: None,
            capacity_sat,
            announced,
            confirmations: 6,
            stalled: false,
            channel_type: kind,
        });
        outpoint
    };
    let push = |opener: &str, peer: &str, capacity_sat: u64, announced: bool| {
        typed(opener, peer, capacity_sat, announced, ChannelType::Anchors)
    };
    let small = push(&seller.id(), &buyer.id(), 1_999_999, true);
    let private = push(&seller.id(), &buyer.id(), 2_000_000, false);
    let ours = push(&buyer.id(), &seller.id(), 2_000_000, true);
    let elsewhere = push(&stranger, &buyer.id(), 2_000_000, true);
    // An offer can name only anchors or taproot (#91): no lease is for any other type, and a
    // type the node does not report cannot be checked.
    let (seller_id, buyer_id) = (seller.id(), buyer.id());
    let of_type = |kind| typed(&seller_id, &buyer_id, 2_000_000, true, kind);
    let legacy = of_type(ChannelType::Other("legacy"));
    let remotekey = of_type(ChannelType::Other("static_remotekey"));
    let unreported = of_type(ChannelType::Unknown);
    for (outpoint, what) in [
        (legacy.as_str(), "a legacy channel"),
        (remotekey.as_str(), "a static_remotekey channel"),
        (
            unreported.as_str(),
            "a channel whose type the node does not report",
        ),
        (small.as_str(), "capacity"),
        (private.as_str(), "unannounced"),
        (ours.as_str(), "funded by the buyer"),
        (elsewhere.as_str(), "a channel with another node"),
        ("ab:0", "an outpoint our node does not have"),
    ] {
        let err = b
            .verify_channel(&buyer, outpoint, None)
            .await
            .expect_err(what);
        assert!(matches!(err, LeaseStepError::Channel(_)), "{what}: {err}");
    }
    // A larger channel than agreed is fine, and so is a taproot one.
    let larger = push(&seller.id(), &buyer.id(), 2_500_000, true);
    assert!(b.verify_channel(&buyer, &larger, None).await.is_ok());
    let taproot = of_type(ChannelType::Taproot);
    assert!(b.verify_channel(&buyer, &taproot, None).await.is_ok());
}

#[tokio::test]
async fn a_proof_from_another_lease_releases_nothing() {
    let (seller, buyer, world) = pair();
    let (first, s) = locked(&seller, &buyer).await;
    let outpoint = s.open(&seller, None, 2).await.expect("open");
    confirm(&world, &outpoint, 3);
    let proof = first
        .verify_channel(&buyer, &outpoint, None)
        .await
        .expect("verified");

    let second = BuyerLease::start(&buyer, &seller.id(), Network::Regtest, terms(), NOW + 1)
        .await
        .expect("start");
    let err = second.release(&proof).expect_err("another lease");
    assert!(matches!(err, LeaseStepError::NotOurLease(_)), "{err}");
    assert!(first.release(&proof).is_ok());
}

#[tokio::test]
async fn a_wrong_preimage_is_refused_and_a_cancel_refunds_the_buyer() {
    let (seller, buyer, _world) = pair();
    let (b, s) = locked(&seller, &buyer).await;
    let err = s
        .settle(&seller, &"11".repeat(32))
        .await
        .expect_err("wrong");
    assert!(matches!(err, LeaseStepError::WrongPreimage), "{err}");
    assert!(matches!(
        s.settle(&seller, "zz").await,
        Err(LeaseStepError::WrongPreimage)
    ));
    assert!(s.payment_locked(&seller).await.expect("still locked"));

    s.cancel(&seller).await.expect("cancel");
    assert!(matches!(
        b.payment_state(&buyer).await.expect("state"),
        PaymentState::Failed { .. }
    ));
    let err = s.open(&seller, None, 2).await.expect_err("cancelled");
    assert!(
        matches!(err, LeaseStepError::NotLocked(HoldState::Canceled)),
        "{err}"
    );
}

#[tokio::test]
async fn contracts_for_other_nodes_or_networks_are_refused() {
    let (seller, buyer, _world) = pair();
    let b = BuyerLease::start(&buyer, &seller.id(), Network::Regtest, terms(), NOW)
        .await
        .expect("start");
    // The buyer's own node is not the seller this contract names.
    let err = SellerLease::accept(&buyer, &b.contract().text())
        .await
        .expect_err("not the seller");
    assert!(matches!(err, LeaseStepError::NotOurLease(_)), "{err}");
    assert!(
        SellerLease::accept(&seller, "bipnip-lease:v1:nonsense")
            .await
            .is_err()
    );

    let err = BuyerLease::start(&buyer, &seller.id(), Network::Bitcoin, terms(), NOW)
        .await
        .expect_err("network");
    assert!(matches!(err, LeaseStepError::NotOurLease(_)), "{err}");
    let bad_terms = LeaseTerms {
        upfront_percent: 0,
        ..terms()
    };
    assert!(matches!(
        BuyerLease::start(&buyer, &seller.id(), Network::Regtest, bad_terms, NOW).await,
        Err(LeaseStepError::Contract(_))
    ));
    // A lease with oneself is refused.
    assert!(
        BuyerLease::start(&buyer, &buyer.id(), Network::Regtest, terms(), NOW)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn the_preimage_is_fresh_per_lease_and_never_printed() {
    let (seller, buyer, _world) = pair();
    let a = BuyerLease::start(&buyer, &seller.id(), Network::Regtest, terms(), NOW)
        .await
        .expect("a");
    let b = BuyerLease::start(&buyer, &seller.id(), Network::Regtest, terms(), NOW)
        .await
        .expect("b");
    assert_ne!(a.contract().payment_hash, b.contract().payment_hash);
    let shown = format!("{a:?}");
    assert!(shown.contains("redacted"));
    assert!(!shown.contains(&hexutil::encode(&a.preimage)));
    assert!(!a.contract().text().contains(&hexutil::encode(&a.preimage)));
}
