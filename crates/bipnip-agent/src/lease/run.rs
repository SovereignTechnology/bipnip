//! One lease driven by messages: the seller's side ([`SellerRun`]) and the buyer's ([`BuyerRun`]).
//!
//! Each takes the messages [`crate::lease_wire::open`] read, plus a periodic [`SellerRun::tick`]
//! or [`BuyerRun::tick`] to look at its own node, and answers with the messages to send. There is
//! no relay and no clock in here: the caller delivers, sends and passes the time.
//!
//! What an instance can and cannot do to a lease run by these two:
//!
//! - It cannot move a step forward: every message is checked for its sender
//!   ([`crate::lease_wire::sender_ok`]), the seller checks the take itself, the buyer's node checks
//!   the invoice and the channel.
//! - Nor can a seller be paid for a channel it opened earlier: the buyer notes the channels its
//!   node has with the seller when it takes the order, and refuses a report that names one.
//! - It cannot end a lease in which money is locked. A `canceled` from the instance stops a lease
//!   before the buyer has paid. After that, each side asks its own node: the buyer goes on while
//!   its payment is still locked, and the seller, once it has opened the channel, keeps waiting
//!   for the preimage. Otherwise an instance could cost a seller the channel it opened, by telling
//!   it to give the payment back. The seller stops waiting only on its own node's word: once the
//!   buyer's locked HTLC is within [`super::SELLER_CANCEL_MARGIN_BLOCKS`] of its expiry, it gives
//!   the payment back itself, before the hop in front of it must go on chain for it (#67). A seller
//!   that has not opened the channel yet stops earlier, by the confirmations the buyer waits for. The
//!   buyer, in turn, ends as soon as its own node says the payment came back, whatever messages
//!   were lost. Until the seller reports a channel it pays the same invoice again first, for as
//!   long as that is good, but not in a lease with a bond.
//!
//! Both runs can be written out and read back ([`SellerRun::to_json`], [`BuyerRun::to_json`],
//! [`super::store::LeaseStore`]). The caller saves after every message and every tick, and saves
//! a buyer's run before sending its take. The seller opens the channel in two ticks for that
//! reason: the first records that the payment is locked and which channels exist, the caller
//! saves, and only the second opens. A seller that restarts in between looks for a channel it
//! already opened before opening another.
//!
//! Two steps touch the node before the run can be saved, and are safe to repeat after a restart:
//! a buyer whose payment is already locked does not pay again, a seller whose hold invoice is
//! already settled does not settle again, and a seller that already gave the payment back ends
//! on its next look. One is not: a seller that stopped after creating the
//! hold invoice and before saving cannot create it again, so that lease stalls until the
//! instance times it out. No money is at stake there, since the buyer never saw an invoice.
//!
//! An answer no relay took is not lost: each run can make the message its state implies again
//! ([`SellerRun::pending`], [`BuyerRun::pending`]), and remembers on disk that it still owes it.
//!
//! **The buyer's bond**, when the offer asks for one. The instance sends the buyer a hold
//! invoice on the instance's own node right after the take, and passes the take on to the seller
//! only once that payment is locked. The buyer pays it only if it pays the node the instance's
//! own binding names, for exactly the bond the order showed, with a bounded lock time
//! ([`crate::ring::bond`]). The instance returns it when the lease becomes active or ends before
//! the seller reported a channel. A seller told by the instance that the bond is owed to it
//! (the buyer walked away from a channel the instance's node can see) answers with an invoice
//! on its own node for the payout; once its node shows that paid, it gives the buyer's upfront
//! payment back and the lease is over: a seller is paid for one or the other, never both.
//!
//! The end of a lease is judged the same way on both sides: by how many confirmations the
//! channel has on the party's own node ([`super::watch`]). Both runs watch the channel from the
//! moment the lease is active, whatever share of the fee was upfront. Once the channel has the
//! lease's length in confirmations the seller bills the completion share, and the buyer pays it
//! if its own node saw that too, even if the channel is gone by the time the bill arrives. A
//! channel that went before that ends the lease with the completion share not owed, whoever
//! closed it. The buyer pays one completion invoice per lease: a second is taken only after the
//! first expired with no payment for it out or made. A payment that was out and that the buyer's
//! node has no record of any more may have been made: nothing more is paid then (#139).

use crate::stall::{Dial, Stall};
use std::path::Path;
use std::str::FromStr;

use bipnip_ln::{
    BackendError, ChannelView, HoldState, InvoiceStatus, LightningBackend, PaymentState, hexutil,
};
use lightning_invoice::Bolt11Invoice;
use mostro_core::bond::{BOND_CLAIM_WINDOW_SECS, payout_sat};
use mostro_core::lease::{LeaseContract, LeaseTerms, MAX_HOLD_SECS};
use mostro_core::lease_message::{LeaseInvoice, LeaseOffer};
use mostro_core::node_binding::Network;
use mostro_core::outcome::{ClosedBy as Closer, Deal, Outcome, OutcomeError, OutcomeResult, Role};
use mostro_core::prelude::{CantDoReason, Message};
use nostr_sdk::prelude::{Event, EventBuilder, Keys, PublicKey, Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::store::{Keep, StoreError};
use super::watch::{ClosedBy, Ending, Watch};
use super::{BuyerLease, LeaseStepError, SellerLease};
use crate::config::Repeats;
use crate::held::{self, HeldChannels, Opening};
use crate::lease_wire::{self, Incoming, Opened, WireError};
use crate::ring::bond::{self, BondClaim, BondPayment};

/// How long the seller's invoice for a bond it is owed stays payable.
const CLAIM_INVOICE_EXPIRY_SECS: u32 = 3_600;
/// How many looks at the node a seller waits before claiming again after a refused claim.
const CLAIM_RETRY_TICKS: u32 = 12;

/// How long a seller waits before it sends what its state owes the instance again, while the
/// lease has not moved on: the first wait, doubled after each repeat up to
/// [`SEND_AGAIN_MAX_SECS`]. A relay that took a message does not mean the instance read it: an
/// instance that was down when it came never does (#72).
const SEND_AGAIN_FIRST_SECS: u64 = 600;
/// The longest wait between repeats: a day, for a lease that stays active for weeks.
const SEND_AGAIN_MAX_SECS: u64 = 86_400;

/// How long past its expiry an offer still waits for the instance's answer, or for a take, before
/// its run ends: either can be sent in time and reach us late, after a relay outage or failed
/// fetches. Never less than the age past which a take is stale to us.
pub const OFFER_ANSWER_GRACE_SECS: u64 = 3_600;
// An open offer given up at the end of the grace loses no take: one sent before the expiry is
// stale to us by then (#98).
const _: () = assert!(OFFER_ANSWER_GRACE_SECS >= lease_wire::MAX_CONTRACT_AGE_SECS);

/// How long a seller that ended a taken lease by itself tries to tell the instance when no relay
/// takes its cancel: 48 hours, the longest an instance waits for the next step of a lease before
/// it ends the lease itself.
const CANCEL_OWED_SECS: u64 = MAX_HOLD_SECS as u64;

/// How long a seller waits before it tries again an open the buyer's node refused (one with a
/// channel already pending refuses every other, say): doubled after each refusal, up to
/// [`OPEN_RETRY_MAX_SECS`] (#73).
pub(crate) const OPEN_RETRY_FIRST_SECS: u64 = 30;
/// The longest wait between tries of a refused open.
pub(crate) const OPEN_RETRY_MAX_SECS: u64 = 600;

/// True while our node may still open the channel to `peer` that it was asked for at `asked_at`
/// without a word of what came of it: asked again, it may open two (#154). A node that cannot say
/// may. Asked before the look at the node's channels: an open that is over by now is among them.
pub(crate) async fn may_still_open(
    asked_at: Option<u64>,
    backend: &dyn LightningBackend,
    peer: &str,
    now: u64,
) -> bool {
    let Some(asked_at) = asked_at else {
        return false;
    };
    let ago = std::time::Duration::from_secs(now.saturating_sub(asked_at));
    backend.may_still_open(peer, ago).await.unwrap_or(true)
}

/// The wait before the next repeat, after `again` repeats in the same state.
fn send_again_wait(again: u32) -> u64 {
    // 600 s doubled eight times is past a day: the shift stays far inside 64 bits.
    (SEND_AGAIN_FIRST_SECS << again.min(8)).min(SEND_AGAIN_MAX_SECS)
}

/// When the message the seller's state owes the instance last went out, and how many times it
/// went out again in that state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SentAt {
    state: SellerState,
    at: u64,
    again: u32,
}

/// How long the buyer's node may take over the completion payment before the run looks again.
const COMPLETION_PAY_WAIT_SECS: u32 = 30;
/// Most completion invoices a seller sends for one lease; each stays payable a day.
const MAX_COMPLETION_INVOICES: u8 = 8;
/// How long after a lease ended its seller keeps billing the completion share.
const COMPLETION_BILLING_SECS: u64 = 7 * 24 * 3_600;
/// How long after a lease ended its buyer waits for the seller's completion invoice.
const COMPLETION_WAIT_SECS: u64 = 14 * 24 * 3_600;
/// How long after the contract's date the seller's upfront invoice can still be good: made at the
/// last moment a seller accepts the contract, for as long as we let it stay payable. The date in
/// the invoice is the seller's to write, so one dated later is not paid for longer.
const UPFRONT_GOOD_SECS: u64 =
    lease_wire::MAX_CONTRACT_AGE_SECS + mostro_core::lease::MAX_HOLD_SECS as u64;
/// What a buyer's run says when nobody can tell any more whether the last share was paid (#139).
const NO_RECORD: &str = "our node has no record any more of a completion payment that was under \
                         way: it may have been made, so nothing more is paid";

/// A message to send.
#[derive(Debug, Clone)]
pub enum Outgoing {
    /// To the instance the lease runs on.
    ToInstance(Message),
    /// To the other party's trade key, peer to peer. Only the preimage travels this way.
    ToPeer {
        /// The other party's trade key.
        to: PublicKey,
        /// The message.
        message: Message,
    },
    /// From the seller to the buyer's trade key, with proof of the seller's identity: its hold
    /// invoice, which shows the buyer that the trade key is the seller's.
    ToBuyer {
        /// The buyer's trade key.
        to: PublicKey,
        /// The message.
        message: Message,
    },
}

impl Outgoing {
    /// Wraps the message for its receiver: for the instance with proof of `identity` and `pow`
    /// bits of work, for the buyer with proof of `identity`, for the peer from the trade key alone.
    pub fn seal(
        &self,
        identity: &Keys,
        trade: &Keys,
        instance: PublicKey,
        pow: u8,
    ) -> Result<Event, WireError> {
        match self {
            Outgoing::ToInstance(message) => {
                lease_wire::seal_for_instance(message, identity, trade, instance, pow)
            }
            Outgoing::ToPeer { to, message } => lease_wire::seal_for_peer(message, trade, *to),
            Outgoing::ToBuyer { to, message } => {
                lease_wire::seal_for_buyer(message, identity, trade, *to)
            }
        }
    }
}

/// Why a message or a tick did nothing.
#[derive(Debug)]
pub enum RunError {
    /// The key that sent the message may not send it.
    Sender,
    /// The message is about another order or another lease.
    OtherOrder,
    /// The message does not fit where the lease stands.
    OutOfOrder(&'static str),
    /// The message failed its checks.
    Wire(WireError),
    /// The lease step was refused, by our own checks or by our node.
    Step(LeaseStepError),
    /// The run could not be put on disk before what the step was to do next, so it was not done.
    Store(StoreError),
    /// The instance refused what we sent.
    Refused(Option<CantDoReason>),
    /// Our node could not pay the upfront invoice, or did not say whether it did; the reason is
    /// the node's.
    PaymentFailed(String),
    /// A preimage that came after the instance gave us the buyer's bond: the bond is the lease's
    /// outcome, so the upfront payment is not settled as well.
    BondTaken,
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunError::Sender => write!(f, "the sender may not send this message"),
            RunError::OtherOrder => write!(f, "the message is about another order"),
            RunError::OutOfOrder(what) => write!(f, "out of order: {what}"),
            RunError::Wire(e) => write!(f, "{e}"),
            RunError::Step(e) => write!(f, "{e}"),
            RunError::Store(e) => write!(f, "the run could not be saved: {e}"),
            RunError::Refused(Some(reason)) => write!(f, "the instance refused: {reason:?}"),
            RunError::Refused(None) => write!(f, "the instance refused"),
            RunError::PaymentFailed(reason) => write!(f, "the upfront payment failed: {reason}"),
            RunError::BondTaken => write!(
                f,
                "the instance gave us the buyer's bond: the lease ends with the bond, not the fee"
            ),
        }
    }
}

impl std::error::Error for RunError {}

fn bond_error(why: String) -> RunError {
    RunError::Step(LeaseStepError::Invoice(why))
}

impl From<WireError> for RunError {
    fn from(e: WireError) -> Self {
        RunError::Wire(e)
    }
}

impl From<LeaseStepError> for RunError {
    fn from(e: LeaseStepError) -> Self {
        RunError::Step(e)
    }
}

/// A lease's outcome as the party in `us` states it: the two nodes, the closer as our node saw it
/// (for a lease closed early), the heights our node saw, the outpoint for an announced channel.
fn lease_outcome(
    contract: &LeaseContract,
    watch: &Watch,
    result: OutcomeResult,
    us: Role,
    outpoint: Option<&str>,
    instance: &PublicKey,
) -> Outcome {
    let them = if us == Role::Seller {
        Role::Buyer
    } else {
        Role::Seller
    };
    let closer = (result == OutcomeResult::ClosedEarly).then(|| {
        match watch.gone.map(|gone| gone.closed_by) {
            Some(ClosedBy::Us) => Closer::Party(us),
            Some(ClosedBy::Peer) => Closer::Party(them),
            _ => Closer::Unknown,
        }
    });
    Outcome {
        deal: Deal::Lease,
        subject: contract.id(),
        network: contract.network,
        nodes: [contract.seller_node, contract.buyer_node],
        result,
        closer,
        funding_height: watch.funding_height,
        close_height: watch
            .funding_height
            .and(watch.gone.and_then(|gone| gone.close_height)),
        outpoint: contract
            .terms
            .announce
            .then(|| outpoint.map(str::to_string))
            .flatten(),
        instance: Some(instance.to_hex()),
    }
}

/// The unsigned outcome event: `binding` as content, dated `ended_at`.
fn outcome_builder(
    outcome: &Outcome,
    binding: &str,
    ended_at: Option<u64>,
) -> Result<EventBuilder, OutcomeError> {
    Ok(outcome
        .to_event_builder(binding)?
        .custom_created_at(Timestamp::from(ended_at.unwrap_or_default())))
}

/// Settles the buyer's locked payment with its preimage. A run that stopped after settling and
/// before it was saved has nothing left to settle.
async fn settle(
    lease: &SellerLease,
    backend: &dyn LightningBackend,
    secret: &str,
) -> Result<(), LeaseStepError> {
    let hash = &lease.contract().payment_hash;
    if backend.hold_invoice_state(hash).await? == HoldState::Settled {
        return Ok(());
    }
    lease.settle(backend, secret).await
}

/// Stores the other party's trade key, or checks it has not changed.
fn learn_peer(known: &mut Option<PublicKey>, trade_key: PublicKey) -> Result<(), RunError> {
    match known {
        None => {
            *known = Some(trade_key);
            Ok(())
        }
        Some(key) if *key == trade_key => Ok(()),
        Some(_) => Err(RunError::OutOfOrder("the peer's trade key changed")),
    }
}

/// Where the seller's side stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SellerState {
    /// The offer is sent; the instance has not answered. It is sent again while it can be taken
    /// ([`SellerRun::send_again_due`]). From an hour past the offer's expiry the run may end
    /// `Canceled`, on the first step whose relay fetch works ([`SellerRun::expire_unanswered`]).
    Offering,
    /// The offer is open: the instance listed it, and no buyer took it yet. From an hour past
    /// the offer's expiry the run ends `Canceled`, as in `Offering` (#98).
    Open,
    /// A buyer took it and has our hold invoice.
    Invoiced,
    /// The buyer's payment is locked; the channel is about to be opened, or was opened and the
    /// run stopped before recording it.
    Opening,
    /// The buyer's payment is locked and the channel is opening; waiting for the preimage.
    Opened,
    /// The hold invoice is settled; the leased channel is watched until the lease has run its
    /// length.
    Active,
    /// The lease has run its length and the completion invoice is out.
    Completing,
    /// The lease ran its length, and the completion share, if any, is paid.
    Complete,
    /// The channel was gone before the lease had run its length (or our node cannot tell when it
    /// closed, or whether the completion share was paid): nothing more is billed.
    Closed,
    /// The lease ran its length and the completion share was never paid, though billed.
    Unpaid,
    /// Over before it was active.
    Canceled,
}

/// The seller's choices for a lease.
#[derive(Debug, Clone, Copy)]
pub struct SellerConfig {
    /// `min_final_cltv_expiry_delta` of the hold invoice.
    pub cltv_delta: u32,
    /// Fee rate of the funding transaction, in sat/vB.
    pub feerate_sat_vb: u64,
}

/// The seller's side of one offer and the lease taken from it.
#[derive(Debug)]
pub struct SellerRun {
    instance: PublicKey,
    offer: LeaseOffer,
    request_id: u64,
    trade_index: u32,
    config: SellerConfig,
    state: SellerState,
    order_id: Option<Uuid>,
    buyer_trade: Option<PublicKey>,
    buyer_addr: Option<String>,
    /// When we last dialed the buyer's node over a channel not active (#92). Not stored.
    dial: Dial,
    lease: Option<SellerLease>,
    /// Funding outpoints of the channels our node had with the buyer before we opened one.
    channels_before: Vec<String>,
    outpoint: Option<String>,
    canceled_by_instance: bool,
    /// The upfront hold invoice, kept so it can be sent again.
    invoice: Option<String>,
    /// The completion invoice, once the lease has run its length.
    completion_invoice: Option<String>,
    /// True once the instance said the buyer's bond was taken and is owed to us.
    bond_owed: bool,
    /// When we first looked at our node knowing that, unix seconds: we claim for
    /// [`BOND_CLAIM_WINDOW_SECS`] from then.
    bond_owed_at: Option<u64>,
    /// Our invoice for that bond.
    bond_claim: Option<BondClaim>,
    /// Earlier claims set aside on a refusal, still payable until they expire: the instance may
    /// refuse a claim and pay it all the same, or a refusal may cross the payment (#75).
    set_aside_claims: Vec<BondClaim>,
    /// Looks at the node still to wait before claiming again.
    claim_wait_ticks: u32,
    /// What our node has shown of the leased channel since the lease went active.
    watch: Watch,
    /// When the lease ended (ran its length, or the channel went), unix seconds.
    ended_at: Option<u64>,
    /// Completion invoices sent so far.
    completion_issued: u8,
    /// True once this lease's outcome was published, or found not to be published.
    outcome_sent: bool,
    /// True when the answer the current state implies has not reached a relay.
    unsent: bool,
    /// When the run ended by itself over a take, unix seconds, for as long as no relay took the
    /// cancel that says so: the buyer's bond is locked until the instance reads it. Its request
    /// id too.
    cancel_owed: Option<u64>,
    /// When what the current state owes the instance last reached a relay.
    sent_at: Option<SentAt>,
    /// After a refused open: when to try again, unix seconds, and how many were refused. Not
    /// stored: a run taken up again tries at once.
    open_wait: Option<(u64, u32)>,
    /// When our node was asked for the channel, unix seconds, for as long as it is not known what
    /// came of that. On disk before the node is asked, so that a run taken up again after a stop
    /// does not ask for a second one either (#154).
    open_asked_at: Option<u64>,
    /// The channels the runs stepped beside this one hold (#124). Not stored: the store fills
    /// it as it loads its runs.
    held: HeldChannels,
    /// This run's open to the buyer whose channel it has not looked for since (#124): one under
    /// way, one that came back as an error (it may have funded the channel all the same), or,
    /// in a run taken up again in `Opening`, one it may have made before it stopped. Until then
    /// no other run takes a channel to the buyer or opens one beside it. Not stored.
    open_under_way: Option<Opening>,
    /// Why the run ended by itself, until its operator was told. Not stored.
    note: Option<String>,
}

/// A seller's run as stored. Nothing in it is secret.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SellerRecord {
    version: u8,
    instance: String,
    offer: LeaseOffer,
    request_id: u64,
    trade_index: u32,
    cltv_delta: u32,
    feerate_sat_vb: u64,
    state: SellerState,
    order_id: Option<String>,
    buyer_trade: Option<String>,
    buyer_addr: Option<String>,
    contract: Option<String>,
    channels_before: Vec<String>,
    outpoint: Option<String>,
    canceled_by_instance: bool,
    invoice: Option<String>,
    completion_invoice: Option<String>,
    #[serde(default)]
    bond_owed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bond_owed_at: Option<u64>,
    #[serde(default)]
    bond_claim: Option<BondClaim>,
    #[serde(default)]
    set_aside_claims: Vec<BondClaim>,
    #[serde(default)]
    claim_wait_ticks: u32,
    #[serde(default)]
    watch: Watch,
    #[serde(default)]
    ended_at: Option<u64>,
    #[serde(default)]
    completion_issued: u8,
    #[serde(default)]
    outcome_sent: bool,
    unsent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cancel_owed: Option<u64>,
    #[serde(default)]
    sent_at: Option<SentAt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open_asked_at: Option<u64>,
}

/// The version of the stored records.
const RECORD_VERSION: u8 = 1;

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(what.to_string())
}

fn stored_key(hex: &str) -> Result<PublicKey, StoreError> {
    PublicKey::parse(hex).map_err(|_| corrupt("a public key"))
}

fn stored_json<T: Serialize>(record: &T) -> Result<String, StoreError> {
    serde_json::to_string(record).map_err(|e| StoreError::Corrupt(e.to_string()))
}

fn parsed_json<'a, T: Deserialize<'a>>(json: &'a str) -> Result<T, StoreError> {
    serde_json::from_str(json).map_err(|e| StoreError::Corrupt(e.to_string()))
}

/// What a seller's run finds of the channel it opened ([`SellerRun::already_opened`]).
enum OwnChannel {
    /// This channel.
    Found(ChannelView),
    /// No such channel.
    Nothing,
    /// It cannot tell: another run's open to the same node is under way.
    Unknown,
}

impl SellerRun {
    /// Starts by offering `offer` on `instance`. Returns the run and the offer message to send.
    /// `trade_index` says which of the wallet's lease trade keys this run talks under; it is
    /// stored with the run so a restart finds the key again.
    pub fn offer(
        instance: PublicKey,
        offer: LeaseOffer,
        request_id: u64,
        trade_index: u32,
        config: SellerConfig,
    ) -> (Self, Outgoing) {
        let message = lease_wire::offer(request_id, offer.clone());
        let run = SellerRun {
            instance,
            offer,
            request_id,
            trade_index,
            config,
            state: SellerState::Offering,
            order_id: None,
            buyer_trade: None,
            buyer_addr: None,
            dial: Dial::default(),
            lease: None,
            channels_before: Vec::new(),
            outpoint: None,
            canceled_by_instance: false,
            invoice: None,
            completion_invoice: None,
            bond_owed: false,
            bond_owed_at: None,
            bond_claim: None,
            set_aside_claims: Vec::new(),
            claim_wait_ticks: 0,
            watch: Watch::default(),
            ended_at: None,
            completion_issued: 0,
            outcome_sent: false,
            unsent: false,
            cancel_owed: None,
            sent_at: None,
            open_wait: None,
            open_asked_at: None,
            held: HeldChannels::default(),
            open_under_way: None,
            note: None,
        };
        (run, Outgoing::ToInstance(message))
    }

    /// A stable name for this run's stored state: the same offer, sent to the same instance
    /// under the same request id, has the same key (32 hex).
    pub fn store_key(&self) -> String {
        let offer = serde_json::to_string(&self.offer).unwrap_or_default();
        let text = format!("{}:{}:{offer}", self.instance.to_hex(), self.request_id);
        let mut key = hexutil::encode(&Sha256::digest(text.as_bytes()));
        key.truncate(32);
        key
    }

    /// The run as text, to store. Nothing in it is secret.
    pub fn to_json(&self) -> Result<String, StoreError> {
        stored_json(&SellerRecord {
            version: RECORD_VERSION,
            instance: self.instance.to_hex(),
            offer: self.offer.clone(),
            request_id: self.request_id,
            trade_index: self.trade_index,
            cltv_delta: self.config.cltv_delta,
            feerate_sat_vb: self.config.feerate_sat_vb,
            state: self.state,
            order_id: self.order_id.map(|id| id.to_string()),
            buyer_trade: self.buyer_trade.map(|key| key.to_hex()),
            buyer_addr: self.buyer_addr.clone(),
            contract: self.contract().map(LeaseContract::text),
            channels_before: self.channels_before.clone(),
            outpoint: self.outpoint.clone(),
            canceled_by_instance: self.canceled_by_instance,
            invoice: self.invoice.clone(),
            completion_invoice: self.completion_invoice.clone(),
            bond_owed: self.bond_owed,
            // A run that is over does not need it, and an older agent does not know it.
            bond_owed_at: self.bond_owed_at.filter(|_| !self.ended()),
            bond_claim: self.bond_claim.clone(),
            set_aside_claims: self.set_aside_claims.clone(),
            claim_wait_ticks: self.claim_wait_ticks,
            watch: self.watch.clone(),
            ended_at: self.ended_at,
            completion_issued: self.completion_issued,
            outcome_sent: self.outcome_sent,
            unsent: self.unsent,
            cancel_owed: self.cancel_owed,
            sent_at: self.sent_at,
            // Only a run in `Opening` asks again: once it is over, an older agent may have the file.
            open_asked_at: self
                .open_asked_at
                .filter(|_| self.state == SellerState::Opening),
        })
    }

    /// Reads a stored run, refusing one whose parts do not fit together: a state that needs an
    /// order id, a contract or an outpoint it does not have, or a contract that is not the
    /// offer's.
    pub fn from_json(json: &str) -> Result<Self, StoreError> {
        let record: SellerRecord = parsed_json(json)?;
        if record.version != RECORD_VERSION {
            return Err(corrupt("an unknown record version"));
        }
        record.offer.validate().map_err(|_| corrupt("the offer"))?;
        let order_id = record
            .order_id
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| corrupt("the order id"))?;
        let lease = record
            .contract
            .as_deref()
            .map(SellerLease::restore)
            .transpose()
            .map_err(|_| corrupt("the contract"))?;
        if let Some(lease) = &lease {
            record
                .offer
                .check_contract(lease.contract())
                .map_err(|_| corrupt("the contract is not the offer's"))?;
        }
        let state = record.state;
        let needs_order = state != SellerState::Offering && state != SellerState::Canceled;
        let after_opening = matches!(
            state,
            SellerState::Opened
                | SellerState::Active
                | SellerState::Completing
                | SellerState::Complete
                | SellerState::Closed
                | SellerState::Unpaid
        );
        let needs_lease =
            after_opening || matches!(state, SellerState::Invoiced | SellerState::Opening);
        let needs_outpoint = after_opening;
        if (needs_order && order_id.is_none())
            || (needs_lease && lease.is_none())
            || (needs_outpoint && record.outpoint.is_none())
            || (state == SellerState::Invoiced && record.invoice.is_none())
            || (state == SellerState::Completing && record.completion_invoice.is_none())
            || (record.cancel_owed.is_some()
                && (state != SellerState::Canceled || order_id.is_none()))
        {
            return Err(corrupt("the state does not fit the rest of the record"));
        }
        // A run stored before the count was kept had sent one invoice if it has one.
        let completion_issued = record
            .completion_issued
            .max(u8::from(record.completion_invoice.is_some()));
        Ok(SellerRun {
            instance: stored_key(&record.instance)?,
            offer: record.offer,
            request_id: record.request_id,
            trade_index: record.trade_index,
            config: SellerConfig {
                cltv_delta: record.cltv_delta,
                feerate_sat_vb: record.feerate_sat_vb,
            },
            state,
            order_id,
            buyer_trade: record.buyer_trade.as_deref().map(stored_key).transpose()?,
            buyer_addr: record.buyer_addr,
            dial: Dial::default(),
            lease,
            channels_before: record.channels_before,
            outpoint: record.outpoint,
            canceled_by_instance: record.canceled_by_instance,
            invoice: record.invoice,
            completion_invoice: record.completion_invoice,
            bond_owed: record.bond_owed,
            bond_owed_at: record.bond_owed_at,
            bond_claim: record.bond_claim,
            set_aside_claims: record.set_aside_claims,
            claim_wait_ticks: record.claim_wait_ticks,
            watch: record.watch,
            ended_at: record.ended_at,
            completion_issued,
            outcome_sent: record.outcome_sent,
            unsent: record.unsent,
            cancel_owed: record.cancel_owed,
            sent_at: record.sent_at,
            open_wait: None,
            open_asked_at: record.open_asked_at,
            held: HeldChannels::default(),
            open_under_way: None,
            note: None,
        })
    }

    /// The channel this lease already opened, if our node has one: to the buyer, funded by us,
    /// of the contract's capacity, not among the channels noted before opening, and held by no
    /// other run (#124). While another run's open to the buyer is under way, a channel no run
    /// holds yet may be that open's: the answer is then [`OwnChannel::Unknown`]. Any other answer
    /// settles this run's own open: the channel found is held, and the open no longer counts as
    /// under way.
    async fn already_opened(
        &mut self,
        lease: &SellerLease,
        backend: &dyn LightningBackend,
    ) -> Result<OwnChannel, RunError> {
        let contract = lease.contract();
        let buyer = contract.buyer_node.to_string();
        let channels = backend
            .channels_with(&buyer)
            .await
            .map_err(LeaseStepError::from)?;
        // Read once the node has answered: an open that ended meanwhile holds its channel.
        if self
            .held
            .opening_before(&buyer, self.open_under_way.as_ref())
        {
            return Ok(OwnChannel::Unknown);
        }
        let found = channels.into_iter().find(|channel| {
            channel.local_initiator
                && channel.capacity_sat == contract.terms.capacity_sat
                && !held::is_among(&self.channels_before, channel)
                && !channel.names().any(|name| self.held.opened_held(name))
        });
        // Held before our open stops counting as under way, with nothing between.
        if let Some(channel) = &found {
            channel.names().for_each(|name| self.held.hold_opened(name));
        }
        self.open_under_way = None;
        Ok(found.map_or(OwnChannel::Nothing, OwnChannel::Found))
    }

    /// Where this run's channel is: at the outpoint our node opened it with, or where a splice has
    /// moved it since.
    fn outpoint_now(&self) -> Option<&str> {
        let spliced_to = self.watch.spliced_to.as_deref();
        spliced_to.or(self.outpoint.as_deref())
    }

    /// True when our node knows this run's channel as closing or closed (#85). A node that cannot
    /// say counts as not knowing: the look at the payment's lock before it must never be held up
    /// by this one.
    async fn channel_closed(&self, lease: &SellerLease, backend: &dyn LightningBackend) -> bool {
        let Some(outpoint) = self.outpoint_now() else {
            return false;
        };
        matches!(
            backend
                .closed_channel(&lease.contract().buyer_node.to_string(), outpoint)
                .await,
            Ok(Some(_))
        )
    }

    /// Where the run stands.
    pub fn state(&self) -> SellerState {
        self.state
    }

    /// Which of the wallet's lease trade keys this run talks under.
    pub fn trade_index(&self) -> u32 {
        self.trade_index
    }

    /// The instance the run is on.
    pub fn instance(&self) -> PublicKey {
        self.instance
    }

    /// The trade key whose message this run now waits for beside its instance's: the buyer's,
    /// while the channel is out and the preimage is not in. Only the preimage travels peer to
    /// peer, and it can come at no other time.
    pub fn awaited_peer(&self) -> Option<PublicKey> {
        self.buyer_trade
            .filter(|_| self.state == SellerState::Opened)
    }

    /// What this run offers.
    pub fn offered(&self) -> &LeaseOffer {
        &self.offer
    }

    /// The fee rate its funding transaction will pay, in sat/vB.
    pub fn feerate_sat_vb(&self) -> u64 {
        self.config.feerate_sat_vb
    }

    /// The order id, once the instance has given one.
    pub fn order_id(&self) -> Option<Uuid> {
        self.order_id
    }

    /// The contract, once a buyer's take was accepted.
    pub fn contract(&self) -> Option<&LeaseContract> {
        self.lease.as_ref().map(SellerLease::contract)
    }

    /// The funding outpoint, once the channel is opening.
    pub fn funding_outpoint(&self) -> Option<&str> {
        self.outpoint.as_deref()
    }

    /// Shares what the runs stepped beside this one hold (#124).
    pub fn set_held(&mut self, held: HeldChannels) {
        self.held = held;
    }

    /// Holds the channel this run has, in `held` (#124).
    pub fn hold_in(&self, held: &HeldChannels) {
        let names = [&self.outpoint, &self.watch.channel_id];
        names
            .into_iter()
            .flatten()
            .for_each(|name| held.hold_opened(name));
    }

    /// Shares what the runs stepped beside this one hold, as a run taken up again: holds its
    /// channel, and counts an open it may have made before it stopped as under way (#124). Not one
    /// the instance canceled: it opens nothing more, and leaves a channel to one that is paid for
    /// it (#154).
    pub fn take_up_held(&mut self, held: HeldChannels) {
        self.hold_in(&held);
        if self.state == SellerState::Opening
            && !self.canceled_by_instance
            && self.open_under_way.is_none()
            && let Some(lease) = &self.lease
        {
            self.open_under_way = Some(held.opening(&lease.contract().buyer_node.to_string()));
        }
        self.held = held;
    }

    /// For a run the engine halted (it could not be saved): settles an open of its own not
    /// settled yet by a look at our node alone, recording, sending and opening nothing (#124).
    /// Such an open may have funded the channel: the look holds it as this run's, so no other
    /// run takes it, and the open stops keeping other runs off the buyer's node. A look that
    /// cannot tell yet is tried again at the next call.
    pub async fn settle_open(&mut self, backend: &dyn LightningBackend) {
        if self.open_under_way.is_none() {
            return;
        }
        match self.lease.clone() {
            Some(lease) if self.state == SellerState::Opening => {
                // What it found is held; nothing else of it matters to a halted run.
                let _ = self.already_opened(&lease, backend).await;
            }
            _ => self.open_under_way = None,
        }
    }

    /// True when the instance said `canceled` once the buyer's payment was locked. With the channel
    /// open, the run keeps waiting for the preimage regardless.
    pub fn canceled_by_instance(&self) -> bool {
        self.canceled_by_instance
    }

    /// The buyer's bond, as far as it concerns us, in a word: `-` (nothing owed), `owed` (the
    /// instance said so), `claimed` (our invoice is sent) or `paid`.
    pub fn bond_status(&self) -> &'static str {
        match &self.bond_claim {
            Some(claim) if claim.paid => "paid",
            Some(_) => "claimed",
            None if self.bond_owed => "owed",
            None => "-",
        }
    }

    /// True when the answer the current state implies has not reached a relay yet.
    pub fn unsent(&self) -> bool {
        self.unsent
    }

    /// Records whether the current state's answer still has to be sent. Stored with the run.
    pub fn set_unsent(&mut self, unsent: bool) {
        self.unsent = unsent;
    }

    /// Why the run ended by itself, once, for its operator.
    pub fn take_note(&mut self) -> Option<String> {
        self.note.take()
    }

    /// Records that what the current state owes the instance reached a relay at `now` (unix
    /// seconds): for the first time in this state, or again. Stored with the run.
    pub fn note_sent(&mut self, now: u64) {
        self.cancel_owed = None;
        let again = match self.sent_at {
            Some(sent) if sent.state == self.state => sent.again.saturating_add(1),
            _ => 0,
        };
        self.sent_at = Some(SentAt {
            state: self.state,
            at: now,
            again,
        });
    }

    /// True when what the current state owes the instance should go out again at `now` (unix
    /// seconds). That is the offer, the upfront invoice, the channel report, the active notice or
    /// the completion invoice: the instance must act on each before the lease can go on, and one
    /// that reached a relay while the instance was down is never read (#72, #83). The wait since
    /// it last went out grows with each repeat ([`SEND_AGAIN_FIRST_SECS`], doubling up to a day).
    /// The instance refuses a message it already acted on, and a refusal leaves these states as
    /// they are. The offer goes out again only while it can be taken: the instance answers a
    /// repeat with the order its first copy made, and refuses it once that order ended, which
    /// rightly ends the run. The offer only to an instance that says it answers a repeat that
    /// way (`repeats`, #115): to any other it goes once, since a second copy could make a second
    /// order. That holds for a run that stopped while its offer was going out, too: it cannot
    /// tell whether a relay took the offer, and a lost one only ends the run unanswered
    /// ([`OFFER_ANSWER_GRACE_SECS`]). Never while the buyer's bond is owed or claimed (a refusal
    /// drops an unpaid claim), or once the instance canceled the lease. A cancel of ours goes out
    /// at every step until a relay took it, and then no more.
    pub fn send_again_due(&self, now: u64, repeats: Repeats) -> bool {
        if self.cancel_owed.is_some() {
            return true;
        }
        let waits_on_instance = match self.state {
            SellerState::Offering => repeats == Repeats::Answered && now < self.offer.expires_at,
            SellerState::Invoiced
            | SellerState::Opened
            | SellerState::Active
            | SellerState::Completing => true,
            _ => false,
        };
        if !waits_on_instance
            || self.bond_owed
            || self.bond_claim.is_some()
            || self.canceled_by_instance
        {
            return false;
        }
        match self.sent_at {
            Some(sent) if sent.state == self.state => {
                now >= sent.at.saturating_add(send_again_wait(sent.again))
            }
            // Nothing on record for this state: a run stored before this was kept. Once now,
            // and on the record from then on.
            _ => true,
        }
    }

    /// True when nothing more will happen in this run: it was canceled (and the instance was told,
    /// if the run ended by itself over a take), the lease ran its length (and the completion share
    /// is paid or was never paid), or the channel went first.
    pub fn finished(&self) -> bool {
        self.ended() && !self.outcome_owed() && self.cancel_owed.is_none()
    }

    /// Ends the run when its offer expired at least [`OFFER_ANSWER_GRACE_SECS`] ago and the
    /// instance never answered it (#83), or listed it and nobody took it (#98). An offer that
    /// reached a relay while the instance was down is never read; one nobody took is marked
    /// expired by the instance, which tells the seller nothing and takes no take after the
    /// expiry. No invoice exists before a take, so nothing is locked and nothing is lost. The
    /// caller asks only in a round whose relay fetch succeeded, after that round's messages: an
    /// answer or a take sent in time is applied first, and a take is stale to us
    /// ([`crate::lease_wire::MAX_CONTRACT_AGE_SECS`]) by the time the grace is over. True when it
    /// ended the run.
    pub fn expire_unanswered(&mut self, now: u64) -> bool {
        let given_up_at = self
            .offer
            .expires_at
            .saturating_add(OFFER_ANSWER_GRACE_SECS);
        let untaken = matches!(self.state, SellerState::Offering | SellerState::Open);
        if !untaken || now < given_up_at {
            return false;
        }
        self.state = SellerState::Canceled;
        true
    }

    /// Gives up a cancel of ours that no relay took for [`CANCEL_OWED_SECS`]. It waits for no
    /// answer, so its time runs out on a round that could not read the relays, too: an offer's
    /// ([`SellerRun::expire_unanswered`]) does not. True when that ended the run.
    pub fn give_up_cancel(&mut self, now: u64) -> bool {
        self.cancel_owed
            .take_if(|since| now >= since.saturating_add(CANCEL_OWED_SECS))
            .is_some()
    }

    /// True once the run is over, whether or not its outcome is published yet.
    pub fn ended(&self) -> bool {
        matches!(
            self.state,
            SellerState::Canceled
                | SellerState::Complete
                | SellerState::Closed
                | SellerState::Unpaid
        )
    }

    /// How this lease ended, as a signed outcome states it, once it has: kept (it ran its
    /// length), closed early, or unpaid. `None` while it runs, and for a lease that ended any
    /// other way (canceled, or closed with our node unable to tell how).
    pub fn outcome(&self) -> Option<Outcome> {
        let contract = self.contract()?;
        let result = match self.state {
            SellerState::Complete => OutcomeResult::Kept,
            SellerState::Unpaid => OutcomeResult::Unpaid,
            SellerState::Closed
                if self
                    .watch
                    .gone
                    .is_some_and(|gone| gone.ending == Ending::Early) =>
            {
                OutcomeResult::ClosedEarly
            }
            _ => return None,
        };
        Some(lease_outcome(
            contract,
            &self.watch,
            result,
            Role::Seller,
            self.outpoint.as_deref(),
            &self.instance,
        ))
    }

    /// True when this lease has an outcome that was not published yet.
    pub fn outcome_owed(&self) -> bool {
        !self.outcome_sent && self.outcome().is_some()
    }

    /// The outcome, ready to sign with our liquidity identity: our binding as content, dated
    /// when the lease ended, so the same outcome made twice is the same event.
    pub fn outcome_event(&self) -> Option<Result<EventBuilder, OutcomeError>> {
        let outcome = self.outcome()?;
        Some(outcome_builder(
            &outcome,
            &self.offer.binding,
            self.ended_at,
        ))
    }

    /// True when the leased channel is announced.
    pub fn announced(&self) -> bool {
        self.offer.announce
    }

    /// Records that the outcome was published, or is not to be.
    pub fn set_outcome_sent(&mut self) {
        self.outcome_sent = true;
    }

    /// True while the lease is active and only being watched: its channel is looked at until
    /// the lease has run its length, and its completion share, if any, is billed. No money of
    /// ours moves any more.
    pub fn watching(&self) -> bool {
        matches!(self.state, SellerState::Active | SellerState::Completing)
            || (self.ended() && self.outcome_owed())
    }

    /// True when a command driving the run may stop: the run is finished, or the lease is
    /// active with all of its fee paid upfront, so nothing is left but watching it.
    pub fn at_rest(&self) -> bool {
        self.finished()
            || (self.state == SellerState::Active
                && self
                    .contract()
                    .is_some_and(|contract| contract.terms.completion_sat() == Ok(0)))
    }

    /// What our node has shown of the leased channel since the lease went active.
    pub fn watch(&self) -> &Watch {
        &self.watch
    }

    /// What the current state implies, made again: the offer while it is unanswered, the hold
    /// invoice once a take was accepted (to the buyer as well), the channel report once the
    /// channel is opening, the active notice once settled, the completion invoice once the lease
    /// has run, and the cancel of a run that ended by itself over a take. Empty for states that
    /// say nothing. The instance refuses a message it already acted on, so sending one twice
    /// changes nothing: it is sent again when no relay took it, and while
    /// [`Self::send_again_due`].
    pub fn pending(&self) -> Result<Vec<Outgoing>, RunError> {
        let message = match (self.state, self.order_id, self.contract()) {
            (SellerState::Offering, _, _) => {
                Some(lease_wire::offer(self.request_id, self.offer.clone()))
            }
            (SellerState::Invoiced, Some(order_id), Some(contract)) => self
                .invoice
                .clone()
                .map(|bolt11| lease_wire::upfront_invoice(order_id, contract, bolt11)),
            (SellerState::Opened, Some(order_id), Some(contract)) => match &self.outpoint {
                Some(outpoint) => Some(lease_wire::channel_opened(order_id, contract, outpoint)?),
                None => None,
            },
            (SellerState::Active, Some(order_id), _) => Some(lease_wire::active(order_id)),
            (SellerState::Completing, Some(order_id), Some(contract)) => self
                .completion_invoice
                .clone()
                .map(|bolt11| lease_wire::completion_invoice(order_id, contract, bolt11)),
            (SellerState::Canceled, Some(order_id), _) => self
                .cancel_owed
                .map(|request_id| lease_wire::cancel(order_id, request_id)),
            _ => None,
        };
        let to_instance = message.into_iter().map(Outgoing::ToInstance);
        Ok(to_instance.chain(self.invoice_to_buyer()).collect())
    }

    /// Our hold invoice straight to the buyer, with proof of our identity, while we wait for its
    /// payment and know its trade key. The buyer pays only once it has this: it has our trade key
    /// from the instance alone, and will send the preimage there.
    fn invoice_to_buyer(&self) -> Option<Outgoing> {
        if self.state != SellerState::Invoiced {
            return None;
        }
        let (to, order_id, contract) = (self.buyer_trade?, self.order_id?, self.contract()?);
        Some(Outgoing::ToBuyer {
            to,
            message: lease_wire::upfront_invoice(order_id, contract, self.invoice.clone()?),
        })
    }

    /// Handles one message that `sender` authored, at `now` (unix seconds).
    pub async fn on_message(
        &mut self,
        incoming: Incoming,
        sender: &PublicKey,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        if !lease_wire::sender_ok(&incoming, sender, &self.instance, self.buyer_trade.as_ref()) {
            return Err(RunError::Sender);
        }
        match &incoming {
            Incoming::Offered {
                order_id,
                request_id,
                offer,
            } => {
                if *request_id != Some(self.request_id) || *offer != self.offer {
                    return Err(RunError::OtherOrder);
                }
                if self.state != SellerState::Offering {
                    // The answer to an offer sent again, or the first answer read after it: the
                    // order we hold is no news. Another order for the same offer would come from
                    // an instance that does not match repeats; it is not this run's to follow.
                    return match self.order_id {
                        Some(ours) if ours == *order_id => Ok(Vec::new()),
                        _ => Err(RunError::OtherOrder),
                    };
                }
                self.order_id = Some(*order_id);
                self.state = SellerState::Open;
                return Ok(Vec::new());
            }
            Incoming::Refused {
                order_id,
                request_id,
                reason,
            } => {
                let ours = match (order_id, self.order_id) {
                    (Some(theirs), Some(ours)) => *theirs == ours,
                    _ => *request_id == Some(self.request_id),
                };
                if !ours {
                    return Err(RunError::OtherOrder);
                }
                if self.state == SellerState::Offering {
                    self.state = SellerState::Canceled;
                }
                // A bond claim the instance refused (it may not have settled the bond yet) is set
                // aside, and a new one goes out after a while. Only a refusal that names the
                // claim's request id: a refusal of anything else (a step sent again, or one read
                // again once its event left the done set) leaves the claim alone. A claim stored
                // before claims had a request id is set aside on any refusal, as before. A claim
                // set aside may still be paid: its invoice stays watched until it is paid or
                // expires (#75).
                let refused = |claim: &BondClaim| {
                    !claim.paid && (claim.request_id.is_none() || claim.request_id == *request_id)
                };
                if let Some(claim) = self.bond_claim.take_if(|claim| refused(claim)) {
                    self.set_aside_claims.push(claim);
                    self.claim_wait_ticks = CLAIM_RETRY_TICKS;
                }
                return Err(RunError::Refused(reason.clone()));
            }
            _ => {}
        }
        let order_id = self
            .order_id
            .ok_or(RunError::OutOfOrder("the offer has no order id yet"))?;
        if incoming.order_id() != Some(order_id) {
            return Err(RunError::OtherOrder);
        }

        match (incoming, self.state) {
            (Incoming::Take { take, .. }, SellerState::Open) => {
                let (contract, _vouched_for) = lease_wire::check_take(&self.offer, &take, now)?;
                // Asked before the invoice: once the buyer has paid, a channel we may not open
                // costs it the wait for its money. The instance takes no second take for an
                // offer, so the lease ends here, and the buyer has its bond back.
                if let Some(why) = backend.refuses_peer(&contract.buyer_node.to_string()) {
                    self.state = SellerState::Canceled;
                    self.cancel_owed = Some(now);
                    self.note = Some(format!(
                        "the buyer gets no lease, and the offer ends: {why}"
                    ));
                    return self.pending();
                }
                // The offer's rules, on our own node's graph: the instance checked them on its
                // graph, which we do not take on its word. A miss may be gossip that has not
                // reached our node yet; the take is looked at again until its contract is stale.
                if !self.offer.rules.is_none() {
                    let graph = backend
                        .graph_node(&contract.buyer_node.to_string())
                        .await
                        .map_err(LeaseStepError::from)?;
                    if !self.offer.rules.met_by(graph) {
                        return Err(RunError::OutOfOrder(
                            "the buyer's node does not meet the offer's rules in our graph yet",
                        ));
                    }
                }
                let lease = SellerLease::accept(backend, &take.contract).await?;
                let bolt11 = lease
                    .upfront_invoice(backend, self.config.cltv_delta)
                    .await?;
                self.buyer_addr = take.node_address;
                self.lease = Some(lease);
                self.invoice = Some(bolt11);
                self.state = SellerState::Invoiced;
                self.pending()
            }
            (
                Incoming::PeerKey { trade_key, .. },
                SellerState::Open
                | SellerState::Invoiced
                | SellerState::Opening
                | SellerState::Opened,
            ) => {
                let known = self.buyer_trade.is_some();
                learn_peer(&mut self.buyer_trade, trade_key)?;
                if known {
                    return Ok(Vec::new());
                }
                // An invoice still owed to the instance goes with it: what is sent now replaces it.
                if self.state == SellerState::Invoiced && self.unsent {
                    return self.pending();
                }
                Ok(self.invoice_to_buyer().into_iter().collect())
            }
            (Incoming::Preimage { .. }, SellerState::Opened) if self.bond_owed => {
                // The instance gave us the buyer's bond: that is this lease's outcome. Settling the
                // upfront payment too would take the fee as well, once the instance pays one of our
                // claims, now or later (#75). The run stays here, its claims watched, until one is
                // paid; the payment goes back then, or before its lock runs out.
                Err(RunError::BondTaken)
            }
            (Incoming::Preimage { preimage, .. }, SellerState::Opened) => {
                let lease = self
                    .lease
                    .as_ref()
                    .ok_or(RunError::OutOfOrder("no lease"))?;
                let secret = lease_wire::check_preimage(lease.contract(), &preimage)?;
                // Tried again at once after an error: when the lock is running out, the look at our
                // node that follows gives the payment back, and there is no later try.
                if settle(lease, backend, secret).await.is_err() {
                    settle(lease, backend, secret).await?;
                }
                self.state = SellerState::Active;
                Ok(vec![Outgoing::ToInstance(lease_wire::active(order_id))])
            }
            (Incoming::Canceled { .. }, SellerState::Open) => {
                self.state = SellerState::Canceled;
                Ok(Vec::new())
            }
            // The lease is over there too: nobody waits for our cancel any more.
            (Incoming::Canceled { .. }, SellerState::Canceled) if self.cancel_owed.is_some() => {
                self.cancel_owed = None;
                Ok(Vec::new())
            }
            (Incoming::Canceled { .. }, SellerState::Invoiced) => {
                // No channel yet: give the buyer its payment back at once. If our node fails at
                // that, the next step does it: nothing is opened from here on.
                self.canceled_by_instance = true;
                if let Some(lease) = &self.lease {
                    lease.cancel(backend).await?;
                }
                self.state = SellerState::Canceled;
                Ok(Vec::new())
            }
            (Incoming::Canceled { .. }, SellerState::Opening) => {
                // Between noticing the payment and recording the channel. Nothing is opened from
                // here on, and the next step ends the lease: as in `Opened` if our node already
                // has the channel, and with the payment back if it has none. That takes a look at
                // our node, which can fail or tell nothing yet. The cancel must not be lost for
                // that: it does not come again.
                self.canceled_by_instance = true;
                Ok(Vec::new())
            }
            (Incoming::Canceled { .. }, SellerState::Opened) => {
                // The channel is open and the buyer's payment is locked at our node. The buyer
                // can still release the preimage; if it does not, the payment times out. Giving
                // it back on an instance's word would hand over the channel for nothing.
                self.canceled_by_instance = true;
                Ok(Vec::new())
            }
            (Incoming::BondOwed { .. }, SellerState::Opened) if self.offer.bond_sat > 0 => {
                // The buyer never released the preimage and the instance took its bond for us.
                // Claimed on the next look at our node.
                self.bond_owed = true;
                Ok(Vec::new())
            }
            _ => Err(RunError::OutOfOrder("the message does not fit this lease")),
        }
    }

    /// [`Self::step`] for a test that keeps nothing.
    #[cfg(test)]
    pub(crate) async fn tick(
        &mut self,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        self.step(backend, now, &|_| Ok(())).await
    }

    /// Looks at our node. Opening the channel takes two ticks, with a save by the caller in
    /// between: the first notices the buyer's locked payment and notes the channels our node has
    /// with the buyer; the second opens the channel (or finds the one a run that stopped mid-way
    /// already opened) and reports it.
    ///
    /// `keep` puts the run on disk. The caller does that too with what a step gives back; a step
    /// calls it where the run must be there before the node is asked, or after an answer that
    /// ends the step as an error.
    pub async fn step(
        &mut self,
        backend: &dyn LightningBackend,
        now: u64,
        keep: &Keep<'_, SellerRun>,
    ) -> Result<Vec<Outgoing>, RunError> {
        // Only a run in `Opening` looks for the channel of an open of its own (#124).
        if self.state != SellerState::Opening {
            self.open_under_way = None;
        }
        let (Some(lease), Some(order_id)) = (self.lease.clone(), self.order_id) else {
            return Ok(Vec::new());
        };
        match self.state {
            SellerState::Invoiced => {
                if self.canceled_by_instance {
                    lease.cancel(backend).await?;
                    self.state = SellerState::Canceled;
                } else if lease.payment_locked(backend).await? {
                    let channels = backend
                        .channels_with(&lease.contract().buyer_node.to_string())
                        .await
                        .map_err(LeaseStepError::from)?;
                    self.channels_before = held::names(&channels);
                    self.state = SellerState::Opening;
                } else if lease.given_back(backend).await? {
                    // Nobody can pay an invoice that our node canceled or let run out: by a cancel
                    // of ours that could not be saved, say. The lease ends as after a cancel.
                    self.state = SellerState::Canceled;
                    return Ok(vec![Outgoing::ToInstance(lease_wire::cancel(
                        order_id, now,
                    ))]);
                }
                Ok(Vec::new())
            }
            SellerState::Opening => {
                // Nothing is open yet. With the buyer's payment back, or its lock running out, the
                // payment goes back and the lease ends, as in `Opened`: waiting on (a buyer's node
                // that refuses every open, say) would make the hop before us go on chain for it
                // (#81). A channel this run opened before it stopped is looked for first, and
                // then the run carries on to `Opened`, which ends it the same way.
                //
                // A channel our node has for this lease is found at every look, during a wait too:
                // an open can fund the channel and still come back as an error (an answer lost).
                // One look decides both, so they cannot disagree.
                let buyer = lease.contract().buyer_node.to_string();
                let may_open = may_still_open(self.open_asked_at, backend, &buyer, now).await;
                // A canceled run waits while its own open may still come, until its payment has to
                // go back: the buyer would get that channel for nothing (#154). It looks once
                // more after that open, and then last. The channel is worth nothing to it, and one
                // that shows up before that may be another lease's whose open was not answered
                // either: that one looks at every step, and is paid for it.
                let waits = self.canceled_by_instance
                    && may_open
                    && !lease.given_back(backend).await?
                    && !lease.lock_running_out(backend).await?;
                if waits && self.open_under_way.is_none() {
                    return Ok(Vec::new());
                }
                let existing = match self.already_opened(&lease, backend).await {
                    Ok(OwnChannel::Found(channel)) => Some(channel),
                    Ok(OwnChannel::Nothing) => None,
                    // Looked at again once the other open is over (#124), or once our node says
                    // what channels it has. The deadline does not wait for that: the payment goes
                    // back now, and the look that can tell ends the run, as `Opened` if our node
                    // has a channel of ours for it after all.
                    cannot_tell => {
                        if !lease.given_back(backend).await?
                            && lease.lock_running_out(backend).await?
                        {
                            lease.cancel(backend).await?;
                        }
                        return cannot_tell.map(|_| Vec::new());
                    }
                };
                if existing.is_none() && waits {
                    return Ok(Vec::new());
                }
                // Nothing is open. A channel that could not confirm before the payment has to go
                // back is not worth its funding fee: the payment goes back now. One that may still
                // come of an earlier open is waited for.
                if existing.is_none()
                    && (self.canceled_by_instance
                        || lease.given_back(backend).await?
                        || match may_open {
                            true => lease.lock_running_out(backend).await?,
                            false => lease.too_late_to_open(backend).await?,
                        })
                {
                    lease.cancel(backend).await?;
                    self.state = SellerState::Canceled;
                    return Ok(Vec::new());
                }
                let outpoint = match existing {
                    // On file by both its names, should the run stop before its next look.
                    Some(channel) => {
                        self.watch.channel_id = channel.channel_id;
                        channel.funding_outpoint
                    }
                    None => {
                        // A refused open is tried again after a growing wait, not at every look
                        // (#73).
                        if self.open_wait.is_some_and(|(until, _)| now < until) {
                            return Ok(Vec::new());
                        }
                        // Nor while our node may still open the one it was asked for (#154).
                        if may_open {
                            return Ok(Vec::new());
                        }
                        // One open to a node at a time: what another run's open gives is its
                        // own, and a node may refuse an open beside one under way (#124).
                        if self.held.opening_to(&buyer) {
                            return Ok(Vec::new());
                        }
                        self.open_asked_at = Some(now);
                        if let Err(e) = keep(self) {
                            // Nothing was asked.
                            self.open_asked_at = None;
                            return Err(RunError::Store(e));
                        }
                        self.open_under_way = Some(self.held.opening(&buyer));
                        let attempt = std::time::Instant::now();
                        match lease
                            .open(backend, self.buyer_addr.clone(), self.config.feerate_sat_vb)
                            .await
                        {
                            Ok(outpoint) => {
                                // Held before the open counts as over, with nothing between.
                                self.held.hold_opened(&outpoint);
                                self.open_under_way = None;
                                outpoint
                            }
                            // The open may have funded the channel all the same (an answer
                            // lost): it counts as under way until our next look settles it, so
                            // no other run takes that channel for its own (#124).
                            Err(e) => {
                                // The wait counts from the refusal: the open itself can take a
                                // while after `now` was read.
                                let refused_at = now.saturating_add(attempt.elapsed().as_secs());
                                let refused =
                                    self.open_wait.map_or(0, |(_, n)| n).saturating_add(1);
                                let wait = (OPEN_RETRY_FIRST_SECS << (refused - 1).min(5))
                                    .min(OPEN_RETRY_MAX_SECS);
                                self.open_wait = Some((refused_at.saturating_add(wait), refused));
                                if matches!(e, LeaseStepError::Node(BackendError::MayOpen(_))) {
                                    self.open_asked_at = Some(refused_at);
                                    // Not saved, the time from before the open is on disk still.
                                    // The step ends with what the node said: `link` saves the run
                                    // again, and tells of both if it cannot.
                                    let _ = keep(self);
                                } else {
                                    self.open_asked_at = None;
                                    keep(self).map_err(RunError::Store)?;
                                }
                                return Err(e.into());
                            }
                        }
                    }
                };
                self.open_wait = None;
                self.open_asked_at = None;
                self.state = SellerState::Opened;
                self.outpoint = Some(outpoint.clone());
                if self.canceled_by_instance {
                    // As when the cancel comes in `Opened`: the instance has ended this lease.
                    return Ok(Vec::new());
                }
                Ok(vec![Outgoing::ToInstance(lease_wire::channel_opened(
                    order_id,
                    lease.contract(),
                    &outpoint,
                )?)])
            }
            SellerState::Opened => {
                // The bond is paid, and that is on file: the upfront payment goes back now, whatever
                // else our node cannot tell. It is not asked for that claim again either: it may
                // have deleted the paid invoice since.
                if self.bond_claim.as_ref().is_some_and(|claim| claim.paid) {
                    return self.end_paid(&lease, backend).await;
                }
                // The time to claim the bond counts from this look, even if our node fails before
                // it comes to the claim.
                if self.bond_owed {
                    self.bond_owed_at.get_or_insert(now);
                }
                // The buyer's payment is locked here only until its HTLC expires. With no
                // preimage by then (the funding never confirmed, say), waiting longer is waiting
                // for nothing, and makes the hop before us go on chain to take it back: we give
                // it back ourselves first (#67). A run that gave it back and stopped before that
                // was saved finds it already back, and ends the same way: its node reports no
                // lock left to wait for. A bond claim under way still ends on its own.
                //
                // A channel our node knows as closing or closed is no lease either, whoever closed
                // it (the buyer's node does, on a reorganisation deeper than its funding, say):
                // the payment goes back now, not when its lock runs out (#85).
                if lease.given_back(backend).await?
                    || lease.lock_running_out(backend).await?
                    || self.channel_closed(&lease, backend).await
                {
                    lease.cancel(backend).await?;
                    if !self.bond_owed {
                        self.state = SellerState::Canceled;
                        return Ok(Vec::new());
                    }
                }
                if self.bond_owed {
                    return self.claim_bond(&lease, order_id, backend, now).await;
                }
                let buyer = lease.contract().buyer_node.to_string();
                // A confirmed channel can be spliced, and the buyer decides when we get the
                // preimage. From here on the channel is known by the id that it keeps, and the
                // lease by the block that its length counts from.
                if let Some(outpoint) = &self.outpoint {
                    let terms = &lease.contract().terms;
                    if self.watch.note(backend, &buyer, outpoint, terms).await {
                        self.hold_in(&self.held);
                    }
                }
                // The buyer's node may drop the connection to set a stalled channel up again, and
                // only we know where to dial (#92).
                if let Some(outpoint) = self.outpoint_now().map(str::to_string) {
                    self.dial
                        .keep(backend, &buyer, self.buyer_addr.as_deref(), &outpoint, now)
                        .await;
                }
                Ok(Vec::new())
            }
            SellerState::Active => self.bill(&lease, order_id, backend, now).await,
            SellerState::Completing => self.collect(&lease, order_id, backend, now).await,
            _ => Ok(Vec::new()),
        }
    }

    /// Claims the buyer's bond the instance said we are owed: an invoice on our own node for
    /// exactly the payout, sent to the instance and watched on our node. Once it is paid, the
    /// buyer's upfront payment, still locked at our node, is given back and the lease is over:
    /// we are paid the bond or the fee, never both. An invoice our node let expire is replaced, for
    /// [`BOND_CLAIM_WINDOW_SECS`]: after that the instance keeps the bond and refuses every claim, so
    /// the lease is over without it.
    async fn claim_bond(
        &mut self,
        lease: &SellerLease,
        order_id: Uuid,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        let owed_at = *self.bond_owed_at.get_or_insert(now);
        // A claim set aside on a refusal that the instance paid all the same: we are paid, as if
        // it were the current one. One our node gives no answer about does not hold up the
        // current claim, or the next: it is reported when there is nothing to send.
        // A paid claim ends this look, so that it is saved before anything else is asked of our
        // node; the next look gives the upfront payment back.
        let nothing = match bond::paid_after_refusal(backend, &mut self.set_aside_claims).await {
            Ok(Some(claim)) => {
                self.bond_claim = Some(claim);
                return Ok(Vec::new());
            }
            Ok(None) => Ok(Vec::new()),
            Err(e) => Err(LeaseStepError::from(e).into()),
        };
        if let Some(claim) = self.bond_claim.clone() {
            // A plain invoice on our node: asked as one, which every backend can answer.
            let seen = backend
                .invoice_state(&claim.invoice)
                .await
                .map_err(LeaseStepError::from)?;
            match seen {
                InvoiceStatus::Paid => {
                    self.bond_claim = Some(BondClaim {
                        paid: true,
                        ..claim
                    });
                    return Ok(Vec::new());
                }
                InvoiceStatus::Expired | InvoiceStatus::Unknown => self.bond_claim = None,
                InvoiceStatus::Unpaid => {}
            }
            return nothing;
        }
        if now >= owed_at.saturating_add(BOND_CLAIM_WINDOW_SECS) {
            // No new claim. One set aside may still be paid, until it expires.
            if self.set_aside_claims.is_empty() {
                lease.cancel(backend).await?;
                self.state = SellerState::Canceled;
            }
            return nothing;
        }
        if self.claim_wait_ticks > 0 {
            self.claim_wait_ticks -= 1;
            return nothing;
        }
        // With as many claims set aside as we watch, the next waits until one of them expires:
        // every invoice that may still be paid stays watched.
        if self.set_aside_claims.len() >= bond::MAX_SET_ASIDE_CLAIMS {
            return nothing;
        }
        let amount_msat = payout_sat(self.offer.bond_sat).saturating_mul(1_000);
        let bolt11 = backend
            .add_invoice(amount_msat, CLAIM_INVOICE_EXPIRY_SECS, "bipnip lease bond")
            .await
            .map_err(LeaseStepError::from)?;
        let payment_hash = bond::payment_hash_of(&bolt11).map_err(bond_error)?;
        // The claim goes under a request id of its own, which the instance names when it
        // refuses it: a refusal of anything else leaves the claim alone.
        let request_id = u64::from_str_radix(&payment_hash[..13], 16).ok();
        self.bond_claim = Some(BondClaim {
            invoice: bolt11.clone(),
            payment_hash,
            expires_at: 0,
            paid: false,
            request_id,
        });
        Ok(vec![Outgoing::ToInstance(lease_wire::bond_claim(
            order_id,
            lease.contract(),
            bolt11,
            request_id,
        ))])
    }

    /// The bond is paid, and the stored claim says so: gives the buyer's upfront payment back, which
    /// ends the lease. The instance pays a bond once, so the claims set aside are over too.
    async fn end_paid(
        &mut self,
        lease: &SellerLease,
        backend: &dyn LightningBackend,
    ) -> Result<Vec<Outgoing>, RunError> {
        self.set_aside_claims.clear();
        lease.cancel(backend).await?;
        self.state = SellerState::Canceled;
        Ok(Vec::new())
    }

    /// Watches the leased channel on our node. Once the lease has run its length: bills the
    /// completion share, or is complete when all of the fee was upfront. When the channel went
    /// before that (or our node cannot tell when it went), the lease is over unbilled.
    async fn bill(
        &mut self,
        lease: &SellerLease,
        order_id: Uuid,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        let contract = lease.contract();
        let Some(outpoint) = self.outpoint.clone() else {
            return Ok(Vec::new());
        };
        self.watch
            .look(
                backend,
                &contract.buyer_node.to_string(),
                &outpoint,
                &contract.terms,
            )
            .await
            .map_err(LeaseStepError::from)?;
        self.hold_in(&self.held);
        if self.watch.ran(contract.terms.duration_blocks) {
            self.ended_at.get_or_insert(now);
            if contract
                .terms
                .completion_sat()
                .map_err(LeaseStepError::from)?
                == 0
            {
                self.state = SellerState::Complete;
                return Ok(Vec::new());
            }
            return self.issue_completion(lease, order_id, backend).await;
        }
        if self.watch.gone.is_some() {
            self.ended_at.get_or_insert(now);
            self.state = SellerState::Closed;
        }
        Ok(Vec::new())
    }

    /// Makes a completion invoice on our node and sends it.
    async fn issue_completion(
        &mut self,
        lease: &SellerLease,
        order_id: Uuid,
        backend: &dyn LightningBackend,
    ) -> Result<Vec<Outgoing>, RunError> {
        let bolt11 = lease.completion_invoice(backend).await?;
        self.completion_invoice = Some(bolt11.clone());
        self.completion_issued = self.completion_issued.saturating_add(1);
        self.state = SellerState::Completing;
        Ok(vec![Outgoing::ToInstance(lease_wire::completion_invoice(
            order_id,
            lease.contract(),
            bolt11,
        ))])
    }

    /// Follows the completion invoice on our node: paid, the lease is complete. One that expired
    /// unpaid is replaced, up to [`MAX_COMPLETION_INVOICES`] and for
    /// [`COMPLETION_BILLING_SECS`] after the lease ended; after that the share is unpaid. When our
    /// node cannot tell whether it was paid, the lease is over with nothing said about it.
    async fn collect(
        &mut self,
        lease: &SellerLease,
        order_id: Uuid,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        let Some(bolt11) = self.completion_invoice.clone() else {
            return Ok(Vec::new());
        };
        super::check_completion_invoice(&bolt11, lease.contract())?;
        match backend
            .invoice_state(&bolt11)
            .await
            .map_err(LeaseStepError::from)?
        {
            InvoiceStatus::Paid => {
                self.state = SellerState::Complete;
                Ok(Vec::new())
            }
            InvoiceStatus::Unpaid => Ok(Vec::new()),
            // It may have been paid. Billed again, the share could be paid twice.
            InvoiceStatus::Unknown => {
                self.ended_at.get_or_insert(now);
                self.state = SellerState::Closed;
                Ok(Vec::new())
            }
            InvoiceStatus::Expired => {
                let ended_at = *self.ended_at.get_or_insert(now);
                if self.completion_issued >= MAX_COMPLETION_INVOICES
                    || now >= ended_at.saturating_add(COMPLETION_BILLING_SECS)
                {
                    self.state = SellerState::Unpaid;
                    return Ok(Vec::new());
                }
                self.issue_completion(lease, order_id, backend).await
            }
        }
    }

    /// Withdraws the offer, or backs out of a lease before the channel is opened: the hold
    /// invoice is canceled, so a buyer that already paid has its payment back at once.
    pub async fn cancel(
        &mut self,
        backend: &dyn LightningBackend,
        request_id: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        let order_id = match (self.state, self.order_id) {
            (SellerState::Open | SellerState::Invoiced, Some(order_id)) => order_id,
            _ => return Err(RunError::OutOfOrder("nothing to cancel at this point")),
        };
        if let Some(lease) = &self.lease {
            lease.cancel(backend).await?;
        }
        self.state = SellerState::Canceled;
        Ok(vec![Outgoing::ToInstance(lease_wire::cancel(
            order_id, request_id,
        ))])
    }

    /// Puts back the state from before a [`cancel`](Self::cancel) that could not be saved, so that
    /// it can be asked for again. A hold invoice stays canceled at our node: the next
    /// [`step`](Self::step) finds it so, and ends the lease.
    pub fn cancel_not_saved(&mut self, before: SellerState) {
        self.state = before;
    }
}

/// Where the buyer's side stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BuyerState {
    /// The take is sent; waiting for the seller's invoice.
    Taking,
    /// The upfront payment is out, and locked once it reached the seller's node. One that our node
    /// gave up on is made again, for as long as the seller's invoice is good; in a lease with a
    /// bond it ends the lease.
    Paid,
    /// The seller reported a channel; our node is checking it.
    Verifying,
    /// The channel passed the check and the preimage was released.
    Released,
    /// The seller settled; the leased channel is watched until the lease has run its length,
    /// and its completion share, if any, is paid.
    Active,
    /// The lease ran its length, and the completion share, if any, is paid.
    Complete,
    /// The channel was gone before the lease had run its length (or our node cannot tell when
    /// it went): the completion share is not owed.
    Closed,
    /// The lease ran its length and the seller never billed the completion share in time, or its
    /// last invoice expired unpaid. Also when nobody can tell any more whether the share was paid
    /// (#139).
    Unbilled,
    /// Over with nothing paid: before the preimage was released, or with our payment given back
    /// before the preimage reached the seller (#67).
    Canceled,
}

/// The completion invoice a buyer accepted, kept before it is paid so a restart never pays a
/// second one for the same lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletionPayment {
    /// The seller's invoice.
    pub invoice: String,
    /// Its payment hash, 64 hex.
    pub payment_hash: String,
    /// Unix seconds after which it can no longer be paid.
    pub expires_at: u64,
    /// True once a payment for it was seen out, until our node's own record says that it failed
    /// (#139). A payment that went out just before the agent stopped, and whose record the node
    /// deleted before the agent looked again, was never seen out and counts as never made. Core
    /// Lightning can delete the try of a payment that got through and keep one that failed: its
    /// record then says that the payment failed, and is believed. On Core Lightning an agent from
    /// before this was told apart set it when its wait ran out, whether or not anything was sent.
    pub sent: bool,
}

/// The buyer's limits for a lease.
#[derive(Debug, Clone, Copy)]
pub struct BuyerConfig {
    /// Most routing fee to pay on the upfront payment, in millisatoshi.
    pub max_fee_msat: u64,
    /// Largest `min_final_cltv_expiry_delta` accepted on the seller's invoice.
    pub max_cltv_delta: u32,
}

/// What a buyer takes: an order and the terms it wants from it.
#[derive(Debug, Clone)]
pub struct TakeRequest {
    /// The order to take.
    pub order_id: Uuid,
    /// Our request id for the take.
    pub request_id: u64,
    /// Which of the wallet's lease trade keys this run talks under; stored with the run.
    pub trade_index: u32,
    /// The seller's node key (66 hex), from the order. The caller has checked the seller's
    /// binding.
    pub seller_node: String,
    /// The Nostr key that binding is for.
    pub seller_key: PublicKey,
    /// The network, from the order.
    pub network: Network,
    /// The terms, from the order at the capacity we want.
    pub terms: LeaseTerms,
    /// Our node binding event (JSON).
    pub binding: String,
    /// Where the seller can reach our node.
    pub node_address: Option<String>,
    /// The bond the order asks of its buyer, if any, and the node it must be paid to.
    pub bond: Option<BondTerms>,
}

/// The bond a lease order asks of its buyer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondTerms {
    /// The instance's node (66 hex), from the instance's own verified binding. A bond invoice
    /// must pay this node.
    pub instance_node: String,
    /// The bond, in satoshi, as the order showed it.
    pub bond_sat: u64,
}

/// The buyer's side of one lease.
#[derive(Debug)]
pub struct BuyerRun {
    instance: PublicKey,
    order_id: Uuid,
    request_id: u64,
    trade_index: u32,
    config: BuyerConfig,
    lease: BuyerLease,
    state: BuyerState,
    /// The seller's trade key, as the instance named it. The preimage goes there.
    seller_trade: Option<PublicKey>,
    /// True once the seller has shown that `seller_trade` is its own. Stored before we pay, and only
    /// then do we pay. So without it a payment on this lease's hash is not ours for the seller, however
    /// it got there: the instance knows the hash, and can ask us for a bond on it.
    seller_shown: bool,
    /// The Nostr key the seller's node was bound to at the take. A run stored before this was
    /// kept has none.
    seller_key: Option<PublicKey>,
    /// The seller's upfront invoice, once we paid it, to pay it again in `Paid`. None once the
    /// instance canceled the lease, and in a run stored in that state before this was kept.
    upfront_invoice: Option<String>,
    /// Funding outpoints of the channels our node already had with the seller at the take.
    channels_before: Vec<String>,
    outpoint: Option<String>,
    waiting_on: Option<String>,
    /// How long the leased channel has been confirmed but not active (#92). Not stored.
    stall: Stall,
    /// Our node binding event and node address, kept so the take can be sent again.
    binding: String,
    node_address: Option<String>,
    /// The bond the order asks for, and our payment of it once the invoice passed our checks.
    bond_terms: Option<BondTerms>,
    bond: Option<BondPayment>,
    /// What our node has shown of the leased channel since the lease went active.
    watch: Watch,
    /// When the lease ended (ran its length, or the channel went), unix seconds.
    ended_at: Option<u64>,
    /// The completion invoice we accepted, if any.
    completion: Option<CompletionPayment>,
    /// True once this lease's outcome was published, or found not to be published.
    outcome_sent: bool,
    /// True when the answer the current state implies has not reached a relay.
    unsent: bool,
    /// The channels the runs stepped beside this one hold (#124). Not stored: the store fills
    /// it as it loads its runs.
    held: HeldChannels,
}

/// A buyer's run as stored. The preimage is not in it: that lives in the lease's own file.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BuyerRecord {
    version: u8,
    instance: String,
    order_id: String,
    request_id: u64,
    trade_index: u32,
    lease_id: String,
    max_fee_msat: u64,
    max_cltv_delta: u32,
    state: BuyerState,
    seller_trade: Option<String>,
    /// Left out once the lease has ended, and for one from before it was kept: an agent from then
    /// reads only a record without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seller_key: Option<String>,
    /// Left out in every state but `Paid`, the only one that needs it: an agent from before it was
    /// kept cannot read a record that has it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upfront_invoice: Option<String>,
    /// Left out in every state but `Taking`: past it the seller has shown its key, or an agent from
    /// before it had to has paid. One such that stopped while it paid left a run in `Taking` without
    /// this: the payment is ours again once the seller shows its key, and else goes back in time.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    seller_shown: bool,
    channels_before: Vec<String>,
    outpoint: Option<String>,
    binding: String,
    node_address: Option<String>,
    #[serde(default)]
    bond_terms: Option<BondTerms>,
    #[serde(default)]
    bond: Option<BondPayment>,
    #[serde(default)]
    watch: Watch,
    #[serde(default)]
    ended_at: Option<u64>,
    #[serde(default)]
    completion: Option<CompletionPayment>,
    #[serde(default)]
    outcome_sent: bool,
    unsent: bool,
}

impl BuyerRun {
    /// A stable name for this run's stored state: the lease id (64 hex). It commits to the
    /// payment hash, so two different preimages can never be stored under one key.
    pub fn store_key(&self) -> String {
        self.lease.contract().id()
    }

    /// Writes the contract and the preimage to a new owner-only file
    /// ([`BuyerLease::save_new`]). Before the take is sent.
    pub fn save_lease(&self, path: &Path) -> Result<(), StoreError> {
        self.lease.save_new(path)
    }

    /// The run as text, to store. The preimage is not in it.
    pub fn to_json(&self) -> Result<String, StoreError> {
        // Of use only while something may be paid. What an ended lease holds, its channel, is to
        // be found by the version before this one as well.
        let seller_key = self.seller_key.filter(|_| !self.ended());
        stored_json(&BuyerRecord {
            version: RECORD_VERSION,
            instance: self.instance.to_hex(),
            order_id: self.order_id.to_string(),
            request_id: self.request_id,
            trade_index: self.trade_index,
            lease_id: self.lease.contract().id(),
            max_fee_msat: self.config.max_fee_msat,
            max_cltv_delta: self.config.max_cltv_delta,
            state: self.state,
            seller_trade: self.seller_trade.map(|key| key.to_hex()),
            seller_key: seller_key.map(|key| key.to_hex()),
            upfront_invoice: self
                .upfront_invoice
                .clone()
                .filter(|_| self.state == BuyerState::Paid),
            seller_shown: self.seller_shown && self.state == BuyerState::Taking,
            channels_before: self.channels_before.clone(),
            outpoint: self.outpoint.clone(),
            binding: self.binding.clone(),
            node_address: self.node_address.clone(),
            bond_terms: self.bond_terms.clone(),
            bond: self.bond.clone(),
            watch: self.watch.clone(),
            ended_at: self.ended_at,
            completion: self.completion.clone(),
            outcome_sent: self.outcome_sent,
            unsent: self.unsent,
        })
    }

    /// Reads a stored run and joins it with its lease, refusing a record that is for another
    /// lease or whose state needs an outpoint or a peer key it does not have.
    pub fn from_json(json: &str, lease: BuyerLease) -> Result<Self, StoreError> {
        let record: BuyerRecord = parsed_json(json)?;
        if record.version != RECORD_VERSION {
            return Err(corrupt("an unknown record version"));
        }
        if record.lease_id != lease.contract().id() {
            return Err(corrupt("the record is for another lease"));
        }
        let seller_trade = record.seller_trade.as_deref().map(stored_key).transpose()?;
        let state = record.state;
        let needs_peer = matches!(
            state,
            BuyerState::Released
                | BuyerState::Active
                | BuyerState::Complete
                | BuyerState::Closed
                | BuyerState::Unbilled
        );
        let needs_outpoint = needs_peer || state == BuyerState::Verifying;
        if (needs_outpoint && record.outpoint.is_none()) || (needs_peer && seller_trade.is_none()) {
            return Err(corrupt("the state does not fit the rest of the record"));
        }
        if record.bond.is_some() && record.bond_terms.is_none() {
            return Err(corrupt("a bond payment in a lease without a bond"));
        }
        // What the run waits on is not stored. This one its owner is to see after the end as well,
        // and no other lease ends unbilled with a payment that was out (#139).
        let no_record = state == BuyerState::Unbilled
            && record.completion.as_ref().is_some_and(|kept| kept.sent);
        Ok(BuyerRun {
            instance: stored_key(&record.instance)?,
            order_id: Uuid::parse_str(&record.order_id).map_err(|_| corrupt("the order id"))?,
            request_id: record.request_id,
            trade_index: record.trade_index,
            config: BuyerConfig {
                max_fee_msat: record.max_fee_msat,
                max_cltv_delta: record.max_cltv_delta,
            },
            lease,
            state,
            seller_trade,
            seller_shown: record.seller_shown || state != BuyerState::Taking,
            seller_key: record.seller_key.as_deref().map(stored_key).transpose()?,
            upfront_invoice: record.upfront_invoice,
            channels_before: record.channels_before,
            outpoint: record.outpoint,
            waiting_on: no_record.then(|| NO_RECORD.into()),
            stall: Stall::default(),
            binding: record.binding,
            node_address: record.node_address,
            bond_terms: record.bond_terms,
            bond: record.bond,
            watch: record.watch,
            ended_at: record.ended_at,
            completion: record.completion,
            outcome_sent: record.outcome_sent,
            unsent: record.unsent,
            held: HeldChannels::default(),
        })
    }

    /// Starts by taking an order on `instance`: draws the preimage, writes the contract dated
    /// `now`, and returns the run and the take message to send. The channels our node already
    /// has with the seller are noted, so none of them can be passed off as the leased one.
    pub async fn take(
        backend: &dyn LightningBackend,
        instance: PublicKey,
        request: TakeRequest,
        config: BuyerConfig,
        now: u64,
    ) -> Result<(Self, Outgoing), RunError> {
        let lease = BuyerLease::start(
            backend,
            &request.seller_node,
            request.network,
            request.terms,
            now,
        )
        .await?;
        let channels = backend
            .channels_with(&request.seller_node)
            .await
            .map_err(LeaseStepError::from)?;
        let message = lease_wire::take(
            request.order_id,
            request.request_id,
            lease.contract(),
            request.binding.clone(),
            request.node_address.clone(),
        );
        let run = BuyerRun {
            instance,
            order_id: request.order_id,
            request_id: request.request_id,
            trade_index: request.trade_index,
            config,
            lease,
            state: BuyerState::Taking,
            seller_trade: None,
            seller_shown: false,
            seller_key: Some(request.seller_key),
            upfront_invoice: None,
            channels_before: held::names(&channels),
            outpoint: None,
            waiting_on: None,
            stall: Stall::default(),
            binding: request.binding,
            node_address: request.node_address,
            bond_terms: request.bond,
            bond: None,
            watch: Watch::default(),
            ended_at: None,
            completion: None,
            outcome_sent: false,
            unsent: false,
            held: HeldChannels::default(),
        };
        Ok((run, Outgoing::ToInstance(message)))
    }

    /// The channel the seller reported, once it did.
    pub fn funding_outpoint(&self) -> Option<&str> {
        self.outpoint.as_deref()
    }

    /// Shares what the runs stepped beside this one hold (#124).
    pub fn set_held(&mut self, held: HeldChannels) {
        self.held = held;
    }

    /// Shares what the runs stepped beside this one hold, as a run taken up again: holds its
    /// channel once it passed our check, not before (#124).
    pub fn take_up_held(&mut self, held: HeldChannels) {
        self.hold_in(&held);
        self.held = held;
    }

    /// Holds the channel this run has, in `held`, once it passed our check (#124).
    pub fn hold_in(&self, held: &HeldChannels) {
        let checked = matches!(
            self.state,
            BuyerState::Released
                | BuyerState::Active
                | BuyerState::Complete
                | BuyerState::Closed
                | BuyerState::Unbilled
        );
        if checked {
            let names = [&self.outpoint, &self.watch.channel_id];
            names
                .into_iter()
                .flatten()
                .for_each(|name| held.hold_taken(name));
        }
    }

    /// Where the run stands.
    pub fn state(&self) -> BuyerState {
        self.state
    }

    /// Our bond, in a word: `-` (the order asks for none), `awaited` (no invoice yet),
    /// `checked` (the invoice passed our checks; not paid yet) or `sent` (our payment is out).
    pub fn bond_status(&self) -> &'static str {
        match (&self.bond, &self.bond_terms) {
            (_, None) => "-",
            (None, Some(_)) => "awaited",
            (Some(bond), Some(_)) if bond.sent => "sent",
            (Some(_), Some(_)) => "checked",
        }
    }

    /// The Nostr key the seller's node was bound to when we took the order, if that was kept.
    pub fn seller_key(&self) -> Option<PublicKey> {
        self.seller_key
    }

    /// The trade key this run waits to hear from before it pays: the one the instance named as the
    /// seller's, until the seller has shown that it is.
    pub fn awaited_peer(&self) -> Option<PublicKey> {
        self.seller_trade
            .filter(|_| self.state == BuyerState::Taking && !self.seller_shown)
    }

    /// Handles a message that came straight from the trade key the instance named as the seller's.
    /// It has to be the seller's invoice for this lease, with proof of the key its node is bound
    /// to. The invoice that is paid is still the one the instance passes on. The caller saves the run
    /// before it passes that one in.
    pub fn on_seller_message(&mut self, opened: &Opened) -> Result<(), RunError> {
        if self.seller_trade != Some(opened.sender) {
            return Err(RunError::Sender);
        }
        if opened.incoming.order_id() != Some(self.order_id) {
            return Err(RunError::OtherOrder);
        }
        let seller = self.seller_key.ok_or(RunError::Sender)?;
        lease_wire::check_seller(opened, self.lease.contract(), &seller)?;
        self.seller_shown = true;
        Ok(())
    }

    /// The node (66 hex) our bond is paid to, when the order asks for one: the instance's.
    pub fn instance_node(&self) -> Option<&str> {
        self.bond_terms
            .as_ref()
            .map(|terms| terms.instance_node.as_str())
    }

    /// The bond the order asks of us, in satoshi; 0 for none.
    pub fn bond_sat(&self) -> u64 {
        self.bond_terms.as_ref().map_or(0, |terms| terms.bond_sat)
    }

    /// Our bond payment, once the instance's invoice passed our checks.
    pub fn bond(&self) -> Option<&BondPayment> {
        self.bond.as_ref()
    }

    /// Which of the wallet's lease trade keys this run talks under.
    pub fn trade_index(&self) -> u32 {
        self.trade_index
    }

    /// The instance the run is on.
    pub fn instance(&self) -> PublicKey {
        self.instance
    }

    /// The order taken.
    pub fn order_id(&self) -> Uuid {
        self.order_id
    }

    /// The contract.
    pub fn contract(&self) -> &LeaseContract {
        self.lease.contract()
    }

    /// What the run waits on, as it last looked: why a payment did not go out, or why the channel
    /// the seller reported has not passed our node's check yet.
    pub fn waiting_on(&self) -> Option<&str> {
        self.waiting_on.as_deref()
    }

    /// True when the answer the current state implies has not reached a relay yet.
    pub fn unsent(&self) -> bool {
        self.unsent
    }

    /// Call when a stored run is taken up again by a new process. If the preimage was released,
    /// it is marked to be sent again: the process before may have ended after storing that it
    /// released and before the message left. Without the preimage the seller is never paid for
    /// a channel it did open, and a buyer's bond could be taken for it. Sent twice it does no
    /// harm: it goes to the seller alone, only after our node has checked the channel again,
    /// and a seller that already settled ignores it.
    ///
    /// No other state is sent again on a restart. A second take or a second offer is answered
    /// by the instance with a refusal, and a refusal can end a run.
    pub fn resumed(&mut self) {
        if self.state == BuyerState::Released {
            self.unsent = true;
        }
    }

    /// Records whether the current state's answer still has to be sent. Stored with the run.
    pub fn set_unsent(&mut self, unsent: bool) {
        self.unsent = unsent;
    }

    /// The message the current state implies, made again: the take while it is unanswered, and
    /// the preimage once released. Empty for states that say nothing.
    ///
    /// The preimage is made again the way it was made the first time: our node checks the
    /// channel, and only a passed check lets it out. A channel that no longer passes is an
    /// error, and nothing is sent.
    pub async fn pending(&self, backend: &dyn LightningBackend) -> Result<Vec<Outgoing>, RunError> {
        match (self.state, &self.outpoint, self.seller_trade) {
            (BuyerState::Taking, _, _) => Ok(vec![Outgoing::ToInstance(lease_wire::take(
                self.order_id,
                self.request_id,
                self.lease.contract(),
                self.binding.clone(),
                self.node_address.clone(),
            ))]),
            (BuyerState::Released, Some(outpoint), Some(seller_trade)) => {
                let id = self.watch.channel_id.as_deref();
                let proof = self.lease.verify_channel(backend, outpoint, id).await?;
                let secret = self.lease.release(&proof)?;
                Ok(vec![Outgoing::ToPeer {
                    to: seller_trade,
                    message: lease_wire::preimage(self.order_id, self.lease.contract(), secret),
                }])
            }
            _ => Ok(Vec::new()),
        }
    }

    /// Handles one message that `sender` authored, at `now` (unix seconds).
    pub async fn on_message(
        &mut self,
        incoming: Incoming,
        sender: &PublicKey,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        if !lease_wire::sender_ok(
            &incoming,
            sender,
            &self.instance,
            self.seller_trade.as_ref(),
        ) {
            return Err(RunError::Sender);
        }
        if let Incoming::Refused {
            order_id,
            request_id,
            reason,
        } = &incoming
        {
            let ours = match order_id {
                Some(order_id) => *order_id == self.order_id,
                None => *request_id == Some(self.request_id),
            };
            if !ours {
                return Err(RunError::OtherOrder);
            }
            // A refusal ends a take the instance never accepted. Once it sent us a bond invoice
            // it did accept it, and a refusal (of a take sent twice, say) changes nothing.
            // While our node gives an error the next look (`tick`) follows it up and says so; what
            // the instance refused is told now.
            if self.state == BuyerState::Taking && self.bond.is_none() {
                let _ = self.end_unless_out(backend).await;
            }
            return Err(RunError::Refused(reason.clone()));
        }
        if incoming.order_id() != Some(self.order_id) {
            return Err(RunError::OtherOrder);
        }

        match (incoming, self.state) {
            (
                Incoming::PeerKey { trade_key, .. },
                BuyerState::Taking | BuyerState::Paid | BuyerState::Verifying,
            ) => {
                learn_peer(&mut self.seller_trade, trade_key)?;
                Ok(Vec::new())
            }
            (Incoming::BondInvoice { invoice, .. }, BuyerState::Taking) => {
                lease_wire::check_names(self.lease.contract(), &invoice.lease_id)?;
                let Some(terms) = &self.bond_terms else {
                    return Err(RunError::OutOfOrder("this lease has no bond"));
                };
                let payment_hash = bond::check_bond_invoice(
                    &invoice.invoice,
                    &terms.instance_node,
                    terms.bond_sat,
                    self.lease.contract().network,
                    Some(now),
                )
                .map_err(bond_error)?;
                // Our preimage would pay it, and our node would show it as the upfront payment.
                if payment_hash == self.lease.contract().payment_hash {
                    let why = "the bond invoice has the payment hash of the lease itself";
                    return Err(bond_error(why.into()));
                }
                match &self.bond {
                    Some(known) if known.invoice != invoice.invoice => {
                        return Err(RunError::OutOfOrder(
                            "another bond invoice was already sent to us",
                        ));
                    }
                    Some(_) => {}
                    // Kept first; paid on the next look at our node, once this is saved.
                    None => {
                        self.bond = Some(BondPayment {
                            invoice: invoice.invoice,
                            payment_hash,
                            sent: false,
                        });
                    }
                }
                Ok(Vec::new())
            }
            (Incoming::UpfrontInvoice { invoice, .. }, BuyerState::Taking) => {
                lease_wire::check_names(self.lease.contract(), &invoice.lease_id)?;
                // A run that stopped after paying and before it was saved: the payment is
                // already locked, and paying again would only be refused by our node.
                if self.seller_shown
                    && matches!(
                        self.lease.payment_state(backend).await,
                        Ok(PaymentState::InFlight)
                    )
                {
                    self.upfront_is_out(invoice.invoice);
                    return Ok(Vec::new());
                }
                // One that has expired is not paid any more, and the seller makes no other. It is
                // given up once our node says that no payment of it is out. While our node does
                // not say, nothing is paid either, and it is asked again on the next step.
                let good_until = self.upfront_good_until(&invoice.invoice);
                if good_until.is_some_and(|at| at <= now) {
                    let hash = &self.lease.contract().payment_hash;
                    let (why, error) = match backend.payment_lookup(hash).await {
                        Ok(Some(PaymentState::InFlight | PaymentState::Succeeded { .. }))
                            if self.seller_shown =>
                        {
                            self.upfront_is_out(invoice.invoice);
                            return Ok(Vec::new());
                        }
                        Ok(_) => (
                            "the upfront invoice expired unpaid: the lease cannot go on".into(),
                            LeaseStepError::Invoice("it has expired".into()),
                        ),
                        Err(e) => (
                            format!("our node gave an error for the upfront payment: {e}"),
                            e.into(),
                        ),
                    };
                    self.waiting_on = Some(why);
                    return Err(error.into());
                }
                // One that we would never pay does not wait for the seller.
                super::check_upfront_invoice(
                    &invoice.invoice,
                    self.lease.contract(),
                    self.config.max_cltv_delta,
                )?;
                // The preimage of this payment will go to the trade key the instance named, so
                // the seller has to show first that the key is its own. Looked at again until then.
                if !self.seller_shown {
                    let why = "the seller has not shown its trade key yet";
                    self.waiting_on = Some(why.into());
                    return Err(RunError::OutOfOrder(why));
                }
                let paid = self
                    .lease
                    .pay_upfront(
                        backend,
                        &invoice.invoice,
                        self.config.max_fee_msat,
                        self.config.max_cltv_delta,
                    )
                    .await;
                // Our node has the payment and cannot tell yet whether it goes out. It is followed
                // like one that is out ([`Self::follow_upfront`]): our node is asked from then on,
                // also before the lease ends for a cancel, and with a bond nothing is paid again.
                if let Err(LeaseStepError::Node(BackendError::Undecided(e))) = &paid {
                    self.waiting_on = Some(format!(
                        "our node cannot tell yet whether the upfront payment goes out: {e}"
                    ));
                    self.upfront_invoice = Some(invoice.invoice);
                    self.state = BuyerState::Paid;
                    return Ok(Vec::new());
                }
                // It could not be made now, or whether it went out is not known: a node that is
                // starting, or that stops while it pays, may call that a refusal. The invoice is
                // looked at again: a payment that is out is found then, and paying again would
                // not pay twice.
                if let Err(LeaseStepError::Node(e)) = paid {
                    let why = format!("our node gave an error for the upfront payment: {e}");
                    self.waiting_on = Some(why);
                    return Err(RunError::PaymentFailed(e.to_string()));
                }
                let paid = paid?;
                if let PaymentState::Failed { reason } = paid {
                    self.waiting_on = Some(format!("the upfront payment failed: {reason}"));
                    return Err(RunError::PaymentFailed(reason));
                }
                self.upfront_invoice = Some(invoice.invoice);
                self.state = BuyerState::Paid;
                self.waiting_on = None;
                Ok(Vec::new())
            }
            (Incoming::ChannelOpened { channel, .. }, BuyerState::Paid) => {
                lease_wire::check_names(self.lease.contract(), &channel.lease_id)?;
                let outpoint = channel.channel_point();
                // A channel we already had is not the one this lease pays for, however well it
                // matches the terms. One that was spliced since is found out by the check.
                if self.channels_before.contains(&outpoint) {
                    return Err(RunError::Step(LeaseStepError::Channel(
                        "the channel existed before this lease".into(),
                    )));
                }
                // Nor is one another run of ours holds: one channel is paid for once (#124). A
                // report alone holds nothing (the channel is held once it passed our check): a
                // report the check refuses must not keep the channel from the lease it is for.
                if self.held.taken_held(&outpoint) {
                    return Err(RunError::Step(LeaseStepError::Channel(
                        "another run of ours holds that channel".into(),
                    )));
                }
                self.outpoint = Some(outpoint);
                self.state = BuyerState::Verifying;
                Ok(Vec::new())
            }
            (Incoming::CompletionInvoice { invoice, .. }, BuyerState::Active) => {
                self.accept_completion(&invoice, backend, now).await
            }
            (Incoming::Active { .. }, BuyerState::Released) => {
                self.state = BuyerState::Active;
                Ok(Vec::new())
            }
            (
                Incoming::Canceled { .. },
                BuyerState::Taking | BuyerState::Paid | BuyerState::Verifying,
            ) => {
                self.end_unless_out(backend).await?;
                Ok(Vec::new())
            }
            _ => Err(RunError::OutOfOrder("the message does not fit this lease")),
        }
    }

    /// The instance said that the lease is over. Our node decides, not the instance: while the
    /// payment is still locked at the seller the lease goes on, and a channel that passes the check
    /// is paid for. When that payment comes back the lease is over, and nothing is paid again for
    /// one canceled, also when our node gives an error now.
    async fn end_unless_out(
        &mut self,
        backend: &dyn LightningBackend,
    ) -> Result<(), LeaseStepError> {
        self.upfront_invoice = None;
        // We have not paid: what our node may show on the hash is another payment (`seller_shown`).
        if self.state == BuyerState::Taking && !self.seller_shown {
            self.state = BuyerState::Canceled;
            self.waiting_on = None;
            return Ok(());
        }
        // A try that ended in an error leaves the lease in `Taking`, and may have gone out. From
        // `Paid` the payment is only followed, whatever the seller's invoice still says.
        if self.state == BuyerState::Taking {
            self.state = BuyerState::Paid;
        }
        if self.unreleased_payment(backend).await? != PaymentState::InFlight {
            self.state = BuyerState::Canceled;
        }
        self.waiting_on = None;
        Ok(())
    }

    /// Our node showed a payment of the seller's upfront invoice out: the lease follows it from now
    /// on. The invoice is kept, to be paid again, only if it is the one we would have paid.
    fn upfront_is_out(&mut self, bolt11: String) {
        let (contract, max_cltv) = (self.lease.contract(), self.config.max_cltv_delta);
        if super::check_upfront_invoice(&bolt11, contract, max_cltv).is_ok() {
            self.upfront_invoice = Some(bolt11);
        }
        self.state = BuyerState::Paid;
        self.waiting_on = None;
    }

    /// When the seller's upfront invoice stops being good (unix seconds): when it says, and never
    /// later than one made in time for this contract can be. `None` for one that cannot be read.
    fn upfront_good_until(&self, bolt11: &str) -> Option<u64> {
        let expires_at = Bolt11Invoice::from_str(bolt11).ok()?.expires_at()?;
        Some(expires_at.as_secs().min(self.upfront_over_at()))
    }

    /// When no upfront invoice made in time for this contract is good any more (unix seconds).
    fn upfront_over_at(&self) -> u64 {
        (self.lease.contract().created_at).saturating_add(UPFRONT_GOOD_SECS)
    }

    /// Where the upfront payment stands as the lease is canceled, up to `Verifying`. The preimage
    /// has never left us by then, and the seller takes no payment for a lease that was canceled: one
    /// that our node has no record of counts as failed.
    async fn unreleased_payment(
        &self,
        backend: &dyn LightningBackend,
    ) -> Result<PaymentState, LeaseStepError> {
        let hash = &self.lease.contract().payment_hash;
        let known = backend.payment_lookup(hash).await?;
        Ok(known.unwrap_or_else(|| PaymentState::Failed {
            reason: "our node has no record of it".into(),
        }))
    }

    /// The look at our node in `Paid`. A payment that failed is made again while the seller's
    /// invoice is good: our node may only have found no route in time. Once the invoice has
    /// expired nothing is paid and nothing is billed, so the lease is over. That is also how it
    /// ends when the seller gave the payment back and its channel report never reached us (#67):
    /// its node takes no payment for that invoice any more. While the payment is still locked, we
    /// wait.
    ///
    /// In a lease with a bond nothing is paid again. A payment that gets through late can leave the
    /// channel too little time before the bond's window ends, and the instance takes the bond then.
    /// A lease that ends before a channel is reported gives it back. While our node has no record of
    /// the payment, such a lease goes on until the invoice we kept has expired: after a restart of
    /// ours the node may still be looking for a route for it.
    async fn follow_upfront(
        &mut self,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<(), RunError> {
        let known = backend
            .payment_lookup(&self.lease.contract().payment_hash)
            .await
            .map_err(LeaseStepError::from)?;
        let failed = match known {
            None => None,
            Some(PaymentState::Failed { reason }) => Some(reason),
            Some(_) => {
                self.waiting_on = None;
                return Ok(());
            }
        };
        let bonded = self.bond_terms.is_some();
        let kept = (self.upfront_invoice.clone()).filter(|_| !bonded || failed.is_none());
        let good = |bolt11: &String| self.upfront_good_until(bolt11).is_some_and(|at| now < at);
        let Some(invoice) = kept.filter(good) else {
            self.state = BuyerState::Canceled;
            self.waiting_on = None;
            return Ok(());
        };
        let reason = failed.unwrap_or_else(|| "our node has no record of it".into());
        if bonded {
            self.waiting_on = Some(format!(
                "the upfront payment may still go out, or the lease ends with its invoice: {reason}"
            ));
            return Ok(());
        }
        let (max_fee_msat, max_cltv_delta) = (self.config.max_fee_msat, self.config.max_cltv_delta);
        let again = self
            .lease
            .pay_upfront(backend, &invoice, max_fee_msat, max_cltv_delta)
            .await;
        let next = match &again {
            Ok(PaymentState::Failed { reason }) => reason.clone(),
            Ok(_) => {
                self.waiting_on = None;
                return Ok(());
            }
            Err(e) => e.to_string(),
        };
        self.waiting_on = Some(format!(
            "the upfront payment failed ({reason}) and is made again: {next}"
        ));
        again?;
        Ok(())
    }

    /// Looks at our node, at `now` (unix seconds). After the take, in a lease with a bond: pays
    /// the bond invoice that passed our checks, once. Until the seller reports a channel: pays the
    /// upfront invoice again if our node gave up on it and no bond is at stake. Once the channel the seller reported passes
    /// the check, and only while our payment is still locked, releases the preimage to the
    /// seller's trade key. Once the lease is active: watches the channel, and pays the
    /// completion invoice we accepted.
    pub async fn tick(
        &mut self,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        if self.state == BuyerState::Active {
            self.watch_and_pay(backend, now).await?;
            return Ok(Vec::new());
        }
        if self.state == BuyerState::Taking {
            if let (Some(bond), Some(terms)) = (&mut self.bond, &self.bond_terms) {
                let was_out = bond.sent;
                let paid = bond::pay_bond(backend, bond, terms.bond_sat).await;
                // While it is out, what we wait on is not the bond's to say.
                if !was_out || !bond.sent {
                    self.waiting_on = bond::waits_on(&paid);
                }
                paid.map_err(LeaseStepError::from)?;
            }
            return Ok(Vec::new());
        }
        if self.state == BuyerState::Paid {
            self.follow_upfront(backend, now).await?;
            return Ok(Vec::new());
        }
        if self.state == BuyerState::Released {
            // Our payment came back: the seller gave it back at the end of its lock, before our
            // preimage reached it (#67). No message is left to come. Nothing is paid and nothing
            // is billed, so the lease is over. While the payment is still locked, we wait.
            if matches!(
                self.lease.payment_state(backend).await?,
                PaymentState::Failed { .. }
            ) {
                self.state = BuyerState::Canceled;
            } else if self.state == BuyerState::Released && self.watch.funding_height.is_none() {
                // The look at the release could not tell, or an older agent made none.
                self.watch = self.noted(backend).await;
                self.hold_in(&self.held);
            }
            return Ok(Vec::new());
        }
        if self.state != BuyerState::Verifying {
            return Ok(Vec::new());
        }
        // Our node first: the payment can come back while we still wait for the seller's trade
        // key, and then there is nobody left to wait for.
        let hash = &self.lease.contract().payment_hash;
        match backend
            .payment_lookup(hash)
            .await
            .map_err(LeaseStepError::from)?
        {
            Some(PaymentState::InFlight) => {}
            // The seller gave the payment back, or it timed out: there is nothing to release for.
            Some(PaymentState::Failed { .. }) => {
                self.state = BuyerState::Canceled;
                self.waiting_on = None;
                return Ok(Vec::new());
            }
            // The seller reported a channel for a payment it cannot hold yet. As in `Paid`, one may
            // still go out while its invoice is good: after a restart of ours the node may still be
            // looking for a route for it. The invoice is not stored in this state, so the wait is
            // for the latest time that any invoice of this contract can be good.
            None => {
                if now < self.upfront_over_at() {
                    self.waiting_on = Some("our node has no record of the upfront payment".into());
                } else {
                    self.state = BuyerState::Canceled;
                    self.waiting_on = None;
                }
                return Ok(Vec::new());
            }
            Some(PaymentState::Succeeded { .. }) => {
                return Err(RunError::OutOfOrder(
                    "the payment settled before the preimage was released",
                ));
            }
        }
        // The preimage goes to nobody who has not shown that the key is the seller's.
        let shown = self.seller_trade.filter(|_| self.seller_shown);
        let (Some(outpoint), Some(seller_trade)) = (self.outpoint.clone(), shown) else {
            self.waiting_on = None;
            return Ok(Vec::new());
        };
        // The channel can be spliced once it is confirmed, and our node shows it at another outpoint
        // and counts from the splice then. So its id is noted before that, and the block that holds
        // its funding now, from which the lease counts. The check comes after it: nothing may come
        // between that and the hold. A look that cannot tell holds back no payment.
        self.watch = self.noted(backend).await;
        let id = self.watch.channel_id.as_deref();
        let verified = self.lease.verify_channel(backend, &outpoint, id).await;
        match verified {
            Ok(proof) if held::is_among(&self.channels_before, proof.channel()) => {
                self.stall.clear();
                self.waiting_on = Some("the channel existed before this lease".into());
                Ok(Vec::new())
            }
            // Another run of ours checked the same channel first, and pays for it (#124).
            Ok(proof)
                if proof
                    .channel()
                    .names()
                    .any(|name| self.held.taken_held(name)) =>
            {
                self.stall.clear();
                self.waiting_on = Some("another run of ours holds that channel".into());
                Ok(Vec::new())
            }
            Ok(proof) => {
                let secret = self.lease.release(&proof)?;
                // Known from here on, whether the look before the check could tell or not.
                self.watch
                    .channel_id
                    .clone_from(&proof.channel().channel_id);
                self.state = BuyerState::Released;
                // Held with the release, with nothing between the check above and here.
                self.hold_in(&self.held);
                self.waiting_on = None;
                Ok(vec![Outgoing::ToPeer {
                    to: seller_trade,
                    message: lease_wire::preimage(self.order_id, self.lease.contract(), secret),
                }])
            }
            Err(LeaseStepError::Channel(why)) => {
                self.stall.clear();
                self.waiting_on = Some(why);
                Ok(Vec::new())
            }
            Err(LeaseStepError::Inactive) => {
                let seller = self.lease.contract().seller_node.to_string();
                self.waiting_on = Some(self.stall.nudge(backend, &seller, now).await);
                Ok(Vec::new())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// True when nothing more will happen in this run: it was canceled, the lease ran its
    /// length (and the completion share, if any, is paid or was never billed), or the channel
    /// went first.
    pub fn finished(&self) -> bool {
        self.ended() && !self.outcome_owed()
    }

    /// True once the run is over, whether or not its outcome is published yet.
    pub fn ended(&self) -> bool {
        matches!(
            self.state,
            BuyerState::Canceled | BuyerState::Complete | BuyerState::Closed | BuyerState::Unbilled
        )
    }

    /// True while the lease is active and only being watched: its channel is looked at until
    /// the lease has run its length, and the completion share, if any, is paid. Also while an
    /// outcome is still to be published.
    pub fn watching(&self) -> bool {
        self.state == BuyerState::Active || (self.ended() && self.outcome_owed())
    }

    /// How this lease ended, as a signed outcome states it, once it has: kept (it ran its
    /// length, billed or not) or closed early. `None` while it runs, and for a lease that ended
    /// any other way.
    pub fn outcome(&self) -> Option<Outcome> {
        let result = match self.state {
            BuyerState::Complete | BuyerState::Unbilled => OutcomeResult::Kept,
            BuyerState::Closed
                if self
                    .watch
                    .gone
                    .is_some_and(|gone| gone.ending == Ending::Early) =>
            {
                OutcomeResult::ClosedEarly
            }
            _ => return None,
        };
        Some(lease_outcome(
            self.lease.contract(),
            &self.watch,
            result,
            Role::Buyer,
            self.outpoint.as_deref(),
            &self.instance,
        ))
    }

    /// True when this lease has an outcome that was not published yet.
    pub fn outcome_owed(&self) -> bool {
        !self.outcome_sent && self.outcome().is_some()
    }

    /// The outcome, ready to sign with our liquidity identity: our binding as content, dated
    /// when the lease ended.
    pub fn outcome_event(&self) -> Option<Result<EventBuilder, OutcomeError>> {
        let outcome = self.outcome()?;
        Some(outcome_builder(&outcome, &self.binding, self.ended_at))
    }

    /// True when the leased channel is announced.
    pub fn announced(&self) -> bool {
        self.lease.contract().terms.announce
    }

    /// Records that the outcome was published, or is not to be.
    pub fn set_outcome_sent(&mut self) {
        self.outcome_sent = true;
    }

    /// True when a command driving the run may stop: the run is finished, or the lease is
    /// active with all of its fee paid upfront, so nothing is left but watching it.
    pub fn at_rest(&self) -> bool {
        self.finished()
            || (self.state == BuyerState::Active
                && self.lease.contract().terms.completion_sat() == Ok(0))
    }

    /// What our node has shown of the leased channel since the lease went active.
    pub fn watch(&self) -> &Watch {
        &self.watch
    }

    /// The completion invoice we accepted, if any.
    pub fn completion(&self) -> Option<&CompletionPayment> {
        self.completion.as_ref()
    }

    /// What we know of the leased channel, after a look at it for a lease that is not active yet
    /// ([`Watch::note`]).
    async fn noted(&self, backend: &dyn LightningBackend) -> Watch {
        let mut watch = self.watch.clone();
        if let Some(outpoint) = &self.outpoint {
            let contract = self.lease.contract();
            let seller = contract.seller_node.to_string();
            watch
                .note(backend, &seller, outpoint, &contract.terms)
                .await;
        }
        watch
    }

    /// Looks at the leased channel on our node. When a reorganisation has taken the lease back
    /// below its length (#104), it has not ended: the end time it had is dropped, whichever look
    /// finds that out (#137), and set again when it ends.
    async fn look(&mut self, backend: &dyn LightningBackend) -> Result<(), RunError> {
        let Some(outpoint) = self.outpoint.clone() else {
            return Err(RunError::OutOfOrder(
                "no channel is recorded for this lease",
            ));
        };
        let contract = self.lease.contract();
        let peer = contract.seller_node.to_string();
        self.watch
            .look(backend, &peer, &outpoint, &contract.terms)
            .await
            .map_err(LeaseStepError::from)?;
        // By the id too, which a run of an older agent learns only here (#124).
        self.hold_in(&self.held);
        if !self.watch.ran(contract.terms.duration_blocks) && self.watch.gone.is_none() {
            self.ended_at = None;
        }
        Ok(())
    }

    /// Takes the seller's completion invoice if our own node says the lease earned it: the
    /// channel was open, with as many confirmations as the lease is long. Too early is an
    /// out-of-order message, looked at again later. The invoice is kept and paid on the next
    /// look at our node, so it is on disk before any payment leaves.
    ///
    /// **One completion payment per lease.** A different invoice replaces the one kept only once
    /// that one has expired and our node says that no payment for it is out or made. It is refused
    /// for good when the share is paid. Until that is known it is looked at again later: the
    /// payment under way may fail, and our clock may be behind the seller's. A payment that was
    /// out and that our node has no record of any more may have been made (#139): no other invoice
    /// is taken then, unless the record turns up again and says that it failed.
    async fn accept_completion(
        &mut self,
        invoice: &LeaseInvoice,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        let contract = self.lease.contract().clone();
        lease_wire::check_names(&contract, &invoice.lease_id)?;
        let payment_hash = super::check_completion_invoice(&invoice.invoice, &contract)?;
        let expires_at = Bolt11Invoice::from_str(&invoice.invoice)
            .ok()
            .and_then(|parsed| parsed.expires_at())
            .map_or(0, |at| at.as_secs());
        let kept = self.completion.as_mut();
        if (kept.as_ref()).is_some_and(|kept| kept.invoice == invoice.invoice) {
            return Ok(Vec::new());
        }
        // Before the one kept is looked at: a message that is looked at again must end some time.
        if now >= expires_at {
            return Err(bond_error("the completion invoice has expired".into()));
        }
        if let Some(kept) = kept {
            let known = backend
                .payment_lookup(&kept.payment_hash)
                .await
                .map_err(LeaseStepError::from)?;
            // As in `pay_completion`, also when the other invoice is refused below: the record may
            // be gone at the next look.
            match known {
                Some(PaymentState::Failed { .. }) => kept.sent = false,
                Some(PaymentState::InFlight | PaymentState::Succeeded { .. }) => kept.sent = true,
                None => {}
            }
            match known {
                Some(PaymentState::Succeeded { .. }) => {
                    return Err(bond_error("the completion share is already paid".into()));
                }
                Some(PaymentState::InFlight) => {
                    return Err(RunError::OutOfOrder("a completion payment is under way"));
                }
                None if kept.sent => return Err(RunError::OutOfOrder(NO_RECORD)),
                None | Some(PaymentState::Failed { .. }) if now < kept.expires_at => {
                    return Err(RunError::OutOfOrder(
                        "another completion invoice for this lease is still good",
                    ));
                }
                None | Some(PaymentState::Failed { .. }) => {}
            }
        }
        self.look(backend).await?;
        if !self.watch.ran(contract.terms.duration_blocks) {
            return Err(RunError::OutOfOrder("the lease has not run its length yet"));
        }
        self.completion = Some(CompletionPayment {
            invoice: invoice.invoice.clone(),
            payment_hash,
            expires_at,
            sent: false,
        });
        self.waiting_on = None;
        Ok(Vec::new())
    }

    /// The look at our node while the lease is active: the channel, then the completion share.
    /// Pays the completion invoice we kept, unless our node says a payment for it is already out
    /// or made. Without one, the run ends once the lease has run its length (all of the fee was
    /// upfront, or the seller never billed in time) or once the channel went before that.
    async fn watch_and_pay(
        &mut self,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<(), RunError> {
        self.look(backend).await?;
        let terms = self.lease.contract().terms;
        let ran = self.watch.ran(terms.duration_blocks);
        if ran || self.watch.gone.is_some() {
            self.ended_at.get_or_insert(now);
        }
        if let Some(kept) = self.completion.clone() {
            let paid = self.pay_completion(kept, backend, now).await;
            if let Err(RunError::Step(LeaseStepError::Node(e))) = &paid {
                let why = format!("our node gave an error for the completion payment: {e}");
                self.waiting_on = Some(why);
            }
            return paid;
        }
        if terms.completion_sat().map_err(LeaseStepError::from)? == 0 {
            if ran {
                self.state = BuyerState::Complete;
            } else if self.watch.gone.is_some() {
                self.state = BuyerState::Closed;
            }
            return Ok(());
        }
        if ran {
            if self.billing_over(now) {
                self.state = BuyerState::Unbilled;
            } else {
                self.waiting_on = Some("the seller's completion invoice".into());
            }
        } else if self.watch.gone.is_some() {
            self.state = BuyerState::Closed;
        }
        Ok(())
    }

    /// True once the seller has had [`COMPLETION_WAIT_SECS`] to be paid, counted from the end that
    /// stands: a reorganisation can take one back (#137).
    fn billing_over(&self, now: u64) -> bool {
        self.ended_at
            .is_some_and(|ended_at| now >= ended_at.saturating_add(COMPLETION_WAIT_SECS))
    }

    /// Pays the completion invoice we kept, once: our node is asked first, so a restart, or a
    /// stop between paying and saving, never pays it twice. When a payment was out and our node
    /// has no record of it any more, nobody can tell whether the share was paid, and nothing more
    /// is paid (#139). An invoice that no payment was seen out for stays payable without a record:
    /// a payment that found no route may leave none.
    async fn pay_completion(
        &mut self,
        mut kept: CompletionPayment,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<(), RunError> {
        let known = backend
            .payment_lookup(&kept.payment_hash)
            .await
            .map_err(LeaseStepError::from)?;
        // Only our node's own record takes back that a payment was out: not one that was held back,
        // nor the invoice's expiry. Kept only once the next try has an answer: one that ends in an
        // error may have gone out.
        if matches!(known, Some(PaymentState::Failed { .. })) {
            kept.sent = false;
        }
        let ran = self.watch.ran(self.lease.contract().terms.duration_blocks);
        let state = match known {
            // A reorganisation that moved the funding tx took the lease back below its length
            // after the bill was kept (#104): nothing is paid until it has run again. If the
            // channel is gone as well, the share is not owed, and the lease ends closed, as one
            // never billed does. A payment our node already knows of is still followed below.
            Some(PaymentState::Failed { .. }) | None if !ran => {
                if self.watch.gone.is_some() {
                    self.completion = None;
                    self.waiting_on = None;
                    self.state = BuyerState::Closed;
                } else {
                    self.completion = Some(kept);
                    self.waiting_on = Some(
                        "the lease to run its length again (a reorganisation moved its funding \
                         transaction)"
                            .into(),
                    );
                }
                return Ok(());
            }
            // Its owner is told, and the lease ends after the usual wait, as one never billed.
            None if kept.sent => {
                self.completion = Some(kept);
                self.waiting_on = Some(NO_RECORD.into());
                if self.billing_over(now) {
                    self.state = BuyerState::Unbilled;
                }
                return Ok(());
            }
            Some(PaymentState::Failed { .. }) | None if now >= kept.expires_at => {
                self.completion = Some(kept);
                if self.billing_over(now) {
                    self.state = BuyerState::Unbilled;
                    self.waiting_on = None;
                } else {
                    self.waiting_on =
                        Some("the completion invoice expired unpaid; waiting for a new one".into());
                }
                return Ok(());
            }
            Some(PaymentState::Failed { .. }) | None => backend
                .pay_invoice(
                    &kept.invoice,
                    self.config.max_fee_msat,
                    COMPLETION_PAY_WAIT_SECS,
                )
                .await
                .map_err(LeaseStepError::from)?,
            Some(state) => state,
        };
        match state {
            PaymentState::Succeeded { .. } => {
                kept.sent = true;
                self.state = BuyerState::Complete;
                self.waiting_on = None;
                // A payment made before a reorganisation took the lease back below its length
                // can succeed while the end time is cleared: the lease ends now.
                self.ended_at.get_or_insert(now);
            }
            PaymentState::InFlight => {
                kept.sent = true;
                self.waiting_on = Some("the completion payment is under way".into());
            }
            PaymentState::Failed { reason } => {
                self.waiting_on = Some(format!("the completion payment failed: {reason}"));
            }
        }
        self.completion = Some(kept);
        Ok(())
    }

    /// Backs out before paying, or once our node says that the upfront payment failed: without a
    /// bond that one is made again until this. Our node is asked each time, also in `Taking`: a try
    /// that ended in an error may have gone out. After the payment is locked there is nothing for
    /// the buyer to cancel: the seller gives the payment back, or it times out.
    pub async fn cancel(
        &mut self,
        backend: &dyn LightningBackend,
        request_id: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        let nothing_out = match self.state {
            BuyerState::Taking => true,
            BuyerState::Paid | BuyerState::Verifying => self.bond_terms.is_none(),
            _ => false,
        } && matches!(
            self.unreleased_payment(backend).await?,
            PaymentState::Failed { .. }
        );
        if !nothing_out {
            return Err(RunError::OutOfOrder("nothing to cancel at this point"));
        }
        self.state = BuyerState::Canceled;
        self.waiting_on = None;
        Ok(vec![Outgoing::ToInstance(lease_wire::cancel(
            self.order_id,
            request_id,
        ))])
    }

    /// Puts back the state from before a [`cancel`](Self::cancel) that could not be saved, and what
    /// the run waited on, so that it can be asked for again.
    pub fn cancel_not_saved(&mut self, before: BuyerState, waiting_on: Option<String>) {
        self.state = before;
        self.waiting_on = waiting_on;
    }
}
