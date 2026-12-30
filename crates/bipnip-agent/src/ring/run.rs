//! One member's part in a ring, driven by messages ([`RingRun`]).
//!
//! It takes the messages [`crate::ring_wire::open`] read, plus a periodic [`RingRun::tick`] to
//! look at its own node, and answers with the messages to send. There is no relay and no clock
//! in here: the caller delivers, sends, saves after every call, and passes the time.
//!
//! What this member does not take on the instance's word:
//!
//! - **The roster.** Every member's node binding is checked; our own node must be in it, bound to
//!   our own key; and it must be the ring we created or joined: same capacity, announce flag,
//!   window and size.
//! - **That everyone committed.** No channel is opened before there is one valid commit per
//!   member, by the key that member's node vouches for.
//! - **The channel opened to us.** The previous member's report only says where to look. We
//!   confirm it when our own node shows a channel at that outpoint that the other side opened,
//!   with the ring's capacity and announce flag, confirmed and active, and that was not there
//!   before the roster.
//!
//! - **The bond invoice**, in a ring that asks for a bond. It is paid only if it pays the node
//!   the instance's own binding names, for exactly the bond in the roster we signed, and cannot
//!   lock our payment for longer than the limit ([`super::bond`]). We do not open before the
//!   instance says every member committed, which in such a ring it says only once every bond is
//!   locked.
//!
//! What it does on the instance's word: wait. An instance that withholds messages stalls a ring;
//! the window then ends it. In a ring with a bond the instance also decides, at the end of the
//! window, whose bond is taken: that is the trust a member gives it by joining, bounded by the
//! size of the bond. When the closing report says the member that should have opened to us lost
//! its bond, we send an invoice for it and watch our own node for the payment.
//!
//! A run that stops after opening its channel and before it is saved finds that channel on its
//! node again (it was not there when the roster was checked) and reports it instead of opening
//! another. A message no relay took is kept with the run and sent again
//! ([`crate::ring::link`]).

use crate::stall::{Dial, Stall};
use bipnip_ln::{BackendError, ChannelView, InvoiceStatus, LightningBackend, OpenRequest};
use mostro_core::bond::{BOND_CLAIM_WINDOW_SECS, payout_sat};
use mostro_core::node_binding::{MAX_FUTURE_SKEW_SECS, Network};
use mostro_core::outcome::{Deal, Outcome, OutcomeError, OutcomeResult};
use mostro_core::prelude::{Action, CantDoReason, Message};
use mostro_core::ring::{Ring, RingTerms};
use mostro_core::ring_message::{RingOffer, RingRoster, RingSeat};
use mostro_core::rules::Rules;
use nostr_sdk::prelude::{EventBuilder, Keys, PublicKey, Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use super::bond::{BondClaim, BondPayment};
use super::bond::{MAX_SET_ASIDE_CLAIMS, check_bond_invoice, paid_after_refusal, payment_hash_of};
use crate::config::Repeats;
use crate::held::{self, HeldChannels, Opening};
use crate::lease::run::{OPEN_RETRY_FIRST_SECS, OPEN_RETRY_MAX_SECS, may_still_open};
use crate::lease::store::{Keep, StoreError};
use crate::ring_wire::{self, RingIncoming, RingWireError};

/// How long our invoice for a bond we are owed stays payable.
const CLAIM_INVOICE_EXPIRY_SECS: u32 = 3_600;
/// How long to wait before claiming again after the instance refused a claim.
const CLAIM_RETRY_SECS: u64 = 60;

/// How long a member waits before it sends again a message the instance must still act on: the
/// first wait, doubled after each repeat up to [`RING_SEND_AGAIN_MAX_SECS`]. A relay that took a
/// message does not mean the instance read it: an instance that was down when it came never
/// does (#74). Each message keeps its own wait.
pub const RING_SEND_AGAIN_FIRST_SECS: u64 = 300;
/// The longest wait between repeats.
const RING_SEND_AGAIN_MAX_SECS: u64 = 3_600;

/// The wait before the next repeat, after `again` repeats of the message.
fn send_again_wait(again: u32) -> u64 {
    // 300 s doubled four times is past the longest wait: the shift stays small.
    (RING_SEND_AGAIN_FIRST_SECS << again.min(4)).min(RING_SEND_AGAIN_MAX_SECS)
}

/// How long past the ring's expiry an offer or a slot take still waits for the instance's
/// answer before its run ends: an answer sent in time can reach us late, after a relay outage or
/// failed fetches. One that reached a relay while the instance was down is never read, and is
/// never answered (#108).
pub const RING_ANSWER_GRACE_SECS: u64 = 3_600;

/// How long past the end of its window a member still waits to hear how its ring ended, before
/// its run ends without that. The instance sends its closing report once, and it can be lost like
/// any message; one that is gone for good answers no repeat either. In a ring with a bond the
/// time to claim one comes on top: until then a late report can still say that one is owed to us.
pub const RING_ENDING_GRACE_SECS: u64 = 86_400;

/// When half of the ring's window is over. Its instance opens it before that or not at all: the
/// members have the other half to open their channels in.
fn half_over(ring: &Ring) -> u64 {
    ring.created_at
        .saturating_add(ring.terms.open_window_secs / 2)
}

/// The messages a member sends again while the instance has not acted on them.
const REPEATED: [Action; 5] = [
    Action::RingOffer,
    Action::TakeRingSlot,
    Action::RingCommit,
    Action::RingEdgeOpened,
    Action::RingEdgeVerified,
];

/// When a relay last took one of the [`REPEATED`] messages, and how many times it went again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SentAt {
    action: Action,
    at: u64,
    again: u32,
}

/// Why a message or a tick did nothing.
#[derive(Debug)]
pub enum RingRunError {
    /// The message does not come from the instance the ring runs on.
    Sender,
    /// The message is about another order.
    OtherOrder,
    /// The message does not fit where the ring stands.
    OutOfOrder(&'static str),
    /// The message failed its checks: a field, the roster, a binding or a commit.
    Wire(RingWireError),
    /// Well-formed and consistent, but not the ring we are in; the reason says how.
    NotOurRing(&'static str),
    /// Our ring, but we do not commit to it, and our run is over; the reason says why.
    NoCommit(String),
    /// Our node could not be asked, or refused.
    Node(String),
    /// The instance refused what we sent.
    Refused(Option<CantDoReason>),
    /// The bond invoice failed our checks; it is not paid.
    Bond(String),
    /// The run could not be put on disk before what the step was to do next, so it was not done.
    Store(StoreError),
}

impl std::fmt::Display for RingRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RingRunError::Sender => write!(f, "the message does not come from the instance"),
            RingRunError::OtherOrder => write!(f, "the message is about another order"),
            RingRunError::OutOfOrder(what) => write!(f, "out of order: {what}"),
            RingRunError::Wire(e) => write!(f, "{e}"),
            RingRunError::NotOurRing(what) => write!(f, "not our ring: {what}"),
            RingRunError::NoCommit(why) => write!(f, "we do not commit to the ring: {why}"),
            RingRunError::Node(e) => write!(f, "node: {e}"),
            RingRunError::Refused(Some(reason)) => write!(f, "the instance refused: {reason:?}"),
            RingRunError::Refused(None) => write!(f, "the instance refused"),
            RingRunError::Bond(why) => write!(f, "bond: {why}"),
            RingRunError::Store(e) => write!(f, "the run could not be saved: {e}"),
        }
    }
}

impl std::error::Error for RingRunError {}

impl From<RingWireError> for RingRunError {
    fn from(e: RingWireError) -> Self {
        RingRunError::Wire(e)
    }
}

impl From<mostro_core::ring_message::RingMessageError> for RingRunError {
    fn from(e: mostro_core::ring_message::RingMessageError) -> Self {
        RingRunError::Wire(RingWireError::Invalid(e))
    }
}

impl From<bipnip_ln::BackendError> for RingRunError {
    fn from(e: bipnip_ln::BackendError) -> Self {
        RingRunError::Node(e.to_string())
    }
}

/// What a run holds of all that its [`cancel`](RingRun::cancel) changes.
#[derive(Debug, Clone)]
pub struct BeforeCancel {
    state: RingState,
    closed_at: Option<u64>,
    outcome_sent: bool,
    waiting_on: Option<String>,
    unsent: Vec<Message>,
}

/// Where a member's part in a ring stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RingState {
    /// Our ring is sent; the instance has not answered.
    Offering,
    /// Our take is sent; the instance has not answered.
    Joining,
    /// We hold a slot; the ring is filling.
    Seated,
    /// The roster passed our checks and our commit is sent.
    Committed,
    /// Every member committed: channels are being opened and confirmed.
    Open,
    /// The ring ended with every channel confirmed.
    Success,
    /// The ring ended with some channels missing, or without our hearing how it ended.
    Partial,
    /// Over before we committed or, in a ring with a bond, before every bond was locked.
    Canceled,
}

/// A ring to join: what the order said, and our seat.
#[derive(Debug, Clone)]
pub struct JoinRequest {
    /// The instance's node (66 hex), from its verified binding; needed when the ring has a bond.
    pub instance_node: Option<String>,
    /// The order to join.
    pub order_id: Uuid,
    /// Our request id for the take.
    pub request_id: u64,
    /// Which of the wallet's lease trade keys this run talks under; stored with the run.
    pub trade_index: u32,
    /// The terms the order showed. The roster must have exactly these.
    pub terms: RingTerms,
    /// The size the order showed. The roster must have exactly this many members.
    pub slots: u8,
    /// Our seat: node, binding, address.
    pub seat: RingSeat,
    /// Fee rate of our funding transaction, in sat/vB.
    pub feerate_sat_vb: u64,
    /// When the ring expires (unix seconds), as the order showed it.
    pub expires_at: u64,
}

/// What the edge check says of a channel that is confirmed but not active.
const NOT_ACTIVE: &str = "it is not active yet";
/// Why the second member of a ring of two has not opened yet (#116).
const OTHER_OPENS_FIRST: &str = "the other member opens its channel first";
/// How long the second member of a ring of two waits for the first member's channel before it
/// opens its own all the same (#116), and never more than a tenth of the window: a member whose
/// partner is gone still opens, with time left for its channel to be seen (and, in a ring with a
/// bond, to keep its bond). It ends at the first look after that long, so a run that looks seldom
/// waits until its next look. It never waits when its next look (one poll away, or as far as its
/// last two looks were apart, if more) would come in the second half of the window, so a run that
/// comes back late (the wait is not stored), or looks seldom, opens with at least half the window
/// left for its channel to confirm and be verified, and a round slower than its estimate has that
/// much slack before it costs anything.
pub const RING_OF_TWO_WAIT_SECS: u64 = 120;

/// How long a member waits before it tries an open again that came back as an error, the
/// `failed`th of its ring: as long as a lease's seller (#73), but never more than a thirtieth of
/// the ring's window, so that it goes on asking until close to the window's end (#140).
pub(crate) fn open_retry_secs(failed: u32, window_secs: u64) -> u64 {
    (OPEN_RETRY_FIRST_SECS << failed.saturating_sub(1).min(5))
        .min(OPEN_RETRY_MAX_SECS)
        .min(window_secs / 30)
}

/// One member's part in one ring.
#[derive(Debug)]
pub struct RingRun {
    instance: PublicKey,
    request_id: u64,
    trade_index: u32,
    feerate_sat_vb: u64,
    terms: RingTerms,
    slots: u8,
    /// Our own offer, when we created the ring.
    offer: Option<RingOffer>,
    /// When the ring expires, as the order showed it, when we joined it (our own offer holds it
    /// when we created the ring). None for a joiner stored before it was kept.
    order_expires_at: Option<u64>,
    seat: RingSeat,
    order_id: Option<Uuid>,
    state: RingState,
    roster: Option<RingRoster>,
    /// Channels our node had with the next member when the roster was checked.
    out_before: Vec<String>,
    out_outpoint: Option<String>,
    /// The id that the channel we opened keeps when a splice moves it, once a look has found the
    /// channel, if our node gives one.
    out_channel_id: Option<String>,
    /// Our node has shown that channel, and gives no id. Not stored.
    out_has_no_id: bool,
    out_confirmed: bool,
    /// Channels our node had with the previous member when the roster was checked.
    in_before: Vec<String>,
    in_outpoint: Option<String>,
    /// The id that the channel reported to us keeps when a splice moves it, once confirmed, if our
    /// node gives one.
    in_channel_id: Option<String>,
    in_confirmed: bool,
    /// Positions the closing report named as confirmed.
    verified: Vec<u8>,
    /// The instance's node (66 hex), from its own verified binding; known when the ring has a
    /// bond. A bond invoice must pay this node.
    instance_node: Option<String>,
    bond: Option<BondPayment>,
    /// Positions the closing report named as having lost their bond.
    slashed: Vec<u8>,
    /// True while we are owed the bond of the member that should have opened to us.
    owed: bool,
    closed_at: Option<u64>,
    claim: Option<BondClaim>,
    /// Earlier claims set aside on a refusal, still payable until they expire: the instance may
    /// refuse the copy of a claim while it pays the first, or a refusal may cross the payment.
    set_aside_claims: Vec<BondClaim>,
    claim_not_before: u64,
    /// Messages for the instance that no relay has taken yet, oldest first.
    unsent: Vec<Message>,
    /// When each message the instance must act on last went out, one per action
    /// ([`RingRun::send_again_due`]).
    sent_at: Vec<SentAt>,
    /// True once the outcome of the edge opened to us was published, or is not to be.
    outcome_sent: bool,
    waiting_on: Option<String>,
    /// How long the channel opened to us has been confirmed but not active (#92). Not stored.
    stall: Stall,
    /// When we last dialed the next member's node over our channel not active (#92). Not stored.
    dial: Dial,
    /// When this run first looked at the ring open: the second member of a ring of two waits
    /// from then (#116). Not stored: a restart waits again.
    open_seen_at: Option<u64>,
    /// How often this run is looked at, in seconds (the agent's poll). Not stored.
    poll_secs: u64,
    /// When this run was last looked at, and how far apart its last two looks were: the caller's
    /// round can take longer than its poll. Not stored.
    last_look: Option<u64>,
    look_gap: u64,
    /// The channels the runs stepped beside this one hold (#124). Not stored: the store fills
    /// it as it loads its runs.
    held: HeldChannels,
    /// This run's open to the next member whose channel it has not looked for since (#124): one
    /// under way, one that came back as an error (it may have funded the channel all the same),
    /// or, in a run taken up again before it had a channel, one it may have made before it
    /// stopped. Until then no other run takes a channel to that node or opens one beside it.
    /// Not stored.
    open_under_way: Option<Opening>,
    /// Until when an open that came back as an error is not tried again, and how many did so far
    /// (#140). Not stored.
    open_wait: Option<(u64, u32)>,
    /// When our node was asked for the channel, unix seconds, for as long as it is not known what
    /// came of that. On disk before the node is asked, so that a run taken up again after a stop
    /// does not ask for a second one either (#154).
    open_asked_at: Option<u64>,
}

/// A run as stored. Nothing in it is secret.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RingRecord {
    version: u8,
    instance: String,
    request_id: u64,
    trade_index: u32,
    feerate_sat_vb: u64,
    network: String,
    capacity_sat: u64,
    announce: bool,
    open_window_secs: u64,
    slots: u8,
    offer: Option<RingOffer>,
    /// A joiner's: when the ring expires, as the order showed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    order_expires_at: Option<u64>,
    seat: RingSeat,
    order_id: Option<String>,
    state: RingState,
    roster: Option<RingRoster>,
    out_before: Vec<String>,
    out_outpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    out_channel_id: Option<String>,
    out_confirmed: bool,
    in_before: Vec<String>,
    in_outpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    in_channel_id: Option<String>,
    in_confirmed: bool,
    verified: Vec<u8>,
    #[serde(default)]
    bond_sat: u64,
    #[serde(default, skip_serializing_if = "Rules::is_none")]
    rules: Rules,
    #[serde(default)]
    instance_node: Option<String>,
    #[serde(default)]
    bond: Option<BondPayment>,
    #[serde(default)]
    slashed: Vec<u8>,
    #[serde(default)]
    owed: bool,
    #[serde(default)]
    closed_at: Option<u64>,
    #[serde(default)]
    claim: Option<BondClaim>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    set_aside_claims: Vec<BondClaim>,
    #[serde(default)]
    claim_not_before: u64,
    /// The messages still owed to the instance, as JSON, oldest first.
    #[serde(default)]
    unsent: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sent_at: Vec<SentAt>,
    #[serde(default)]
    outcome_sent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open_asked_at: Option<u64>,
}

const RECORD_VERSION: u8 = 1;

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(what.to_string())
}

/// The names of the channels our node has with `node`.
async fn channel_names(
    backend: &dyn LightningBackend,
    node: &secp256k1::PublicKey,
) -> Result<Vec<String>, RingRunError> {
    let channels = backend.channels_with(&node.to_string()).await?;
    Ok(held::names(&channels))
}

impl RingRun {
    fn new(
        instance: PublicKey,
        request_id: u64,
        trade_index: u32,
        feerate_sat_vb: u64,
        terms: RingTerms,
        slots: u8,
        seat: RingSeat,
    ) -> Self {
        RingRun {
            instance,
            request_id,
            trade_index,
            feerate_sat_vb,
            terms,
            slots,
            offer: None,
            order_expires_at: None,
            seat,
            order_id: None,
            state: RingState::Offering,
            roster: None,
            out_before: Vec::new(),
            out_outpoint: None,
            out_channel_id: None,
            out_has_no_id: false,
            out_confirmed: false,
            in_before: Vec::new(),
            in_outpoint: None,
            in_channel_id: None,
            in_confirmed: false,
            verified: Vec::new(),
            instance_node: None,
            bond: None,
            slashed: Vec::new(),
            owed: false,
            closed_at: None,
            claim: None,
            set_aside_claims: Vec::new(),
            claim_not_before: 0,
            unsent: Vec::new(),
            sent_at: Vec::new(),
            outcome_sent: false,
            waiting_on: None,
            stall: Stall::default(),
            dial: Dial::default(),
            open_seen_at: None,
            poll_secs: 0,
            last_look: None,
            look_gap: 0,
            held: HeldChannels::default(),
            open_under_way: None,
            open_wait: None,
            open_asked_at: None,
        }
    }

    /// Starts by proposing `offer` on `instance`; we take its first slot. Returns the run and
    /// the offer message to send.
    pub fn create(
        instance: PublicKey,
        offer: RingOffer,
        request_id: u64,
        trade_index: u32,
        feerate_sat_vb: u64,
        instance_node: Option<String>,
    ) -> (Self, Message) {
        let mut run = RingRun::new(
            instance,
            request_id,
            trade_index,
            feerate_sat_vb,
            offer.terms(),
            offer.slots,
            offer.seat.clone(),
        );
        let message = ring_wire::offer(request_id, offer.clone());
        run.offer = Some(offer);
        run.instance_node = instance_node;
        (run, message)
    }

    /// Starts by taking a slot of a ring on `instance`. Returns the run and the take message to
    /// send.
    pub fn join(instance: PublicKey, request: JoinRequest) -> (Self, Message) {
        let message = ring_wire::take(request.order_id, request.request_id, request.seat.clone());
        let mut run = RingRun::new(
            instance,
            request.request_id,
            request.trade_index,
            request.feerate_sat_vb,
            request.terms,
            request.slots,
            request.seat,
        );
        run.order_id = Some(request.order_id);
        run.order_expires_at = Some(request.expires_at);
        run.state = RingState::Joining;
        run.instance_node = request.instance_node;
        (run, message)
    }

    /// The messages for the instance that no relay has taken yet, oldest first. Stored with
    /// the run, so what is owed survives a restart.
    pub fn unsent(&self) -> &[Message] {
        &self.unsent
    }

    /// Records which messages are still owed to the instance.
    pub fn set_unsent(&mut self, messages: Vec<Message>) {
        self.unsent = messages;
    }

    /// Records that `messages` reached a relay at `now` (unix seconds): `again` when they were
    /// repeats ([`Self::repeats`]), otherwise new messages. The offer, the take, the commit, the
    /// channel report and the verification each keep their own time; nothing else is sent
    /// again, so nothing else is kept. Stored with the run.
    pub fn note_sent(&mut self, now: u64, messages: &[Message], again: bool) {
        for message in messages {
            let action = message.get_inner_message_kind().action.clone();
            if !REPEATED.contains(&action) {
                continue;
            }
            let count = match self.sent_at.iter().find(|sent| sent.action == action) {
                Some(sent) if again => sent.again.saturating_add(1),
                _ => 0,
            };
            self.sent_at.retain(|sent| sent.action != action);
            self.sent_at.push(SentAt {
                action,
                at: now,
                again: count,
            });
        }
    }

    /// What the instance must still act on at `now` of what this member sent: its offer or its
    /// take until the instance answers it and the roster is in, its commit until the ring opens,
    /// its channel report until the next member's verification comes back, and its own
    /// verification while the ring is open. The commit once more when the window is over and the
    /// closing report has not come: the instance answers a repeat with what it last had to tell
    /// this member, which may be the message that was lost. Not right at the window's end: the
    /// instance needs a moment to close the ring, and refuses a repeat until then. The offer and
    /// the take only before the ring's expiry: the instance answers a repeat with what its first
    /// copy made, and refuses one once the ring ended (#108). The offer and the take only to an
    /// instance that says it answers a repeat that way (`repeats`, #115): to any other each goes
    /// once, since a second copy could make a second ring or take a second seat. That holds for a
    /// run that stopped while its first message was going out, too: it cannot tell whether a
    /// relay took it, and a lost one only ends the run unanswered ([`RING_ANSWER_GRACE_SECS`]).
    /// A joiner stored before the order's expiry was kept knows none, and does not send its take
    /// again. Edge reports only before the window ends: the instance refuses them after it.
    fn owed_to_instance(&self, now: u64, repeats: Repeats) -> Vec<Action> {
        let window_ends_at = self.window_ends_at();
        let window_open = window_ends_at.is_some_and(|at| now < at);
        let ending_due =
            window_ends_at.is_some_and(|at| now >= at.saturating_add(RING_SEND_AGAIN_FIRST_SECS));
        let expires_at = self
            .offer
            .as_ref()
            .map(|offer| offer.expires_at)
            .or(self.order_expires_at);
        // While the ring can be taken, and only to an instance that answers a repeat with what
        // its first copy made (#115).
        let offer_again = repeats == Repeats::Answered && expires_at.is_some_and(|at| now < at);
        match self.state {
            RingState::Offering if offer_again && self.offer.is_some() => vec![Action::RingOffer],
            RingState::Joining if offer_again => vec![Action::TakeRingSlot],
            // Seated, and the roster not in: the instance sends it from memory once, and again
            // with its answer to a repeat (bipnipd #21). The creator's repeat is its offer.
            RingState::Seated if offer_again && self.roster.is_none() => match self.offer {
                Some(_) => vec![Action::RingOffer],
                None => vec![Action::TakeRingSlot],
            },
            RingState::Committed => vec![Action::RingCommit],
            RingState::Open if ending_due => vec![Action::RingCommit],
            RingState::Open if window_open => {
                let mut owed = Vec::new();
                if self.out_outpoint.is_some() && !self.out_confirmed {
                    owed.push(Action::RingEdgeOpened);
                }
                if self.in_outpoint.is_some() && self.in_confirmed {
                    owed.push(Action::RingEdgeVerified);
                }
                owed
            }
            _ => Vec::new(),
        }
    }

    /// True when the message with `action` should go out again at `now`: its wait since a relay
    /// last took it has passed. One no relay took is not on record anew, so it stays due.
    fn due(&self, action: &Action, now: u64) -> bool {
        match self.sent_at.iter().find(|sent| &sent.action == action) {
            Some(sent) => now >= sent.at.saturating_add(send_again_wait(sent.again)),
            // Nothing on record: a run stored before this was kept, or one that stopped before
            // the message went. Once now, and on the record from then on.
            None => true,
        }
    }

    /// True when a message the instance must still act on should go out again at `now` (unix
    /// seconds), although a relay took it: one that reached a relay while the instance was down
    /// is never read (#74, #108). Each message's wait grows with its repeats
    /// ([`RING_SEND_AGAIN_FIRST_SECS`], doubling up to an hour), and one that no relay took is
    /// due at each step until one does. The instance answers a repeated offer or take with what
    /// its first copy made, and any other repeat with what this member may have missed: the bond
    /// invoice, `ring-open`, the next member's verification or how the ring ended. It refuses one
    /// when it has nothing to tell yet, and a refusal leaves `Committed` and `Open` as they are.
    /// The offer and the take go again only when `repeats` says the instance answers a repeat
    /// with what its first copy made (#115). Never while an older message is still owed.
    pub fn send_again_due(&self, now: u64, repeats: Repeats) -> bool {
        self.unsent.is_empty()
            && self
                .owed_to_instance(now, repeats)
                .iter()
                .any(|action| self.due(action, now))
    }

    /// The messages due again at `now` (unix seconds), made again: our offer or our take, as
    /// it first went, under its request id; the commit, signed with `identity`; our channel
    /// report; our verification. No edge report once the window ended, and no offer or take
    /// unless `repeats` allows it.
    pub fn repeats(
        &self,
        identity: &Keys,
        now: u64,
        repeats: Repeats,
    ) -> Result<Vec<Message>, RingRunError> {
        let due: Vec<Action> = self
            .owed_to_instance(now, repeats)
            .into_iter()
            .filter(|action| self.due(action, now))
            .collect();
        let mut out = Vec::new();
        let mut ring = None;
        for action in due {
            match (action, self.order_id) {
                (Action::RingOffer, _) => {
                    if let Some(offer) = &self.offer {
                        out.push(ring_wire::offer(self.request_id, offer.clone()));
                    }
                }
                (Action::TakeRingSlot, Some(order_id)) => {
                    out.push(ring_wire::take(
                        order_id,
                        self.request_id,
                        self.seat.clone(),
                    ));
                }
                (action, Some(order_id)) => {
                    let Some(roster) = self.roster.as_ref() else {
                        continue;
                    };
                    if ring.is_none() {
                        ring = Some(roster.validate()?);
                    }
                    let Some(ring) = ring.as_ref() else {
                        continue;
                    };
                    match (action, &self.out_outpoint, &self.in_outpoint) {
                        (Action::RingCommit, _, _) => {
                            out.push(ring_wire::commit(order_id, ring, identity));
                        }
                        (Action::RingEdgeOpened, Some(outpoint), _) => {
                            out.push(ring_wire::edge_opened(order_id, ring, outpoint)?);
                        }
                        (Action::RingEdgeVerified, _, Some(outpoint)) => {
                            out.push(ring_wire::edge_verified(order_id, ring, outpoint)?);
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        Ok(out)
    }

    /// When the ring's window ends, once its roster passed our checks.
    fn window_ends_at(&self) -> Option<u64> {
        let roster = self.roster.as_ref()?;
        Ring::parse(&roster.ring)
            .ok()
            .map(|ring| ring.window_ends_at())
    }

    /// The ring's terms: what the order showed, and what the roster is held to.
    pub fn terms(&self) -> &RingTerms {
        &self.terms
    }

    /// How many members the ring has, ourselves included: from the order, as its terms are.
    pub fn slots(&self) -> u8 {
        self.slots
    }

    /// The fee rate our funding transaction will pay, in sat/vB.
    pub fn feerate_sat_vb(&self) -> u64 {
        self.feerate_sat_vb
    }

    /// Where the run stands.
    pub fn state(&self) -> RingState {
        self.state
    }

    /// True when nothing more will happen in this run. A ring that ended with a bond owed to
    /// us is not finished until our claim is paid, or the time to claim has passed.
    pub fn finished(&self) -> bool {
        self.ended() && !self.outcome_owed()
    }

    /// Ends a run that waits for a word of the instance's that can no longer come, or that would
    /// change nothing any more. True when it ended the run. Until the roster is in, nothing is
    /// paid or locked, so nothing is lost with it:
    ///
    /// - Our offer or our slot take was never answered, an hour past the ring's expiry
    ///   ([`RING_ANSWER_GRACE_SECS`]): one that reached a relay while the instance was down is
    ///   never read (#108), and by then the instance takes neither.
    /// - We hold a slot, and no ring came of the order: a day past the last moment one that
    ///   filled as the order expired could still be open.
    /// - We committed, and never heard how the ring ended: a day past its window
    ///   ([`RING_ENDING_GRACE_SECS`]), and past the time to claim a bond in a ring with one.
    ///
    /// What is still owed to the instance is dropped with it. The caller asks only in a round
    /// whose relay fetch worked, after that round's messages: a word sent in time is applied
    /// first. A joiner stored before the order's expiry was kept has none, and waits for the
    /// instance until it has the roster.
    pub fn expire_unanswered(&mut self, now: u64) -> bool {
        let expires_at = self
            .offer
            .as_ref()
            .map(|offer| offer.expires_at)
            .or(self.order_expires_at);
        let (from, waits) = match self.state {
            RingState::Offering | RingState::Joining => (expires_at, RING_ANSWER_GRACE_SECS),
            RingState::Seated => {
                let window = self.terms.open_window_secs;
                (expires_at, window.saturating_add(RING_ENDING_GRACE_SECS))
            }
            RingState::Committed | RingState::Open if self.terms.bond_sat > 0 => (
                self.window_ends_at(),
                RING_ENDING_GRACE_SECS.saturating_add(BOND_CLAIM_WINDOW_SECS),
            ),
            RingState::Committed | RingState::Open => {
                (self.window_ends_at(), RING_ENDING_GRACE_SECS)
            }
            RingState::Success | RingState::Partial | RingState::Canceled => return false,
        };
        if from.is_none_or(|from| now < from.saturating_add(waits)) {
            return false;
        }
        if matches!(self.state, RingState::Committed | RingState::Open) {
            self.end_unheard(now);
        } else {
            self.leave();
        }
        true
    }

    /// Leaves a ring that does not open any more at `now`, as half of its window is over.
    fn still_opens(&mut self, ring: &Ring, now: u64) -> Result<(), RingRunError> {
        if now < half_over(ring) {
            return Ok(());
        }
        self.leave();
        Err(RingRunError::NoCommit(
            "half of the ring's window is over, too late for it to open".into(),
        ))
    }

    /// The roster gets no commit yet and is looked at again: says to the operator why.
    fn not_yet(&mut self, why: &'static str) -> RingRunError {
        self.waiting_on = Some(why.into());
        RingRunError::OutOfOrder(why)
    }

    /// Ends the run of a ring that did not open for us.
    fn leave(&mut self) {
        self.state = RingState::Canceled;
        self.waiting_on = None;
        self.unsent.clear();
    }

    /// Ends the run at `now`, its window over, without a closing report. In public it then says
    /// only what our own node saw: the channel opened to us, if it confirmed one. Without the
    /// report we cannot know that one is missing (it may only not have been reported to us), nor
    /// that a bond is owed to us.
    fn end_unheard(&mut self, now: u64) {
        if !self.in_confirmed {
            self.outcome_sent = true;
        }
        self.state = RingState::Partial;
        self.closed_at = Some(now);
        self.waiting_on = None;
        self.unsent.clear();
    }

    /// True once the ring is over for us (and any bond we are owed is paid), whether or not the
    /// outcome of our edge is published yet.
    pub fn ended(&self) -> bool {
        match self.state {
            RingState::Success | RingState::Canceled => true,
            RingState::Partial => !self.owed || self.claim.as_ref().is_some_and(|c| c.paid),
            _ => false,
        }
    }

    /// The outcome of the edge opened to us, once the ring ended: opened, if our node confirmed
    /// the channel from the member before us, else missing. We are the receiver: the member that
    /// owed the channel cannot vouch for its own.
    pub fn outcome(&self) -> Option<Outcome> {
        if !matches!(self.state, RingState::Success | RingState::Partial) {
            return None;
        }
        let ring = self.roster.as_ref()?.validate().ok()?;
        let own = self.seat.node_key().ok()?;
        let opener = ring.receives_from(&own)?;
        let opened = self.in_confirmed;
        Some(Outcome {
            deal: Deal::Ring,
            subject: ring.id(),
            network: ring.terms.network,
            nodes: [opener, own],
            result: if opened {
                OutcomeResult::Opened
            } else {
                OutcomeResult::Missing
            },
            closer: None,
            funding_height: None,
            close_height: None,
            outpoint: (ring.terms.announce && opened)
                .then(|| self.in_outpoint.clone())
                .flatten(),
            instance: Some(self.instance.to_hex()),
        })
    }

    /// True when the ring ended and the outcome of our edge was not published yet.
    pub fn outcome_owed(&self) -> bool {
        !self.outcome_sent && self.outcome().is_some()
    }

    /// The outcome, ready to sign with our liquidity identity: our seat's binding as content,
    /// dated when the ring closed.
    pub fn outcome_event(&self) -> Option<Result<EventBuilder, OutcomeError>> {
        let outcome = self.outcome()?;
        Some(outcome.to_event_builder(&self.seat.binding).map(|builder| {
            builder.custom_created_at(Timestamp::from(self.closed_at.unwrap_or_default()))
        }))
    }

    /// True when the ring's channels are announced.
    pub fn announced(&self) -> bool {
        self.terms.announce
    }

    /// Records that the outcome was published, or is not to be.
    pub fn set_outcome_sent(&mut self) {
        self.outcome_sent = true;
    }

    /// Our bond, in a word: `-` (the ring has none), `awaited` (no invoice yet), `checked` (the
    /// invoice passed our checks; not paid yet) or `sent` (our payment is out).
    pub fn bond_status(&self) -> &'static str {
        match (&self.bond, self.terms.bond_sat) {
            (_, 0) => "-",
            (None, _) => "awaited",
            (Some(bond), _) if bond.sent => "sent",
            (Some(_), _) => "checked",
        }
    }

    /// A bond owed to us, in a word: `-` (none), `owed`, `claimed` (our invoice is sent) or
    /// `paid`.
    pub fn owed_status(&self) -> &'static str {
        match &self.claim {
            Some(claim) if claim.paid => "paid",
            Some(_) => "claimed",
            None if self.owed => "owed",
            None => "-",
        }
    }

    /// Positions the closing report named as having lost their bond.
    pub fn reported_slashed(&self) -> &[u8] {
        &self.slashed
    }

    /// The node (66 hex) our bond is paid to, in a ring with one: the instance's.
    pub fn instance_node(&self) -> Option<&str> {
        self.instance_node.as_deref()
    }

    /// The network the ring is on.
    pub fn network(&self) -> Network {
        self.terms.network
    }

    /// Our bond payment, once the instance's invoice passed our checks.
    pub fn bond(&self) -> Option<&BondPayment> {
        self.bond.as_ref()
    }

    /// Our claim on a bond we are owed, once sent.
    pub fn claim(&self) -> Option<&BondClaim> {
        self.claim.as_ref()
    }

    /// The order id, once known.
    pub fn order_id(&self) -> Option<Uuid> {
        self.order_id
    }

    /// The instance the run is on.
    pub fn instance(&self) -> PublicKey {
        self.instance
    }

    /// Which of the wallet's lease trade keys this run talks under.
    pub fn trade_index(&self) -> u32 {
        self.trade_index
    }

    /// The ring, once its roster passed our checks.
    pub fn ring(&self) -> Option<Ring> {
        self.roster
            .as_ref()
            .and_then(|roster| roster.validate().ok())
    }

    /// The channel we opened to the next member, once opened.
    pub fn opened_outpoint(&self) -> Option<&str> {
        self.out_outpoint.as_deref()
    }

    /// The channel the previous member reported opening to us, once it did.
    pub fn taken_outpoint(&self) -> Option<&str> {
        self.in_outpoint.as_deref()
    }

    /// Shares what the runs stepped beside this one hold (#124).
    pub fn set_held(&mut self, held: HeldChannels) {
        self.held = held;
    }

    /// Holds the channel this run opened, and the one reported to it once confirmed, in `held`
    /// (#124).
    pub fn hold_in(&self, held: &HeldChannels) {
        let opened = [&self.out_outpoint, &self.out_channel_id];
        opened
            .into_iter()
            .flatten()
            .for_each(|name| held.hold_opened(name));
        if self.in_confirmed {
            let names = [&self.in_outpoint, &self.in_channel_id];
            names
                .into_iter()
                .flatten()
                .for_each(|name| held.hold_taken(name));
        }
    }

    /// Shares what the runs stepped beside this one hold, as a run taken up again: holds the
    /// channel it opened, and the one reported to it once confirmed; and counts an open it may
    /// have made before it stopped as under way (#124).
    pub fn take_up_held(&mut self, held: HeldChannels) {
        self.hold_in(&held);
        if self.state == RingState::Open
            && self.out_outpoint.is_none()
            && self.open_under_way.is_none()
            && let Some(next) = self.next_node()
        {
            self.open_under_way = Some(held.opening(&next));
        }
        self.held = held;
    }

    /// For a run the engine halted (it could not be saved): settles an open of its own not
    /// settled yet by a look at our node alone, recording, sending and opening nothing (#124).
    /// Such an open may have funded the channel: the look holds it as this run's, so no other
    /// run takes it, and the open stops keeping other runs off the next member's node. A look
    /// that cannot tell yet is tried again at the next call.
    pub async fn settle_open(&mut self, backend: &dyn LightningBackend, now: u64) {
        if self.open_under_way.is_none() {
            return;
        }
        let ring = self
            .roster
            .as_ref()
            .and_then(|roster| roster.validate().ok());
        match (ring, self.next_node()) {
            (Some(ring), Some(next))
                if self.state == RingState::Open
                    && self.out_outpoint.is_none()
                    && now < ring.window_ends_at() =>
            {
                // What it found is held; nothing else of it matters to a halted run.
                let _ = self
                    .own_channel(backend, &next, ring.terms.capacity_sat)
                    .await;
            }
            _ => self.open_under_way = None,
        }
    }

    /// The node we open our channel to, once the roster names it.
    fn next_node(&self) -> Option<String> {
        let ring = self.roster.as_ref()?.validate().ok()?;
        let own = self.seat.node_key().ok()?;
        ring.opens_to(&own).map(|next| next.to_string())
    }

    /// True once the next member confirmed the channel we opened.
    pub fn our_channel_confirmed(&self) -> bool {
        self.out_confirmed
    }

    /// True once our node saw the channel opened to us and we confirmed it.
    pub fn incoming_confirmed(&self) -> bool {
        self.in_confirmed
    }

    /// The positions the instance's closing report named as confirmed.
    pub fn reported_confirmed(&self) -> &[u8] {
        &self.verified
    }

    /// Why the channel reported to us has not passed our node's check yet, if it has not.
    pub fn waiting_on(&self) -> Option<&str> {
        self.waiting_on.as_deref()
    }

    /// How often the caller looks at this run, in seconds: the second member of a ring of two
    /// never waits past a look that would come too late (#116).
    pub fn set_poll_secs(&mut self, secs: u64) {
        self.poll_secs = secs;
    }

    /// A stable name for this run's stored state: the instance, the request id and our node.
    pub fn store_key(&self) -> String {
        use sha2::{Digest, Sha256};
        let text = format!(
            "{}:{}:{}",
            self.instance.to_hex(),
            self.request_id,
            self.seat.node
        );
        let mut key = bipnip_ln::hexutil::encode(&Sha256::digest(text.as_bytes()));
        key.truncate(32);
        key
    }

    /// The run as text, to store. Nothing in it is secret.
    pub fn to_json(&self) -> Result<String, StoreError> {
        let record = RingRecord {
            version: RECORD_VERSION,
            instance: self.instance.to_hex(),
            request_id: self.request_id,
            trade_index: self.trade_index,
            feerate_sat_vb: self.feerate_sat_vb,
            network: self.terms.network.as_str().to_string(),
            capacity_sat: self.terms.capacity_sat,
            announce: self.terms.announce,
            open_window_secs: self.terms.open_window_secs,
            slots: self.slots,
            offer: self.offer.clone(),
            order_expires_at: self.order_expires_at,
            seat: self.seat.clone(),
            order_id: self.order_id.map(|id| id.to_string()),
            state: self.state,
            roster: self.roster.clone(),
            out_before: self.out_before.clone(),
            out_outpoint: self.out_outpoint.clone(),
            out_channel_id: self.out_channel_id.clone(),
            out_confirmed: self.out_confirmed,
            in_before: self.in_before.clone(),
            in_outpoint: self.in_outpoint.clone(),
            in_channel_id: self.in_channel_id.clone(),
            in_confirmed: self.in_confirmed,
            verified: self.verified.clone(),
            bond_sat: self.terms.bond_sat,
            rules: self.terms.rules,
            instance_node: self.instance_node.clone(),
            bond: self.bond.clone(),
            slashed: self.slashed.clone(),
            owed: self.owed,
            closed_at: self.closed_at,
            claim: self.claim.clone(),
            set_aside_claims: self.set_aside_claims.clone(),
            claim_not_before: self.claim_not_before,
            unsent: self
                .unsent
                .iter()
                .map(Message::as_json)
                .collect::<Result<_, _>>()
                .map_err(|_| corrupt("a message that is owed"))?,
            sent_at: self.sent_at.clone(),
            outcome_sent: self.outcome_sent,
            // Only an open ring asks again: once it is over, an older agent may have the file.
            open_asked_at: self.open_asked_at.filter(|_| self.state == RingState::Open),
        };
        serde_json::to_string(&record).map_err(|e| StoreError::Corrupt(e.to_string()))
    }

    /// Reads a stored run, refusing one whose parts do not fit together.
    pub fn from_json(json: &str) -> Result<Self, StoreError> {
        let record: RingRecord =
            serde_json::from_str(json).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        if record.version != RECORD_VERSION {
            return Err(corrupt("an unknown record version"));
        }
        let terms = RingTerms {
            network: record.network.parse().map_err(|_| corrupt("the network"))?,
            capacity_sat: record.capacity_sat,
            announce: record.announce,
            open_window_secs: record.open_window_secs,
            bond_sat: record.bond_sat,
            rules: record.rules,
        };
        terms.validate().map_err(|_| corrupt("the terms"))?;
        if (record.bond.is_some() || record.owed) && terms.bond_sat == 0 {
            return Err(corrupt("a bond in a ring without bonds"));
        }
        if record.owed && record.closed_at.is_none() {
            return Err(corrupt("a bond owed in a ring that has not ended"));
        }
        record.seat.validate().map_err(|_| corrupt("the seat"))?;
        let order_id = record
            .order_id
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| corrupt("the order id"))?;
        if let Some(roster) = &record.roster {
            roster.validate().map_err(|_| corrupt("the roster"))?;
        }
        let state = record.state;
        let needs_order = state != RingState::Offering && state != RingState::Canceled;
        let needs_roster = matches!(
            state,
            RingState::Committed | RingState::Open | RingState::Success | RingState::Partial
        );
        if (needs_order && order_id.is_none()) || (needs_roster && record.roster.is_none()) {
            return Err(corrupt("the state does not fit the rest of the record"));
        }
        Ok(RingRun {
            instance: PublicKey::parse(&record.instance).map_err(|_| corrupt("a public key"))?,
            request_id: record.request_id,
            trade_index: record.trade_index,
            feerate_sat_vb: record.feerate_sat_vb,
            terms,
            slots: record.slots,
            offer: record.offer,
            order_expires_at: record.order_expires_at,
            seat: record.seat,
            order_id,
            state,
            roster: record.roster,
            out_before: record.out_before,
            out_outpoint: record.out_outpoint,
            out_channel_id: record.out_channel_id,
            out_has_no_id: false,
            out_confirmed: record.out_confirmed,
            in_before: record.in_before,
            in_outpoint: record.in_outpoint,
            in_channel_id: record.in_channel_id,
            in_confirmed: record.in_confirmed,
            verified: record.verified,
            instance_node: record.instance_node,
            bond: record.bond,
            slashed: record.slashed,
            owed: record.owed,
            closed_at: record.closed_at,
            claim: record.claim,
            set_aside_claims: record.set_aside_claims,
            claim_not_before: record.claim_not_before,
            unsent: record
                .unsent
                .iter()
                .map(String::as_str)
                .map(Message::from_json)
                .collect::<Result<_, _>>()
                .map_err(|_| corrupt("a message that is owed"))?,
            sent_at: record.sent_at,
            outcome_sent: record.outcome_sent,
            waiting_on: None,
            stall: Stall::default(),
            dial: Dial::default(),
            open_seen_at: None,
            poll_secs: 0,
            last_look: None,
            look_gap: 0,
            held: HeldChannels::default(),
            open_under_way: None,
            open_wait: None,
            open_asked_at: record.open_asked_at,
        })
    }

    /// The stored roster, checked again, with the Nostr key each member's node vouches for.
    fn checked_roster(&self, now: u64) -> Result<(Ring, Vec<PublicKey>), RingRunError> {
        let roster = self
            .roster
            .as_ref()
            .ok_or(RingRunError::OutOfOrder("there is no roster yet"))?;
        Ok(roster.check(now)?)
    }

    /// Handles one message that `sender` authored, at `now` (unix seconds). `identity` is our
    /// liquidity identity, the key our node is bound to; the commit is signed with it.
    pub async fn on_message(
        &mut self,
        incoming: RingIncoming,
        sender: &PublicKey,
        identity: &Keys,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Message>, RingRunError> {
        let started = std::time::Instant::now();
        if !ring_wire::from_instance(sender, &self.instance) {
            return Err(RingRunError::Sender);
        }
        match &incoming {
            RingIncoming::Offered {
                order_id,
                request_id,
                offer,
            } => {
                if *request_id != Some(self.request_id) || self.offer.as_ref() != Some(offer) {
                    return Err(RingRunError::OtherOrder);
                }
                if self.state != RingState::Offering {
                    // The answer to a repeat of our offer, after the first one seated us: the
                    // same answer, already applied (#108).
                    if self.order_id == Some(*order_id) {
                        return Ok(Vec::new());
                    }
                    return Err(RingRunError::OutOfOrder("the offer was already answered"));
                }
                self.order_id = Some(*order_id);
                self.state = RingState::Seated;
                return Ok(Vec::new());
            }
            RingIncoming::Refused {
                order_id,
                request_id,
                reason,
            } => {
                let ours = match (order_id, self.order_id) {
                    (Some(theirs), Some(ours)) => *theirs == ours,
                    _ => *request_id == Some(self.request_id),
                };
                if !ours {
                    return Err(RingRunError::OtherOrder);
                }
                if matches!(self.state, RingState::Offering | RingState::Joining) {
                    self.state = RingState::Canceled;
                }
                // The answer to a message sent again while the instance has nothing to tell yet
                // (others have to commit, say): nothing is wrong, and it would come every hour.
                if matches!(self.state, RingState::Committed | RingState::Open)
                    && *reason == Some(CantDoReason::NotAllowedByStatus)
                    && self.sent_at.iter().any(|sent| sent.again > 0)
                {
                    return Ok(Vec::new());
                }
                // A claim the instance refused (it may not have settled the bond yet) is set
                // aside, and a new one goes out later. Only a refusal that names the claim's
                // request id: a late refusal of a repeated channel report leaves the claim alone.
                // A claim stored before claims had one has none. A claim set aside may still be
                // paid: its invoice stays watched until it is paid or expires.
                let refused = |claim: &BondClaim| {
                    !claim.paid && (claim.request_id.is_none() || claim.request_id == *request_id)
                };
                if self.state == RingState::Partial
                    && let Some(claim) = self.claim.take_if(|claim| refused(claim))
                {
                    self.set_aside_claims.push(claim);
                    self.claim_not_before = now.saturating_add(CLAIM_RETRY_SECS);
                }
                return Err(RingRunError::Refused(reason.clone()));
            }
            _ => {}
        }
        let order_id = self
            .order_id
            .ok_or(RingRunError::OutOfOrder("the ring has no order id yet"))?;
        if incoming.order_id() != Some(order_id) {
            return Err(RingRunError::OtherOrder);
        }

        match (incoming, self.state) {
            (RingIncoming::SeatTaken { seat, .. }, RingState::Joining) => {
                if seat != self.seat {
                    return Err(RingRunError::NotOurRing(
                        "the seat is not the one we asked for",
                    ));
                }
                self.state = RingState::Seated;
                Ok(Vec::new())
            }
            // The answer to a repeat of our take, after the first one seated us: the same
            // answer, already applied (#108).
            (RingIncoming::SeatTaken { seat, .. }, _) if seat == self.seat => Ok(Vec::new()),
            // The roster again, sent with the answer to a repeat; the first may have crossed the
            // repeat. Already applied (#108).
            (RingIncoming::Roster { roster, .. }, _) if self.roster.as_ref() == Some(&roster) => {
                Ok(Vec::new())
            }
            (RingIncoming::Roster { roster, .. }, RingState::Seated) => {
                // What held it back at the last look: said again below if it still does.
                self.waiting_on = None;
                let (ring, keys) = roster.check(now)?;
                let own = self.seat.node_key()?;
                let position = ring
                    .position(&own)
                    .ok_or(RingRunError::NotOurRing("our node is not in the roster"))?;
                if keys[position] != identity.public_key() {
                    return Err(RingRunError::NotOurRing(
                        "our seat is bound to someone else's key",
                    ));
                }
                match &self.offer {
                    Some(offer) => offer.check_ring(&ring)?,
                    None => {
                        if ring.terms != self.terms || ring.members.len() != usize::from(self.slots)
                        {
                            return Err(RingRunError::NotOurRing(
                                "the roster is not the ring we joined",
                            ));
                        }
                    }
                }
                let (Some(next), Some(previous)) = (ring.opens_to(&own), ring.receives_from(&own))
                else {
                    return Err(RingRunError::NotOurRing("our node is not in the roster"));
                };
                // Asked before we commit: after it, a channel we may not open fails the ring for
                // the others and costs us our bond. The member before us opens to us, so our list
                // need not name it.
                if let Some(why) = backend.refuses_peer(&next.to_string()) {
                    self.leave();
                    return Err(RingRunError::NoCommit(why));
                }
                // The instance dates the roster, and the window with it. One that comes in the
                // second half of its window gets no commit: the ring does not open any more, and
                // a bond would be locked for nothing.
                self.still_opens(&ring, now)?;
                // Nor does one dated ahead: we could be told to open long after we committed.
                // Clocks differ a little; when ours is behind by more, the operator sees it here,
                // and the roster is looked at again.
                if ring.created_at > now.saturating_add(MAX_FUTURE_SKEW_SECS) {
                    return Err(
                        self.not_yet("the ring's roster is dated ahead of this computer's clock")
                    );
                }
                // The ring's rules, on our own node's graph: the instance checked them on its
                // graph, which we do not take on its word. A miss may be gossip that has not
                // reached our node yet, so the roster is looked at again later.
                if !ring.terms.rules.is_none() {
                    for member in ring.members.iter().filter(|member| **member != own) {
                        let graph = backend
                            .graph_node(&member.to_string())
                            .await
                            .map_err(|e| RingRunError::Node(e.to_string()))?;
                        if !ring.terms.rules.met_by(graph) {
                            return Err(self.not_yet(
                                "a member's node does not meet the ring's rules in our graph yet",
                            ));
                        }
                    }
                }
                // The bond is in the terms just compared. Without the instance's node there
                // would be nothing to check its invoice against: no commit.
                if ring.terms.bond_sat > 0 && self.instance_node.is_none() {
                    return Err(RingRunError::NotOurRing(
                        "the ring asks for a bond and the instance's node is not known",
                    ));
                }
                // What our node has with its two neighbours now is not part of this ring.
                self.out_before = channel_names(backend, &next).await?;
                self.in_before = channel_names(backend, &previous).await?;
                // Our node can take a while over all this, after `now` was read.
                let asked = started.elapsed().as_secs();
                self.still_opens(&ring, now.saturating_add(asked))?;
                self.roster = Some(roster);
                self.state = RingState::Committed;
                Ok(vec![ring_wire::commit(order_id, &ring, identity)])
            }
            (RingIncoming::BondInvoice { invoice, .. }, RingState::Committed) => {
                let (ring, _) = self.checked_roster(now)?;
                if invoice.ring_id != ring.id() {
                    return Err(RingRunError::NotOurRing("another ring id"));
                }
                let Some(node) = &self.instance_node else {
                    return Err(RingRunError::NotOurRing("this ring has no bond"));
                };
                let payment_hash = check_bond_invoice(
                    &invoice.invoice,
                    node,
                    ring.terms.bond_sat,
                    ring.terms.network,
                    Some(now),
                )
                .map_err(RingRunError::Bond)?;
                match &self.bond {
                    Some(known) if known.invoice != invoice.invoice => {
                        return Err(RingRunError::OutOfOrder(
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
            (RingIncoming::Open { open, .. }, RingState::Committed) => {
                let (ring, keys) = self.checked_roster(now)?;
                open.check(&ring, &keys)?;
                self.state = RingState::Open;
                // It can only have waited on its bond, and now every bond is locked.
                self.waiting_on = None;
                Ok(Vec::new())
            }
            // Again, as the answer to a commit sent again; the first may have crossed it.
            (RingIncoming::Open { .. }, RingState::Open) => Ok(Vec::new()),
            (RingIncoming::BondInvoice { invoice, .. }, RingState::Open)
                if (self.bond.as_ref()).is_some_and(|bond| bond.invoice == invoice.invoice) =>
            {
                Ok(Vec::new())
            }
            (RingIncoming::EdgeOpened { edge, .. }, RingState::Open) => {
                let (ring, _) = self.checked_roster(now)?;
                if edge.ring_id != ring.id() {
                    return Err(RingRunError::NotOurRing("another ring id"));
                }
                let outpoint = edge.channel_point();
                if self.in_before.contains(&outpoint) {
                    return Err(RingRunError::NotOurRing(
                        "the channel existed before the ring",
                    ));
                }
                match &self.in_outpoint {
                    Some(known) if *known != outpoint => {
                        return Err(RingRunError::OutOfOrder(
                            "another channel was already reported to us",
                        ));
                    }
                    Some(_) => {}
                    // Nor is one another run of ours holds: one channel is paid for once (#124). A
                    // report alone holds nothing (the channel is held once our node confirmed
                    // it): a report the check refuses must not keep it from the run it is for.
                    None if self.held.taken_held(&outpoint) => {
                        return Err(RingRunError::NotOurRing(
                            "another run of ours holds that channel",
                        ));
                    }
                    None => self.in_outpoint = Some(outpoint),
                }
                Ok(Vec::new())
            }
            (RingIncoming::EdgeVerified { edge, .. }, RingState::Open) => {
                let (ring, _) = self.checked_roster(now)?;
                if edge.ring_id != ring.id() {
                    return Err(RingRunError::NotOurRing("another ring id"));
                }
                if self.out_outpoint.as_deref() != Some(edge.channel_point().as_str()) {
                    return Err(RingRunError::NotOurRing(
                        "that is not the channel we opened",
                    ));
                }
                self.out_confirmed = true;
                Ok(Vec::new())
            }
            (RingIncoming::Closed { closed, .. }, RingState::Committed | RingState::Open) => {
                let (ring, _) = self.checked_roster(now)?;
                closed.check(&ring)?;
                // We were never told to open, so as far as we know neither was the member before
                // us: a channel from it is not missing, and in public we say nothing.
                if self.state == RingState::Committed {
                    self.outcome_sent = true;
                }
                self.state = if closed.is_complete(&ring) {
                    RingState::Success
                } else {
                    RingState::Partial
                };
                let own = self.seat.node_key()?;
                self.owed = ring
                    .position(&own)
                    .is_some_and(|position| closed.owed_a_bond(&ring, position));
                self.closed_at = Some(now);
                self.verified = closed.verified;
                self.slashed = closed.slashed;
                Ok(Vec::new())
            }
            // Again, as the answer to a repeat of ours that crossed the first. What the first one
            // said stands.
            (RingIncoming::Closed { .. }, RingState::Success | RingState::Partial) => {
                Ok(Vec::new())
            }
            // The roster never reached us, or was not one we could commit to.
            (RingIncoming::Closed { .. }, RingState::Seated) => {
                self.leave();
                Ok(Vec::new())
            }
            // In a ring with a bond, the instance cancels after the commits when a bond was not
            // paid in time. Nothing was opened: no member is told to open before every bond is
            // locked.
            (RingIncoming::Canceled { .. }, RingState::Committed) if self.terms.bond_sat > 0 => {
                self.leave();
                Ok(Vec::new())
            }
            (
                RingIncoming::Canceled { .. },
                RingState::Offering | RingState::Joining | RingState::Seated,
            ) => {
                self.leave();
                Ok(Vec::new())
            }
            _ => Err(RingRunError::OutOfOrder(
                "the message does not fit this ring",
            )),
        }
    }

    /// Pays our bond, once: only an invoice that passed [`check_bond_invoice`] is ever stored,
    /// and our node is asked first whether a payment for it is already out
    /// ([`super::bond::pay_bond`]).
    async fn pay_bond(&mut self, backend: &dyn LightningBackend) -> Result<(), RingRunError> {
        let Some(bond) = &mut self.bond else {
            return Ok(());
        };
        let paid = super::bond::pay_bond(backend, bond, self.terms.bond_sat).await;
        self.waiting_on = super::bond::waits_on(&paid);
        paid?;
        Ok(())
    }

    /// Claims the bond we are owed: an invoice on our own node for exactly the payout, sent to
    /// the instance, and watched on our node. An invoice that expired unpaid is replaced.
    async fn claim_bond(
        &mut self,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Message>, RingRunError> {
        if !self.owed {
            return Ok(Vec::new());
        }
        let (Some(order_id), Some(roster), Some(closed_at)) =
            (self.order_id, self.roster.clone(), self.closed_at)
        else {
            return Ok(Vec::new());
        };
        if self.claim.as_ref().is_some_and(|claim| claim.paid) {
            return Ok(Vec::new());
        }
        // A claim set aside on a refusal that the instance paid all the same: we are paid, as if
        // it were the current one. One our node gives no answer about does not hold up the
        // current claim, or the next: it is reported when there is nothing to send.
        let nothing = match paid_after_refusal(backend, &mut self.set_aside_claims).await {
            Ok(Some(claim)) => {
                self.claim = Some(claim);
                self.set_aside_claims.clear();
                self.waiting_on = None;
                return Ok(Vec::new());
            }
            Ok(None) => Ok(Vec::new()),
            Err(e) => Err(RingRunError::from(e)),
        };
        if let Some(claim) = self.claim.clone() {
            // A plain invoice on our node: asked as one, which every backend can answer. It ends
            // when the node says so; `expires_at` was counted from before the node made it.
            match backend.invoice_state(&claim.invoice).await? {
                InvoiceStatus::Paid => {
                    self.claim = Some(BondClaim {
                        paid: true,
                        ..claim
                    });
                    // The instance pays a bond once.
                    self.set_aside_claims.clear();
                    self.waiting_on = None;
                    return Ok(Vec::new());
                }
                InvoiceStatus::Expired | InvoiceStatus::Unknown => self.claim = None,
                InvoiceStatus::Unpaid => {}
            }
            return nothing;
        }
        if now >= closed_at.saturating_add(BOND_CLAIM_WINDOW_SECS) {
            // No new claim. One set aside may still be paid, until it expires.
            if self.set_aside_claims.is_empty() {
                self.owed = false;
                self.waiting_on = Some("the time to claim the bond has passed".into());
            }
            return nothing;
        }
        // With as many claims set aside as we watch, the next waits until one of them expires.
        if now < self.claim_not_before || self.set_aside_claims.len() >= MAX_SET_ASIDE_CLAIMS {
            return nothing;
        }
        let ring = roster.validate()?;
        let amount_msat = payout_sat(ring.terms.bond_sat).saturating_mul(1_000);
        let invoice = backend
            .add_invoice(amount_msat, CLAIM_INVOICE_EXPIRY_SECS, "bipnip ring bond")
            .await?;
        let payment_hash = payment_hash_of(&invoice).map_err(RingRunError::Bond)?;
        // The instance names it in a refusal. From the payment hash, so each claim has its own;
        // 52 bits, which any JSON reader keeps exactly.
        let request_id = u64::from_str_radix(&payment_hash[..13], 16).ok();
        self.claim = Some(BondClaim {
            invoice: invoice.clone(),
            payment_hash,
            expires_at: now.saturating_add(u64::from(CLAIM_INVOICE_EXPIRY_SECS)),
            paid: false,
            request_id,
        });
        self.waiting_on = Some("the instance has not paid the bond we are owed yet".into());
        Ok(vec![ring_wire::bond_claim(
            order_id, &ring, &invoice, request_id,
        )])
    }

    /// [`Self::step`] for a test that keeps nothing.
    #[cfg(test)]
    pub(crate) async fn tick(
        &mut self,
        backend: &dyn LightningBackend,
        now: u64,
    ) -> Result<Vec<Message>, RingRunError> {
        self.step(backend, now, &|_| Ok(())).await
    }

    /// Looks at our node, at `now`. After our commit, in a ring with a bond: pays the bond
    /// invoice that passed our checks. While the ring is open and its window has not ended:
    /// opens our channel to the next member once and reports it; and confirms the channel
    /// reported to us once our node shows it as the ring describes. After a ring that ended
    /// with a bond owed to us: claims it.
    ///
    /// `keep` puts the run on disk. The caller does that too with what a step gives back; a step
    /// calls it where the run must be there before the node is asked, or after an answer that
    /// ends the step as an error.
    pub async fn step(
        &mut self,
        backend: &dyn LightningBackend,
        now: u64,
        keep: &Keep<'_, RingRun>,
    ) -> Result<Vec<Message>, RingRunError> {
        let started = std::time::Instant::now();
        if let Some(last) = self.last_look.replace(now) {
            self.look_gap = now.saturating_sub(last);
        }
        // Only an open ring looks for the channel of an open of its own (#124).
        if self.state != RingState::Open {
            self.open_under_way = None;
        }
        // In a ring that is over too: the instance can end it before a look has found the channel.
        self.note_opened_id(backend).await;
        match self.state {
            RingState::Committed => {
                self.pay_bond(backend).await?;
                return Ok(Vec::new());
            }
            RingState::Partial => return self.claim_bond(backend, now).await,
            RingState::Open => {}
            _ => return Ok(Vec::new()),
        }
        let (Some(order_id), Some(roster)) = (self.order_id, self.roster.clone()) else {
            return Ok(Vec::new());
        };
        let ring = roster.validate()?;
        let own = self.seat.node_key()?;
        let (Some(next), Some(previous)) = (ring.opens_to(&own), ring.receives_from(&own)) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();

        if self.out_outpoint.is_none() && now < ring.window_ends_at() {
            let capacity = ring.terms.capacity_sat;
            // The wait (below) counts from the first look, even one whose node did not answer.
            let seen_open = *self.open_seen_at.get_or_insert(now);
            let next_node = next.to_string();
            let may_open = may_still_open(self.open_asked_at, backend, &next_node, now).await;
            let (channels, already, other_opening) =
                self.own_channel(backend, &next_node, capacity).await?;
            // In a ring of two, the next member is also the previous one, and both opening at once
            // can cross: Core Lightning refuses the other's open, drops the connection, and with it
            // its own open that the other node had already signed and keeps pending (#116). The
            // member whose node key sorts first opens at once; the other waits until its node
            // shows that channel (pending counts), or for a short while at most.
            // It waits only while its next look still comes in the first half of the window: one
            // poll away, or as far as its last two looks were apart, if more.
            let wait = RING_OF_TWO_WAIT_SECS.min(ring.terms.open_window_secs / 10);
            let next_look = now.saturating_add(self.poll_secs.max(self.look_gap));
            let waits = next == previous
                && own.serialize() > next.serialize()
                && now < seen_open.saturating_add(wait)
                && next_look < half_over(&ring);
            let first_shown = channels.iter().any(|channel| {
                !channel.local_initiator
                    && channel.capacity_sat == capacity
                    && !held::is_among(&self.in_before, channel)
            });
            let holds = already.is_none() && waits && !first_shown;
            // Kept through a look that fails; once a look shows the wait is over, anything after
            // it may say what else holds us.
            if !holds && self.waiting_on.as_deref() == Some(OTHER_OPENS_FIRST) {
                self.waiting_on = None;
            }
            let ours = match already {
                Some(channel) => Some((channel.funding_outpoint, channel.channel_id)),
                // Nor do we open beside another run's open to the same node (#124).
                None if holds || other_opening || self.held.opening_to(&next_node) => None,
                // Nor again right after a refusal (#140). The look above comes first all the
                // same: an open that came back as an error may have funded the channel.
                None if self.open_wait.is_some_and(|(until, _)| now < until) => None,
                // Nor while our node may still open the one it was asked for (#154).
                None if may_open => None,
                None => {
                    let address = ring
                        .position(&next)
                        .and_then(|position| roster.seats.get(position))
                        .and_then(|seat| seat.node_address.clone());
                    self.open_asked_at = Some(now);
                    if let Err(e) = keep(self) {
                        // Nothing was asked.
                        self.open_asked_at = None;
                        return Err(RingRunError::Store(e));
                    }
                    // Kept until the next look if the open comes back as an error: it may have
                    // funded the channel all the same (an answer lost) (#124).
                    self.open_under_way = Some(self.held.opening(&next_node));
                    let opened = match backend
                        .open_channel(&OpenRequest {
                            remote_pubkey: next_node.clone(),
                            remote_addr: address,
                            capacity_sat: capacity,
                            announce: ring.terms.announce,
                            feerate_sat_vb: self.feerate_sat_vb,
                        })
                        .await
                    {
                        Ok(opened) => opened,
                        Err(e) => {
                            // The wait counts from the refusal: the look before the open and the
                            // open itself can take a while after `now` was read.
                            let failed_at = now.saturating_add(started.elapsed().as_secs());
                            let failed = self.open_wait.map_or(0, |(_, n)| n).saturating_add(1);
                            let wait = open_retry_secs(failed, ring.terms.open_window_secs);
                            self.open_wait = Some((failed_at.saturating_add(wait), failed));
                            if matches!(e, BackendError::MayOpen(_)) {
                                self.open_asked_at = Some(failed_at);
                                // Not saved, the time from before the open is on disk still. The
                                // step ends with what the node said: `link` saves the run again,
                                // and tells of both if it cannot.
                                let _ = keep(self);
                            } else {
                                self.open_asked_at = None;
                                keep(self).map_err(RingRunError::Store)?;
                            }
                            return Err(e.into());
                        }
                    };
                    // Held before the open counts as over, with nothing between.
                    self.held.hold_opened(&opened);
                    self.open_under_way = None;
                    Some((opened, None))
                }
            };
            match ours {
                Some((outpoint, id)) => {
                    self.open_asked_at = None;
                    self.out_outpoint = Some(outpoint.clone());
                    self.out_channel_id = id;
                    // An open is answered with the outpoint alone.
                    self.note_opened_id(backend).await;
                    out.push(ring_wire::edge_opened(order_id, &ring, &outpoint)?);
                }
                None if holds => self.waiting_on = Some(OTHER_OPENS_FIRST.to_string()),
                None => {}
            }
        } else {
            // The window is over, or the channel opened: no look for it comes any more, and an
            // open of ours not settled yet holds nothing back (#124), and is not asked for again.
            self.open_under_way = None;
            if self.open_asked_at.take().is_some() {
                // On disk now: a look further down that fails ends the step unsaved.
                keep(self).map_err(RingRunError::Store)?;
            }
            if self.waiting_on.as_deref() == Some(OTHER_OPENS_FIRST) {
                // Nor does the wait.
                self.waiting_on = None;
            }
        }

        // Until the next member has verified the channel we opened to it: its node may drop the
        // connection to set the channel up again, and only we know where to dial (#92).
        if let (Some(outpoint), false) = (self.out_outpoint.clone(), self.out_confirmed) {
            let address = ring
                .position(&next)
                .and_then(|position| roster.seats.get(position))
                .and_then(|seat| seat.node_address.clone());
            self.dial
                .keep(
                    backend,
                    &next.to_string(),
                    address.as_deref(),
                    &outpoint,
                    now,
                )
                .await;
        }

        if let (Some(outpoint), false) = (self.in_outpoint.clone(), self.in_confirmed) {
            let channels = match backend.channels_with(&previous.to_string()).await {
                Ok(channels) => channels,
                // The report of the channel we opened in this look goes out all the same. The next
                // look asks again, and tells the owner if the node still does not answer.
                Err(_) if !out.is_empty() => return Ok(out),
                Err(e) => return Err(e.into()),
            };
            let reported = channels.iter().find(|c| c.funding_outpoint == outpoint);
            let problem = match reported {
                None => Some("our node has no channel at that outpoint"),
                Some(c) if c.local_initiator => Some("our node opened that channel"),
                // At another outpoint, before a splice moved it.
                Some(c) if held::is_among(&self.in_before, c) => {
                    Some("the channel existed before the ring")
                }
                Some(c) if c.capacity_sat != ring.terms.capacity_sat => {
                    Some("its capacity is not the ring's")
                }
                Some(c) if c.announced != ring.terms.announce => {
                    Some("its announce flag is not the ring's")
                }
                Some(c) if c.confirmations == 0 => Some("it is not confirmed yet"),
                Some(c) if !c.active => Some(NOT_ACTIVE),
                // Another run of ours confirmed the same channel first (#124).
                Some(c) if c.names().any(|name| self.held.taken_held(name)) => {
                    Some("another run of ours holds that channel")
                }
                Some(_) => None,
            };
            match problem {
                None => {
                    self.stall.clear();
                    self.in_channel_id = reported.and_then(|c| c.channel_id.clone());
                    self.in_confirmed = true;
                    // Held with the confirmation, with nothing between the check above and here.
                    self.hold_in(&self.held);
                    self.hold(None);
                    out.push(ring_wire::edge_verified(order_id, &ring, &outpoint)?);
                }
                // Everything else holds: our node may need a new connection to the previous
                // member's to set the channel up (#92).
                Some(NOT_ACTIVE) => {
                    let why = self.stall.nudge(backend, &previous.to_string(), now).await;
                    self.hold(Some(why));
                }
                Some(why) => {
                    self.stall.clear();
                    self.hold(Some(why.to_string()));
                }
            }
        }
        Ok(out)
    }

    /// Notes the id of the channel we opened, if there is one and its id is not known yet, and holds
    /// the channel by it too. The channel can be spliced once it is confirmed, and another ring's
    /// run would take it for its own then if it were held by its first outpoint alone (#124). A
    /// node that fails, or does not show the channel, is asked again at the next look.
    async fn note_opened_id(&mut self, backend: &dyn LightningBackend) {
        if self.out_outpoint.is_none() || self.out_channel_id.is_some() || self.out_has_no_id {
            return;
        }
        let Some(next) = self.next_node() else {
            return;
        };
        let Ok(channels) = backend.channels_with(&next).await else {
            return;
        };
        let mut channels = channels.into_iter();
        let ours = channels.find(|c| Some(&c.funding_outpoint) == self.out_outpoint.as_ref());
        if let Some(channel) = ours {
            self.out_has_no_id = channel.channel_id.is_none();
            self.out_channel_id = channel.channel_id;
            self.hold_in(&self.held);
        }
    }

    /// Looks at our node's channels with the next member, for one this run opened that it has
    /// not recorded: an open that stopped before it was saved, or whose answer was lost. Returns
    /// those channels, the one found (held as this run's), and whether another run's open to the
    /// node is under way, in which case nothing is taken. Unless one is, the look settles an open
    /// of ours not settled yet (#124).
    async fn own_channel(
        &mut self,
        backend: &dyn LightningBackend,
        next_node: &str,
        capacity: u64,
    ) -> Result<(Vec<ChannelView>, Option<ChannelView>, bool), RingRunError> {
        let channels = backend.channels_with(next_node).await?;
        // While another run's open to the same node is under way, a channel of ours to it that
        // no run holds yet may be that open's, and the node may refuse an open beside it:
        // this run neither takes a channel nor opens one until it is over (#124). Read once
        // the node has answered: an open that ended meanwhile holds its channel.
        let other_opening = self
            .held
            .opening_before(next_node, self.open_under_way.as_ref());
        // A run that stopped after opening and before it was saved finds its channel here; a
        // channel another run holds is never its own (#124).
        let already = channels.iter().find(|channel| {
            !other_opening
                && channel.local_initiator
                && channel.capacity_sat == capacity
                && !held::is_among(&self.out_before, channel)
                && !channel.names().any(|name| self.held.opened_held(name))
        });
        // This look settles an open of ours not settled yet: the channel it gave, if any, is
        // `already`, held before the open stops counting as under way.
        if !other_opening {
            if let Some(channel) = already {
                channel.names().for_each(|name| self.held.hold_opened(name));
            }
            self.open_under_way = None;
        }
        let already = already.cloned();
        Ok((channels, already, other_opening))
    }

    /// Says what holds the edge reported to us, unless we still wait to open our own channel:
    /// that holds the ring first, and the edge is checked again at the next look (#116).
    fn hold(&mut self, why: Option<String>) {
        if self.waiting_on.as_deref() != Some(OTHER_OPENS_FIRST) {
            self.waiting_on = why;
        }
    }

    /// While the ring is still filling: withdraws it if we created it, or gives our slot back. A
    /// member that committed stays in for as long as the window is open: the others count on its
    /// channel. After that this ends the run without waiting longer to hear how the ring ended,
    /// and gives up a bond that may be owed to us; there is nothing to tell the instance.
    pub fn cancel(&mut self, request_id: u64, now: u64) -> Result<Vec<Message>, RingRunError> {
        match (self.state, self.order_id) {
            (RingState::Seated, Some(order_id)) => {
                self.leave();
                Ok(vec![ring_wire::cancel(order_id, request_id)])
            }
            (RingState::Committed | RingState::Open, _) => {
                if self.window_ends_at().is_some_and(|at| now < at) {
                    return Err(RingRunError::OutOfOrder(
                        "we committed to this ring: its run can be ended once its window is over",
                    ));
                }
                self.end_unheard(now);
                Ok(Vec::new())
            }
            _ => Err(RingRunError::OutOfOrder("nothing to cancel at this point")),
        }
    }

    /// What a [`cancel`](Self::cancel) made now would change, as it is.
    pub fn before_cancel(&self) -> BeforeCancel {
        BeforeCancel {
            state: self.state,
            closed_at: self.closed_at,
            outcome_sent: self.outcome_sent,
            waiting_on: self.waiting_on.clone(),
            unsent: self.unsent.clone(),
        }
    }

    /// Puts back what was there before a [`cancel`](Self::cancel) that could not be saved, so that
    /// it can be asked for again and nothing we owe or wait for is lost.
    pub fn cancel_not_saved(&mut self, before: BeforeCancel) {
        self.state = before.state;
        self.closed_at = before.closed_at;
        self.outcome_sent = before.outcome_sent;
        self.waiting_on = before.waiting_on;
        self.unsent = before.unsent;
    }
}
