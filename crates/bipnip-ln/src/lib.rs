//! Lightning backends behind one trait (`docs/decisions/0006-lightning-backend.md`).
//!
//! [`LightningBackend`] widens Mostro's `EscrowBackend` (hold invoices with the instance's own
//! preimage) with what bipnip's liquidity trades need: hold invoices **on a hash someone else
//! chose** (the lease buyer keeps the preimage), channel opens and inspection, graph lookups,
//! and the node's `signmessage` for node ↔ Nostr key bindings. The LND implementation is `lnd::LndBackend`
//! (feature `lnd`; building it needs `protoc`); the LDK one is `ldk::LdkBackend` (feature `ldk`, an
//! LDK Server over gRPC, with the limits its module states); the Core Lightning one is
//! `cln::ClnBackend` (feature `cln`, lightningd's JSON-RPC socket with the `hold` plugin).
//!
//! Keys and identifiers cross this boundary as hex strings, so the trait does not tie callers to
//! one secp256k1 version (rust-bitcoin 0.32 and rust-nostr 0.45 carry two).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;

#[cfg(feature = "cln")]
pub mod cln;
pub mod hexutil;
#[cfg(feature = "ldk")]
pub mod ldk;
#[cfg(feature = "lnd")]
pub mod lnd;
#[cfg(any(feature = "cln", feature = "ldk", feature = "lnd"))]
mod secret;

/// Why a backend call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendError {
    /// The node is unreachable or the transport failed; the call may be retried.
    Unavailable(String),
    /// The node refused the request (bad arguments, insufficient funds, unknown peer…).
    Rejected(String),
    /// The node was given the payment and cannot tell yet whether it goes out: it may, or it may
    /// come to nothing. Asked again later, it can.
    Undecided(String),
    /// This backend cannot do this at all (for example, hold invoices on CLN without the plugin).
    Unsupported(&'static str),
    /// Only from [`LightningBackend::open_channel`]: the node was asked for the channel, and what
    /// came of it is not known. It may have opened it, or still do so, until
    /// [`LightningBackend::may_still_open`] says no. Asked again before that, it may open two
    /// (#154).
    MayOpen(String),
}

impl std::fmt::Display for BackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BackendError::Unavailable(e) => write!(f, "lightning node unavailable: {e}"),
            BackendError::Rejected(e) => write!(f, "lightning node rejected the request: {e}"),
            BackendError::Undecided(e) => write!(f, "lightning node cannot tell yet: {e}"),
            BackendError::Unsupported(what) => write!(f, "not supported by this backend: {what}"),
            BackendError::MayOpen(e) => {
                write!(
                    f,
                    "the lightning node may have opened the channel, or still open it: {e}"
                )
            }
        }
    }
}

impl std::error::Error for BackendError {}

impl BackendError {
    /// The same error from a dial that followed a dropped connection, saying the drop happened:
    /// otherwise it reads as if the connection were still up (CodeRabbit on #96).
    pub fn after_drop(self) -> Self {
        let after = |m: String| {
            format!("the connection to the peer was dropped, but dialing it again failed: {m}")
        };
        match self {
            BackendError::Unavailable(m) => BackendError::Unavailable(after(m)),
            BackendError::Rejected(m) => BackendError::Rejected(after(m)),
            other => other,
        }
    }

    /// The same error from a node that had been asked to open a channel: without an answer, that
    /// may still happen.
    pub fn after_open(self) -> Self {
        match self {
            BackendError::Unavailable(m) => BackendError::MayOpen(m),
            other => other,
        }
    }
}

/// The node's own identity and chain view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    /// Identity key, 66 lower-case hex (compressed).
    pub node_pubkey: String,
    /// `bitcoin`, `testnet`, `testnet4`, `signet` or `regtest`.
    pub network: String,
    /// Best block height the node has seen.
    pub block_height: u32,
    /// True when the node considers itself synced to chain and graph.
    pub synced: bool,
}

/// A hold invoice's state, as the node reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldState {
    /// Created, not paid.
    Open,
    /// An HTLC set is locked in and waits for settle or cancel.
    Accepted,
    /// Settled with the preimage.
    Settled,
    /// Cancelled, or expired; the payer is refunded.
    Canceled,
}

/// An outgoing payment's state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaymentState {
    /// HTLCs are out and unresolved (for a hold invoice: locked at the payee).
    InFlight,
    /// Paid; the payee revealed the preimage (64 lower-case hex).
    Succeeded {
        /// The payment preimage.
        preimage: String,
    },
    /// Failed or cancelled; the funds are back.
    Failed {
        /// The node's reason, for logs.
        reason: String,
    },
}

/// A plain invoice's state, as the node that made it reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvoiceStatus {
    /// Not paid, and still payable.
    Unpaid,
    /// Paid.
    Paid,
    /// No longer payable: it expired unpaid, or was cancelled.
    Expired,
    /// No longer payable and no longer on the node, which may have deleted it after it was paid.
    Unknown,
}

/// Who closed a channel, as the local node knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closer {
    /// The local node.
    Local,
    /// The peer.
    Remote,
    /// The node does not say.
    Unknown,
}

/// A channel that is closing or closed, as the local node knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedChannel {
    /// Who closed it.
    pub closer: Closer,
    /// Height of the block that confirmed the close, when the node gives it (not while the close
    /// is still pending).
    pub close_height: Option<u32>,
    /// True while the close is not final on the node and the node gives its height once it is
    /// (LND, from the close's third confirmation): a later look can tell when it closed.
    pub settling: bool,
}

/// Parameters for a hold invoice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldInvoiceRequest {
    /// 32-byte payment hash, 64 lower-case hex.
    pub payment_hash: String,
    /// Amount in millisatoshi.
    pub amount_msat: u64,
    /// Seconds until the invoice expires unpaid.
    pub expiry_secs: u32,
    /// `min_final_cltv_expiry_delta`, bounding how long an accepted HTLC can be held.
    pub cltv_delta: u32,
    /// Invoice description (shown to the payer; no secrets).
    pub description: String,
}

/// A channel as the local node sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelView {
    /// Remote node's identity key, 66 lower-case hex.
    pub remote_pubkey: String,
    /// Funding outpoint `txid:vout`. A splice moves the channel to another one.
    pub funding_outpoint: String,
    /// The id that the channel keeps for as long as it is open, through every splice, if the node
    /// gives one. LND gives none, and does not splice.
    pub channel_id: Option<String>,
    /// Capacity in satoshi.
    pub capacity_sat: u64,
    /// True when the local node opened (funded) the channel.
    pub local_initiator: bool,
    /// True when the channel is announced to the network.
    pub announced: bool,
    /// Confirmations of the funding transaction (0 while pending).
    pub confirmations: u32,
    /// True when the channel is open and usable.
    pub active: bool,
    /// The channel's commitment type, as the node reports it.
    pub channel_type: ChannelType,
}

impl ChannelView {
    /// What tells this channel from others: its funding outpoint, and the id that it keeps when a
    /// splice moves it to another one. Whoever notes a channel, to know it again later, notes both.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.funding_outpoint.as_str()).chain(self.channel_id.as_deref())
    }
}

/// A channel's commitment type. A lease offer can name only [`ChannelType::Anchors`] or
/// [`ChannelType::Taproot`]; every other type is told by its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelType {
    /// Anchor outputs with zero-fee HTLC transactions (`option_anchors_zero_fee_htlc_tx`; LND's
    /// `ANCHORS`).
    Anchors,
    /// Simple taproot channels (`option_simple_taproot`; LND's `SIMPLE_TAPROOT`).
    Taproot,
    /// Any other type: `legacy`, `static_remotekey`, `anchor_outputs` (anchors with fees on the
    /// HTLC transactions), or LND's `script_enforced_lease` and `taproot_overlay`.
    Other(&'static str),
    /// The node does not report the type, or has not settled it yet.
    Unknown,
}

impl ChannelType {
    /// The type a negotiated `channel_type` names by its BOLT 9 feature bits, of either parity.
    /// No bits is a legacy channel.
    pub fn from_feature_bits(bits: impl IntoIterator<Item = u32>) -> Self {
        let even: Vec<u32> = bits.into_iter().map(|bit| bit & !1).collect();
        let has = |bit: u32| even.contains(&bit);
        // 80 is the taproot channels draft's bit, 180 the staging bit LND signals.
        if has(80) || has(180) {
            Self::Taproot
        } else if has(22) {
            Self::Anchors
        } else if has(20) {
            Self::Other("anchor_outputs")
        } else if has(12) {
            Self::Other("static_remotekey")
        } else {
            Self::Other("legacy")
        }
    }
}

impl std::fmt::Display for ChannelType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Anchors => "anchors",
            Self::Taproot => "taproot",
            Self::Other(name) => name,
            Self::Unknown => "not reported",
        })
    }
}

/// A public channel of some node, as the local node's graph knows it. This is what the rest of
/// the network can see too, which is why an instance may judge by it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphChannel {
    /// The node at the other end, 66 lower-case hex.
    pub peer: String,
    /// Capacity in satoshi.
    pub capacity_sat: u64,
    /// Funding outpoint `txid:vout`.
    pub funding_outpoint: String,
}

/// A request to open a channel from the node's own wallet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenRequest {
    /// Remote node's identity key, 66 lower-case hex.
    pub remote_pubkey: String,
    /// `host:port` to connect to first, if not already connected.
    pub remote_addr: Option<String>,
    /// Channel capacity in satoshi.
    pub capacity_sat: u64,
    /// Announce the channel to the network.
    pub announce: bool,
    /// Fee rate for the funding transaction, sat/vbyte.
    pub feerate_sat_vb: u64,
}

/// Everything bipnip asks of a Lightning node (`docs/decisions/0006-lightning-backend.md`).
#[async_trait]
pub trait LightningBackend: Send + Sync {
    /// Identity, network and sync state.
    async fn node_info(&self) -> Result<NodeInfo, BackendError>;

    /// The node's `signmessage` over `msg`: zbase32 of `31 + recid ‖ compact sig` over
    /// `sha256d("Lightning Signed Message:" ‖ msg)` (Eclair-style hex is converted by the caller).
    async fn sign_message(&self, msg: &[u8]) -> Result<String, BackendError>;

    /// A hold invoice on a payment hash the caller chose (the preimage stays with whoever made
    /// the hash). Returns the BOLT 11 invoice.
    async fn add_hold_invoice(&self, req: &HoldInvoiceRequest) -> Result<String, BackendError>;

    /// The longest lock time (`min_final_cltv_expiry_delta`, in blocks) this node can give a
    /// hold invoice, when it cannot give whatever is asked: `None` for a node that can. A
    /// caller asks for no more than this; [`LightningBackend::add_hold_invoice`] refuses a
    /// request the node cannot honour rather than shorten it.
    fn max_hold_cltv_delta(&self) -> Option<u32> {
        None
    }

    /// Why no channel may be opened to `remote_pubkey`, when the agent's operator named the nodes
    /// it opens to and this is none of them. Asked before a promise that needs such a channel;
    /// [`LightningBackend::open_channel`] refuses it all the same. A node keeps no such list: the
    /// agent answers for it, where it holds a run to its limits.
    fn refuses_peer(&self, remote_pubkey: &str) -> Option<String> {
        let _ = remote_pubkey;
        None
    }

    /// Current state of the hold invoice for `payment_hash`. Implementations re-subscribe after
    /// a node restart instead of losing the invoice (Mostro issue #1078).
    async fn hold_invoice_state(&self, payment_hash: &str) -> Result<HoldState, BackendError>;

    /// Settles an accepted hold invoice with its 32-byte preimage (64 lower-case hex).
    async fn settle_hold_invoice(&self, preimage: &str) -> Result<(), BackendError>;

    /// Cancels a hold invoice, refunding the payer.
    async fn cancel_hold_invoice(&self, payment_hash: &str) -> Result<(), BackendError>;

    /// The block height at which the earliest HTLC locked in for the hold invoice on
    /// `payment_hash` expires, while the invoice is accepted; `None` when nothing is locked in,
    /// or for a node that cannot tell. A payee that holds an HTLC to this height makes the hop
    /// before it go on chain to take it back (bipnip #67).
    async fn hold_htlc_expiry(&self, payment_hash: &str) -> Result<Option<u32>, BackendError> {
        let _ = payment_hash;
        Ok(None)
    }

    /// Starts paying a BOLT 11 invoice and waits up to `wait_secs` for it to finish. A payment to a
    /// hold invoice stays [`PaymentState::InFlight`] until the payee settles or cancels, so callers
    /// follow it with [`LightningBackend::payment_state`]. Returning `InFlight` never cancels the
    /// payment. LND and LDK Server also say so while they still look for a route. Core Lightning has
    /// no record of the payment then: that is an error ([`BackendError::Undecided`]), here and in the
    /// lookups, as the payment may still go out.
    ///
    /// Paying an invoice again is safe and is not an error: while its payment is still under
    /// way, or once it has succeeded, no second payment is started and the answer is where that
    /// payment stands. Only a payment that failed is tried anew. A backend whose node refuses
    /// the repeat with an error of its own turns that error into this answer.
    async fn pay_invoice(
        &self,
        bolt11: &str,
        max_fee_msat: u64,
        wait_secs: u32,
    ) -> Result<PaymentState, BackendError>;

    /// Current state of an outgoing payment, by its payment hash (64 lower-case hex).
    async fn payment_state(&self, payment_hash: &str) -> Result<PaymentState, BackendError>;

    /// Where the outgoing payment for `payment_hash` stands, or `None` when the node says it
    /// has no payment for that hash at all. Unlike [`LightningBackend::payment_state`], "no
    /// such payment" is an answer here, given only when the node says so plainly; anything
    /// short of that is an error. A caller deciding whether money already left (for example,
    /// before paying a second invoice for the same debt) relies on that.
    async fn payment_lookup(
        &self,
        payment_hash: &str,
    ) -> Result<Option<PaymentState>, BackendError>;

    /// A plain BOLT 11 invoice for `amount_msat` (the node picks the preimage).
    async fn add_invoice(
        &self,
        amount_msat: u64,
        expiry_secs: u32,
        description: &str,
    ) -> Result<String, BackendError>;

    /// The state of a plain invoice this node made with [`LightningBackend::add_invoice`],
    /// given as the BOLT 11 text. Not for hold invoices, which have
    /// [`LightningBackend::hold_invoice_state`].
    async fn invoice_state(&self, bolt11: &str) -> Result<InvoiceStatus, BackendError>;

    /// Connects to a peer.
    async fn connect(&self, remote_pubkey: &str, remote_addr: &str) -> Result<(), BackendError>;

    /// Drops the connection to a peer the node has a channel with, and connects again where the
    /// node made the connection. Where the peer made it, the peer's side must dial again: its
    /// node may, its agent does (it knows the address it dialed). Both sides then set their
    /// channels up afresh: the way out for a channel two nodes stopped moving on, confirmed but
    /// never active (#92). Every channel with the peer stops for that moment, so a backend does
    /// it at most once every [`RECONNECT_GAP`] for one peer, whichever run asks ([`ReconnectGap`]),
    /// and refuses an ask sooner. A dial after this reconnect's drop that fails says the drop
    /// happened ([`BackendError::after_drop`]), and the next reconnect dials that peer again. A peer the
    /// node is not connected to is never dropped: a drop could cancel the node's own dialing.
    /// A backend without it answers `Unsupported`.
    async fn reconnect(&self, remote_pubkey: &str) -> Result<(), BackendError> {
        let _ = remote_pubkey;
        Err(BackendError::Unsupported("reconnecting a peer"))
    }

    /// Opens a channel from the node's own wallet; returns the funding outpoint once broadcast.
    /// [`BackendError::MayOpen`] when the node was asked and did not say what came of it; after any
    /// other error it opens nothing more, and lists what it may have opened by then.
    async fn open_channel(&self, req: &OpenRequest) -> Result<String, BackendError>;

    /// Whether the node may still go through with an open to `remote_pubkey` that it was asked for
    /// `ago` ago, if nobody heard what came of it ([`BackendError::MayOpen`], or a caller that
    /// stopped). While it may, a caller asks for no other channel in its place. To be asked before
    /// a look at [`LightningBackend::channels_with`]: an open that is over by now and funded the
    /// channel is on that list. A backend that wraps another passes this on; one that cannot tell
    /// keeps this answer.
    async fn may_still_open(
        &self,
        remote_pubkey: &str,
        ago: Duration,
    ) -> Result<bool, BackendError> {
        let _ = (remote_pubkey, ago);
        Ok(true)
    }

    /// Pending and open channels with `remote_pubkey`. A channel that is closing is not here,
    /// once the node knows it is ([`LightningBackend::close_lag_blocks`]).
    async fn channels_with(&self, remote_pubkey: &str) -> Result<Vec<ChannelView>, BackendError>;

    /// For how many blocks after a close of a channel confirmed the node may still list that
    /// channel as open in [`LightningBackend::channels_with`]. A channel the node lists is known
    /// to have been open only this many blocks below its tip. LND notices a close by its peer at
    /// the close's third confirmation (`itest/ln/lnd-reorg-watch.sh`): 2. Every backend states
    /// its own, wrappers pass on the one they wrap.
    fn close_lag_blocks(&self) -> u32;

    /// The channel with `remote_pubkey` funded at `funding_outpoint` (`txid:vout`), if the node
    /// knows it as closing or closed; `None` when it does not (the channel may still be open,
    /// or the node never had it).
    async fn closed_channel(
        &self,
        remote_pubkey: &str,
        funding_outpoint: &str,
    ) -> Result<Option<ClosedChannel>, BackendError>;

    /// What the node's graph knows about another node: number of public channels and their
    /// total capacity in satoshi, or `None` if the node is not in the graph.
    async fn graph_node(&self, node_pubkey: &str) -> Result<Option<(u32, u64)>, BackendError>;

    /// The public channels the node's graph knows for another node; empty if that node is not
    /// in the graph. A channel appears here only once it is announced, which takes some
    /// confirmations and gossip, so "not here yet" is not "never opened".
    async fn graph_channels(&self, node_pubkey: &str) -> Result<Vec<GraphChannel>, BackendError>;
}

/// How often a backend drops its connection to one peer, at most (#92).
pub const RECONNECT_GAP: Duration = Duration::from_secs(600);

/// When a backend last dropped its connection to each peer. Every run that waits on a peer asks
/// through the same backend, so two of them cannot drop the peer twice in a row, and the second
/// undo what the first set going. Shared by a backend's clones; kept in memory only.
#[derive(Debug, Clone, Default)]
pub struct ReconnectGap {
    last: Arc<Mutex<HashMap<String, Instant>>>,
}

impl ReconnectGap {
    /// Takes `peer`'s turn at `now`, or says when the last one was.
    pub fn take(&self, peer: &str, now: Instant) -> Result<(), BackendError> {
        let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = last.get(peer) {
            let since = now.saturating_duration_since(*at);
            if since < RECONNECT_GAP {
                return Err(BackendError::Rejected(format!(
                    "it did so {} s ago, and does at most every {} s",
                    since.as_secs(),
                    RECONNECT_GAP.as_secs()
                )));
            }
        }
        last.insert(peer.to_string(), now);
        Ok(())
    }
}

/// The address a backend dials a peer at after dropping it, kept until a dial is accepted.
/// Dropping a peer makes the node forget the address it dialed it on (LND its persistent
/// request, LDK Server its stored peer), and the node keeps one again only once a dial is
/// accepted: a dial that failed, or never started while the old connection was still closing,
/// would otherwise lose the only copy, and nothing would dial the peer again (CodeRabbit on #96).
/// Shared by a backend's clones; kept in memory only.
#[cfg(any(feature = "lnd", feature = "ldk"))]
#[derive(Debug, Clone, Default)]
pub(crate) struct Redial(Arc<Mutex<Kept>>);

#[cfg(any(feature = "lnd", feature = "ldk"))]
#[derive(Debug, Default)]
struct Kept {
    /// Each peer's address, with the ticket of the last attempt that set out to dial it.
    by_peer: HashMap<String, (String, u64)>,
    /// The last ticket handed out.
    last: u64,
}

/// What one reconnect does.
#[cfg(any(feature = "lnd", feature = "ldk"))]
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Reset {
    /// Drop the connection first: the node is connected to the peer.
    pub drop: bool,
    /// Then dial this address, where our node is the side that dials.
    pub dial: Option<String>,
    /// This attempt's ticket, for [`Redial::dialed`].
    pub ticket: u64,
}

#[cfg(any(feature = "lnd", feature = "ldk"))]
impl Reset {
    /// The error of this attempt's dial: saying the connection was dropped where this attempt
    /// dropped it ([`BackendError::after_drop`]), and as the node gave it where it only dialed
    /// (CodeRabbit on #96).
    pub(crate) fn dial_failed(&self, e: BackendError) -> BackendError {
        if self.drop { e.after_drop() } else { e }
    }
}

#[cfg(any(feature = "lnd", feature = "ldk"))]
impl Redial {
    /// Before a reconnect: `connected` says whether the node is connected to the peer now, and
    /// `stored` is the address the node dialed it on, if it did. That address is kept until a
    /// dial is accepted ([`Redial::dialed`]). A connected peer is dropped, then dialed at the
    /// address, if there is one. A peer not connected is never dropped: the node may be dialing
    /// it by itself, and a drop would cancel that (CodeRabbit on #96). It is dialed at the
    /// address instead, and with none, this node has nothing to do: the answer says so.
    pub(crate) fn plan(
        &self,
        peer: &str,
        connected: bool,
        stored: Option<String>,
    ) -> Result<Reset, BackendError> {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !connected && stored.is_none() && !kept.by_peer.contains_key(peer) {
            return Err(BackendError::Rejected(
                "it is not connected to the peer and has no address of its own to dial it; the \
                 peer's side dials again"
                    .into(),
            ));
        }
        kept.last += 1;
        let ticket = kept.last;
        let dial = match stored {
            Some(address) => {
                kept.by_peer
                    .insert(peer.to_string(), (address.clone(), ticket));
                Some(address)
            }
            None => kept.by_peer.get_mut(peer).map(|(address, at)| {
                *at = ticket;
                address.clone()
            }),
        };
        Ok(Reset {
            drop: connected,
            dial,
            ticket,
        })
    }

    /// The node accepted the dial of the attempt holding `ticket`, and keeps the address itself
    /// again. Kept here all the same if a later attempt set out to dial it since: that dial may
    /// still fail after its own drop (CodeRabbit on #96).
    pub(crate) fn dialed(&self, peer: &str, ticket: u64) {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if kept.by_peer.get(peer).is_some_and(|(_, at)| *at == ticket) {
            kept.by_peer.remove(peer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(feature = "lnd", feature = "ldk"))]
    #[test]
    fn the_address_to_dial_again_outlives_a_dial_that_failed() {
        let redial = Redial::default();
        let address = "203.0.113.7:9735".to_string();
        // Connected on an address our node dialed: dropped, then dialed there.
        let first = redial.plan("peer", true, Some(address.clone())).unwrap();
        assert!(first.drop);
        assert_eq!(first.dial.as_ref(), Some(&address));
        // That dial failed, so the node no longer has the address. Connected again (the peer
        // dialed us): dropped, and dialed at the kept address. Through a clone too.
        let again = redial.clone().plan("peer", true, None).unwrap();
        assert!(again.drop);
        assert_eq!(again.dial.as_ref(), Some(&address));
        // Once that dial is accepted, nothing is kept here: the node has the address again.
        redial.dialed("peer", again.ticket);
        let after = redial.plan("peer", true, None).unwrap();
        assert!(after.drop);
        assert_eq!(after.dial, None);
        // A peer that dialed us is dropped, and never dialed by us.
        let inbound = redial.plan("inbound", true, None).unwrap();
        assert!(inbound.drop);
        assert_eq!(inbound.dial, None);
    }

    #[cfg(any(feature = "lnd", feature = "ldk"))]
    #[test]
    fn a_peer_not_connected_is_dialed_and_never_dropped() {
        let redial = Redial::default();
        let address = "203.0.113.7:9735".to_string();
        let first = redial.plan("peer", true, Some(address.clone())).unwrap();
        // The dial after the drop failed, or LND refused it while the old connection closed:
        // the peer is dialed at the kept address, with nothing to drop.
        let dial_only = redial.plan("peer", false, None).unwrap();
        assert!(!dial_only.drop);
        assert_eq!(dial_only.dial.as_ref(), Some(&address));
        // A peer the node stores but isn't connected to (LDK): dialed, not dropped.
        let stored = redial.plan("stored", false, Some(address.clone())).unwrap();
        assert!(!stored.drop);
        assert_eq!(stored.dial.as_ref(), Some(&address));
        // With nothing kept, a peer not connected is left alone: the node may be dialing it by
        // itself, and a drop would cancel that.
        redial.dialed("peer", dial_only.ticket);
        redial.dialed("peer", first.ticket);
        let alone = redial.plan("peer", false, None).unwrap_err();
        assert!(alone.to_string().contains("not connected"));
    }

    #[cfg(any(feature = "lnd", feature = "ldk"))]
    #[test]
    fn a_dial_accepted_for_one_attempt_keeps_the_address_a_later_one_needs() {
        let redial = Redial::default();
        let address = "203.0.113.7:9735".to_string();
        redial.plan("peer", true, Some(address.clone())).unwrap();
        // The dial after the drop failed. One attempt dials the kept address; meanwhile the peer
        // connects, and a second attempt drops it and sets out to dial the same address.
        let first = redial.plan("peer", false, None).unwrap();
        let second = redial.plan("peer", true, None).unwrap();
        assert!(second.drop);
        // The first dial is accepted: the address stays, for the second may still fail.
        redial.dialed("peer", first.ticket);
        let next = redial.plan("peer", false, None).unwrap();
        assert_eq!(next.dial.as_ref(), Some(&address));
        // The latest attempt's dial is accepted: nothing is kept.
        redial.dialed("peer", next.ticket);
        assert!(redial.plan("peer", false, None).is_err());
    }

    #[cfg(any(feature = "lnd", feature = "ldk"))]
    #[test]
    fn a_dial_without_a_drop_fails_with_the_node_s_own_error() {
        let refused = || BackendError::Rejected("refused".into());
        let mut reset = Reset {
            drop: true,
            dial: Some("203.0.113.7:9735".into()),
            ticket: 1,
        };
        assert!(
            reset
                .dial_failed(refused())
                .to_string()
                .contains("the connection to the peer was dropped")
        );
        reset.drop = false;
        assert!(matches!(
            reset.dial_failed(refused()),
            BackendError::Rejected(m) if m == "refused"
        ));
    }

    #[test]
    fn a_dial_that_failed_after_the_drop_says_the_connection_was_dropped() {
        let e = BackendError::Unavailable("LND did not answer in time".into()).after_drop();
        assert_eq!(
            e.to_string(),
            "lightning node unavailable: the connection to the peer was dropped, but dialing it \
             again failed: LND did not answer in time"
        );
        assert!(matches!(
            BackendError::Rejected("refused".into()).after_drop(),
            BackendError::Rejected(m) if m.starts_with("the connection to the peer was dropped") && m.ends_with(": refused")
        ));
        assert!(matches!(
            BackendError::Unsupported("reconnect").after_drop(),
            BackendError::Unsupported("reconnect")
        ));
    }

    #[test]
    fn a_backend_drops_one_peer_at_most_once_a_gap() {
        // Two runs waiting on the same peer share the turn (CodeRabbit on #96).
        let gap = ReconnectGap::default();
        let shared = gap.clone();
        let t0 = Instant::now();
        assert_eq!(
            gap.take("peer", t0),
            Ok(()),
            "the first ask goes ahead at once"
        );
        let early = shared
            .take("peer", t0 + RECONNECT_GAP - Duration::from_secs(1))
            .expect_err("too soon");
        assert!(early.to_string().contains("599 s ago"), "{early}");
        assert_eq!(
            gap.take("other", t0),
            Ok(()),
            "another peer has its own turn"
        );
        assert_eq!(shared.take("peer", t0 + RECONNECT_GAP), Ok(()));
        assert!(gap.take("peer", t0 + RECONNECT_GAP).is_err());
    }

    #[test]
    fn errors_display_without_secrets() {
        let e = BackendError::Unsupported("hold invoices");
        assert_eq!(
            e.to_string(),
            "not supported by this backend: hold invoices"
        );
    }

    #[test]
    fn channel_types_are_read_from_feature_bits_of_either_parity() {
        let of = |bits: &[u32]| ChannelType::from_feature_bits(bits.iter().copied());
        assert_eq!(of(&[12, 22]), ChannelType::Anchors);
        assert_eq!(of(&[13, 23]), ChannelType::Anchors);
        // scid_alias and zero-conf ride along without changing the type.
        assert_eq!(of(&[12, 22, 46, 50]), ChannelType::Anchors);
        assert_eq!(of(&[12, 180]), ChannelType::Taproot);
        assert_eq!(of(&[181]), ChannelType::Taproot);
        assert_eq!(of(&[80]), ChannelType::Taproot);
        assert_eq!(of(&[12, 20]), ChannelType::Other("anchor_outputs"));
        assert_eq!(of(&[12]), ChannelType::Other("static_remotekey"));
        assert_eq!(of(&[]), ChannelType::Other("legacy"));
        assert_eq!(of(&[46]), ChannelType::Other("legacy"));
        assert_eq!(ChannelType::Unknown.to_string(), "not reported");
        assert_eq!(of(&[12]).to_string(), "static_remotekey");
    }

    #[test]
    fn trait_is_object_safe() {
        fn takes(_: &dyn LightningBackend) {}
        let _ = takes;
    }
}
