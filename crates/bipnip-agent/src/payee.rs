//! The last look at who gets paid, right before our node pays (`docs/decisions/0004-node-binding-and-privacy.md`).
//!
//! A run checks the binding of a seller's node, and of its instance's, when it starts, and pays
//! minutes, hours or a lease's length later. A node that was taken over in between is revoked by
//! its owner with a node-signed statement, which nothing on the way to a payment looked for. The
//! invoice cannot tell: it still pays the node that was agreed on.
//!
//! [`PayeeCheck`] is the node as a run's step sees it. Everything passes through, except that a
//! payment first asks the relays for the payee's newest binding statement. All of the agent's
//! payments go through [`LightningBackend::pay_invoice`], so none goes round it: a lease's
//! upfront and completion shares, and the bonds of leases and rings.
//!
//! It asks twice: for everything that names the node, whoever published it, and for what was
//! published under each key that the node was bound to since the newest reason not to pay it, or
//! at the start of a lease, which nobody else can put anything in front of
//! ([`crate::statements`]).
//!
//! A payment held back is reported as one that failed ([`PaymentState::Failed`]), which is what
//! it is: nothing left the wallet, and the run tries again at a later look. The relays are asked
//! again after half a minute, and after longer each time ([`HOLD_SECS`]). Nothing is ended or
//! refused here. When no relay answers, or one that does cannot be read to the end, the payment
//! waits too. A relay that is down or refuses to be asked is left out while another answers, or
//! that one relay would hold every payment ([`Found::missing`]); so a revocation that only it
//! holds is missed, as is one that a relay withholds.
//!
//! A payment that the relays allow and our node cannot make waits as well before it is tried
//! again, and longer each time ([`RETRY_SECS`]). Every try asks the relays first, and some would
//! soon take no more connections from an agent that comes back every few seconds. However long a
//! payment waits by then, it is tried once more before its invoice expires ([`LAST_TRY_SECS`]).

use std::collections::{BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::SystemTime;

use async_trait::async_trait;
use bipnip_ln::{
    BackendError, ChannelView, ClosedChannel, GraphChannel, HoldInvoiceRequest, HoldState,
    InvoiceStatus, LightningBackend, NodeInfo, OpenRequest, PaymentState,
};
use lightning_invoice::Bolt11Invoice;
use mostro_core::node_binding::{
    Action, MAX_FUTURE_SKEW_SECS, Network, SignedStatement, Statement, latest_for_node,
};
use nostr_sdk::prelude::{Client, PublicKey};

use crate::statements::{Found, Look};

/// How long a payment that was held back waits before the relays are asked again, in seconds. A
/// run looks every few seconds. Each time it is held back again it waits twice as long.
pub const HOLD_SECS: u64 = 30;

/// How long a payment that our node has tried waits at least before the next try, in seconds. That
/// is a step of the daemon: the second try often works. After each one more it waits twice as long.
const RETRY_SECS: u64 = 5;

/// The longest that a payment waits before the relays are asked again, in seconds. It may wait for
/// weeks, and some relays take no more than a connection every five minutes. Each payment waits by
/// itself, so that is enough for two of them.
const LONGEST_HOLD_SECS: u64 = 600;

/// How long before its invoice expires a payment that still waits is tried once more, in seconds:
/// enough for the slowest look at the relays and a payment, or for a run that is looked at only
/// once a minute. A bond has an hour, and could otherwise spend the last ten minutes of it waiting.
const LAST_TRY_SECS: u64 = 120;

/// How many statements of one node are remembered. Of the bindings that count, only the oldest and
/// the newest must stay. A node with more than this, those two and all that is still ahead of our
/// clock taken together, is not paid any more ([`Heard::hear`]).
const MAX_SAID: usize = 1_000;

/// For how many of the keys that a node was bound to the relays are asked, the latest ones.
const MAX_KEYS: usize = 20;

/// Why a payment waits that needs a binding, when a look found none.
const NONE_LISTED: &str = "no binding of its node was found on the relays";

/// What a run's link keeps of its payees' nodes from one step to the next.
#[derive(Debug, Clone, Default)]
pub struct HeldBack(Arc<Mutex<Kept>>);

#[derive(Debug, Default)]
struct Kept {
    /// What waits: every payment to a node, by its key, after the relays gave a reason not to pay
    /// it. One payment, by its hash, after our node tried it.
    waits: HashMap<String, Wait>,
    /// What was read of each payee's node so far.
    heard: HashMap<String, Heard>,
}

#[derive(Debug)]
struct Wait {
    /// When the relays are asked again (unix seconds).
    until: u64,
    /// How long that was from when it was set, in seconds.
    secs: u64,
    why: String,
}

impl HeldBack {
    /// Why `what` (a node or a payment) still waits at `now`, if it does. When more is left of the
    /// wait than it was set for (our clock went back), it is over. So is one that was set before
    /// `last`, when the payment is to be tried once more, as soon as that has come.
    fn at(&self, what: &str, now: u64, last: u64) -> Option<String> {
        let kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let wait = kept.waits.get(what)?;
        let set = wait.until.saturating_sub(wait.secs);
        let waits = (set..wait.until).contains(&now) && !(set < last && last <= now);
        waits.then(|| wait.why.clone())
    }

    /// Has `what` wait from `now` on, for `first` seconds or twice as long as the last time. Gives
    /// the seconds until it may be looked at again, which is sooner when `last` comes before that
    /// ([`HeldBack::at`]).
    fn wait(&self, what: &str, now: u64, first: u64, last: u64, why: &str) -> u64 {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let before = kept.waits.get(what).map_or(0, |wait| wait.secs);
        let secs = (2 * before).clamp(first, LONGEST_HOLD_SECS);
        let wait = Wait {
            until: now.saturating_add(secs),
            secs,
            why: why.to_string(),
        };
        kept.waits.insert(what.to_string(), wait);
        if now < last {
            secs.min(last - now)
        } else {
            secs
        }
    }

    /// `node` may be paid: the next wait is a short one again.
    fn end(&self, node: &str) {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        kept.waits.remove(node);
    }

    /// [`Heard::hear`] for `node`, whose key is `key`.
    fn hear(
        &self,
        node: &str,
        key: &secp256k1::PublicKey,
        statements: &[SignedStatement],
        wanted: Wanted<'_>,
        now: u64,
    ) -> Result<Vec<PublicKey>, &'static str> {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let heard = kept.heard.entry(node.to_string()).or_default();
        heard.hear(key, statements, wanted, now)
    }
}

/// Everything that was read of a payee's node so far, whether the relays still hold it or not:
/// whoever has the Nostr key can take its events back, and relays drop old ones. Nothing is left
/// out for its date, since our clock may have been wrong when it was read.
#[derive(Debug, Clone, Default)]
struct Heard {
    /// The newest reason not to pay that has counted so far: its place, and what it is.
    against: Option<(Place, &'static str)>,
    /// The place of each statement since then, and what it says.
    said: BTreeSet<(Place, Said)>,
}

/// Where a statement stands among all of its node, the newest last, in the very order of
/// [`latest_for_node`]: when it was signed, and of one second a revocation last, then the greater
/// Nostr key, then the greater network name.
type Place = (u64, bool, String, &'static str);

fn place(statement: &Statement) -> Place {
    (
        statement.created_at,
        statement.action == Action::Revoke,
        statement.nostr_pubkey.clone(),
        statement.network.as_str(),
    )
}

/// What a statement says of whether its node may be paid.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Said {
    /// It is bound as it must be, to this Nostr key.
    Bound(String),
    /// Why it is not to be paid.
    Against(&'static str),
}

impl Heard {
    /// Adds the `statements` that a look at `now` found of `node`, and says why a payment to it
    /// must wait, if it must. If not, gives the Nostr keys that the node was bound to, the latest
    /// first. The network and key `wanted` of a node never change during a run.
    fn hear(
        &mut self,
        node: &secp256k1::PublicKey,
        statements: &[SignedStatement],
        wanted: Wanted<'_>,
        now: u64,
    ) -> Result<Vec<PublicKey>, &'static str> {
        for statement in statements.iter().map(|signed| &signed.statement) {
            if statement.node_pubkey == *node {
                self.said
                    .insert((place(statement), wanted.reads(statement)));
            }
        }
        // What is from the future counts for nothing yet, as in `latest_for_node`. A reason not
        // to pay that did count still does when our clock goes back.
        let horizon = now.saturating_add(MAX_FUTURE_SKEW_SECS);
        let counted = self.said.iter().filter(|((at, ..), _)| *at <= horizon);
        let reasons = counted.filter_map(|(place, said)| match said {
            Said::Against(why) => Some((place.clone(), *why)),
            Said::Bound(_) => None,
        });
        self.against = self.against.take().max(reasons.max());
        // Only a binding after it ends it, so what came before it is of no use any more.
        if let Some((against, _)) = &self.against {
            self.said.retain(|(place, _)| place > against);
        }
        // What counts now is only bindings that fit. The newest is kept, for a revocation from
        // before it that is read later; the oldest, for a clock that goes back to before the
        // newest; and what is still to come. If both happen, only one from in between may allow
        // the payment, which then waits until such a one is read again or our clock gets to the
        // next one kept.
        let bound =
            |((at, ..), said): &&(Place, Said)| matches!(said, Said::Bound(_)) && *at <= horizon;
        let bound = self.said.iter().rfind(bound).cloned();
        while self.said.len() > MAX_SAID
            && let Some(second) = self.said.iter().nth(1).cloned()
            && Some(&second) < bound.as_ref()
        {
            self.said.remove(&second);
        }
        // Still too many: a revocation may be in what would have to go, so nothing ends this.
        if self.said.len() > MAX_SAID {
            let end = (u64::MAX, true, String::new(), "");
            self.against = Some((end, "its node signed too many statements to follow"));
            self.said.clear();
        }
        if let Some((_, why)) = &self.against
            && !bound.is_some_and(|bound| self.said.contains(&bound))
        {
            return Err(why);
        }
        // Nothing stands against the payment. The relays must hold a binding as well: one that
        // only we remember pays nobody.
        let listed = latest_for_node(node, statements, now)
            .is_some_and(|signed| matches!(wanted.reads(&signed.statement), Said::Bound(_)));
        if !listed {
            if !wanted.unlisted {
                return Err(NONE_LISTED);
            }
            // What is owed goes to a node that nothing is known against, which includes what is
            // dated ahead of our clock: that may be behind.
            if let Some((_, Said::Against(why))) = self.said.last() {
                return Err(why);
            }
        }
        let mut keys = Vec::new();
        for (_, said) in self.said.iter().rev() {
            if keys.len() < MAX_KEYS
                && let Said::Bound(key) = said
                && let Ok(key) = PublicKey::from_hex(key)
                && !keys.contains(&key)
            {
                keys.push(key);
            }
        }
        Ok(keys)
    }
}

/// What the relays must say of a payee's node for it to be paid.
#[derive(Debug, Clone, Copy)]
struct Wanted<'a> {
    network: Network,
    /// The Nostr key the node must be bound to; `None` when any will do. A lease's order names
    /// the seller's node and not its key.
    key: Option<&'a PublicKey>,
    /// True when the node is paid also while the relays hold no binding of it, as long as nothing
    /// that was read stands against it.
    unlisted: bool,
}

impl Wanted<'_> {
    /// What `statement` means for a payment to its node.
    fn reads(&self, statement: &Statement) -> Said {
        if statement.action != Action::Bind {
            Said::Against("its node revoked its binding")
        } else if statement.network != self.network {
            Said::Against("its node is bound on another network now")
        } else if self
            .key
            .is_some_and(|key| statement.nostr_pubkey != key.to_hex())
        {
            Said::Against("its node is bound to another key now")
        } else {
            Said::Bound(statement.nostr_pubkey.clone())
        }
    }
}

/// The node as a run's step sees it: a payment goes out only to a payee whose binding still
/// stands. See the module documentation.
pub struct PayeeCheck<'a> {
    inner: &'a dyn LightningBackend,
    client: Client,
    held: HeldBack,
    network: Network,
    /// When the step began: as its run was told (unix seconds), and by the system's clock.
    began: (u64, SystemTime),
    /// The instance's key, and its node, in a run with a bond. That node is paid only while it
    /// is bound to that very key.
    instance: Option<(PublicKey, String)>,
    /// The key that a lease's seller was bound to when the lease began, and its node.
    seller: Option<(PublicKey, String)>,
    owed: bool,
    notes: Mutex<Vec<String>>,
}

impl<'a> PayeeCheck<'a> {
    /// A check over `inner`, for one step at `now` (unix seconds) of a run on `network`, asking
    /// the relays of `client`.
    pub fn new(
        inner: &'a dyn LightningBackend,
        client: Client,
        held: HeldBack,
        network: Network,
        now: u64,
    ) -> Self {
        PayeeCheck {
            inner,
            client,
            held,
            network,
            began: (now, SystemTime::now()),
            instance: None,
            seller: None,
            owed: false,
            notes: Mutex::new(Vec::new()),
        }
    }

    /// For a run with a bond: `node` (66 hex) is the instance's, and is to be bound to `key`.
    pub fn with_bond_to(mut self, key: PublicKey, node: Option<&str>) -> Self {
        self.instance = node.map(|node| (key, node.to_string()));
        self
    }

    /// For a lease: `node` (66 hex) is the seller's, and was bound to `key` when the lease began.
    /// It may be bound to another by now. That key is asked for as well, so that a revocation
    /// published under it is not missed after a restart, when nothing is remembered, nor a new
    /// binding while a revocation holds back what is owed.
    pub fn with_seller(mut self, key: Option<PublicKey>, node: String) -> Self {
        self.seller = key.map(|key| (key, node));
        self
    }

    /// For a lease that is active, whose only payment left is the completion share: what the
    /// seller has earned. `owed` true pays it to a node the relays hold no statement of: they
    /// may have dropped the binding over a long lease, and that revokes nothing.
    pub fn with_owed(mut self, owed: bool) -> Self {
        self.owed = owed;
        self
    }

    /// The time now (unix seconds). A step waits for relays and for the node, so what it was told
    /// when it began may be minutes old by the time it pays, and our clock may have been set
    /// since, also back.
    fn now(&self) -> u64 {
        let (told, began) = self.began;
        match began.elapsed() {
            Ok(since) => told.saturating_add(since.as_secs()),
            Err(back) => told.saturating_sub(back.duration().as_secs()),
        }
    }

    /// The payments of this step that did not go out, or may not have, a line each.
    pub fn notes(self) -> Vec<String> {
        self.notes
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Asks the relays whether `node` may be paid now; if not, why.
    async fn ask(&self, node: &str) -> Result<(), String> {
        let key = secp256k1::PublicKey::from_str(node).map_err(|_| "it is not a node key")?;
        let instance = self.instance.as_ref().filter(|(_, theirs)| theirs == node);
        let wanted = Wanted {
            network: self.network,
            key: instance.map(|(key, _)| key),
            unlisted: self.owed && instance.is_none(),
        };
        let hear = |found: &Found| {
            let now = self.now();
            let statements = found.statements(now);
            self.held.hear(node, &key, &statements, wanted, now)
        };
        let half =
            |why: &str| format!("its node's binding statements could not all be read ({why})");
        let seller = self.seller.as_ref().filter(|(_, theirs)| theirs == node);
        let (look, found) = Look::at(&self.client, node)
            .await
            .map_err(|e| format!("its node's binding could not be looked up ({e})"))?;
        let mut keys = match (hear(&found), &found.missing) {
            // It may be in what was not read.
            (Err(NONE_LISTED), Some(why)) => return Err(half(why)),
            // What is owed waits only until the node is bound again, and that may show only under
            // the key we know.
            (Err(_), _) if wanted.unlisted && seller.is_some() => Vec::new(),
            (heard, _) => heard?,
        };
        if let Some((key, _)) = seller
            && !keys.contains(key)
        {
            keys.push(*key);
        }
        // Whatever others publish, what those keys said since is in these answers.
        let found = Found::all([found, look.by(&keys).await]);
        hear(&found)?;
        // What was read allows it, but a revocation may be in what was not.
        found.missing.map_or(Ok(()), |why| Err(half(&why)))
    }

    /// Has the payment `hash` wait before our node tries it again, after a try that came out as
    /// `paid`. One that is under way may fail yet. For `last` see [`HeldBack::wait`].
    fn tried(&self, hash: &str, last: u64, paid: &Result<PaymentState, BackendError>) {
        let (why, note) = match paid {
            Ok(PaymentState::Succeeded { .. }) => return,
            Ok(PaymentState::InFlight) => ("the last try did not get through".to_string(), None),
            Ok(PaymentState::Failed { reason }) => (
                format!("the last try failed: {reason}"),
                Some(format!("a payment failed: {reason}")),
            ),
            // It may be out. If so, that is found before it is tried again.
            Err(e) => (
                format!("the last try failed: {e}"),
                Some(format!("our node gave an error for a payment: {e}")),
            ),
        };
        let secs = (self.held).wait(hash, self.now(), RETRY_SECS, last, &why);
        if let Some(note) = note {
            self.note(format!("{note}; next try in {secs} s at the earliest"));
        }
    }

    fn note(&self, line: String) {
        let mut notes = self.notes.lock().unwrap_or_else(PoisonError::into_inner);
        notes.push(line);
    }
}

#[async_trait]
impl LightningBackend for PayeeCheck<'_> {
    async fn pay_invoice(
        &self,
        bolt11: &str,
        max_fee_msat: u64,
        wait_secs: u32,
    ) -> Result<PaymentState, BackendError> {
        let invoice = Bolt11Invoice::from_str(bolt11)
            .map_err(|_| BackendError::Rejected("that is not an invoice".into()))?;
        let node = invoice.get_payee_pub_key().to_string();
        let hash = invoice.payment_hash().to_string();
        let expires = invoice.expires_at().map_or(u64::MAX, |at| at.as_secs());
        let last = expires.saturating_sub(LAST_TRY_SECS);
        let mut note = None;
        let waits = |what: &str| self.held.at(what, self.now(), last);
        let mut why = waits(&node).or_else(|| waits(&hash));
        if why.is_none() {
            match self.ask(&node).await {
                Ok(()) => self.held.end(&node),
                Err(refused) => {
                    let secs = (self.held).wait(&node, self.now(), HOLD_SECS, last, &refused);
                    note = Some(format!(
                        "a payment is held back: {refused}; next look in {secs} s at the earliest"
                    ));
                    why = Some(refused);
                }
            }
        }
        let Some(why) = why else {
            let paying = self.inner.pay_invoice(bolt11, max_fee_msat, wait_secs);
            let paid = paying.await;
            self.tried(&hash, last, &paid);
            return paid;
        };
        // An invoice paid before and asked for again is answered with where that payment stands
        // ([`LightningBackend::pay_invoice`]): "not sent" would be false. A node that cannot say
        // is an error to ask again after, not a payment that failed.
        let known = self.inner.payment_lookup(&hash).await;
        if let Ok(Some(out @ (PaymentState::InFlight | PaymentState::Succeeded { .. }))) = known {
            return Ok(out);
        }
        if let Some(note) = note {
            self.note(note);
        }
        if let Err(e) = known {
            return Err(BackendError::Unavailable(format!(
                "it did not say whether the payment is out already ({e})"
            )));
        }
        Ok(PaymentState::Failed {
            reason: format!("not sent, {why}"),
        })
    }

    // The rest passes through. Each is forwarded, defaults included: a wrapper that answered with
    // the trait's default would hide what the node says (see `daemon::policy::Guard`).
    async fn node_info(&self) -> Result<NodeInfo, BackendError> {
        self.inner.node_info().await
    }

    async fn sign_message(&self, msg: &[u8]) -> Result<String, BackendError> {
        self.inner.sign_message(msg).await
    }

    async fn add_hold_invoice(&self, req: &HoldInvoiceRequest) -> Result<String, BackendError> {
        self.inner.add_hold_invoice(req).await
    }

    fn max_hold_cltv_delta(&self) -> Option<u32> {
        self.inner.max_hold_cltv_delta()
    }

    fn refuses_peer(&self, remote_pubkey: &str) -> Option<String> {
        self.inner.refuses_peer(remote_pubkey)
    }

    async fn hold_invoice_state(&self, payment_hash: &str) -> Result<HoldState, BackendError> {
        self.inner.hold_invoice_state(payment_hash).await
    }

    async fn settle_hold_invoice(&self, preimage: &str) -> Result<(), BackendError> {
        self.inner.settle_hold_invoice(preimage).await
    }

    async fn cancel_hold_invoice(&self, payment_hash: &str) -> Result<(), BackendError> {
        self.inner.cancel_hold_invoice(payment_hash).await
    }

    async fn hold_htlc_expiry(&self, payment_hash: &str) -> Result<Option<u32>, BackendError> {
        self.inner.hold_htlc_expiry(payment_hash).await
    }

    async fn payment_state(&self, payment_hash: &str) -> Result<PaymentState, BackendError> {
        self.inner.payment_state(payment_hash).await
    }

    async fn payment_lookup(
        &self,
        payment_hash: &str,
    ) -> Result<Option<PaymentState>, BackendError> {
        self.inner.payment_lookup(payment_hash).await
    }

    async fn add_invoice(
        &self,
        amount_msat: u64,
        expiry_secs: u32,
        description: &str,
    ) -> Result<String, BackendError> {
        self.inner
            .add_invoice(amount_msat, expiry_secs, description)
            .await
    }

    async fn invoice_state(&self, bolt11: &str) -> Result<InvoiceStatus, BackendError> {
        self.inner.invoice_state(bolt11).await
    }

    async fn connect(&self, remote_pubkey: &str, remote_addr: &str) -> Result<(), BackendError> {
        self.inner.connect(remote_pubkey, remote_addr).await
    }

    async fn reconnect(&self, remote_pubkey: &str) -> Result<(), BackendError> {
        self.inner.reconnect(remote_pubkey).await
    }

    async fn open_channel(&self, req: &OpenRequest) -> Result<String, BackendError> {
        self.inner.open_channel(req).await
    }

    // Forwarded, not left to the trait's default: a run would never open again on a node that
    // gives an unanswered open up (#154).
    async fn may_still_open(
        &self,
        remote_pubkey: &str,
        ago: std::time::Duration,
    ) -> Result<bool, BackendError> {
        self.inner.may_still_open(remote_pubkey, ago).await
    }

    async fn channels_with(&self, remote_pubkey: &str) -> Result<Vec<ChannelView>, BackendError> {
        self.inner.channels_with(remote_pubkey).await
    }

    async fn closed_channel(
        &self,
        remote_pubkey: &str,
        funding_outpoint: &str,
    ) -> Result<Option<ClosedChannel>, BackendError> {
        self.inner
            .closed_channel(remote_pubkey, funding_outpoint)
            .await
    }

    fn close_lag_blocks(&self) -> u32 {
        self.inner.close_lag_blocks()
    }

    async fn graph_node(&self, node_pubkey: &str) -> Result<Option<(u32, u64)>, BackendError> {
        self.inner.graph_node(node_pubkey).await
    }

    async fn graph_channels(&self, node_pubkey: &str) -> Result<Vec<GraphChannel>, BackendError> {
        self.inner.graph_channels(node_pubkey).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nostr_sdk::local_relay::{LocalRelay, MockRelay};
    use nostr_sdk::prelude::{Event, EventBuilder, FinalizeEvent, Keys, Kind, Tag, Timestamp};

    use super::*;
    use crate::lease::tests::{NOW, Node, World, secret};
    use crate::relay;
    use crate::statements::tests::{Fake, Finds, Way, by, flood, junk};
    use mostro_core::node_binding::KIND_NODE_BINDING;

    fn nodes() -> (Node, Node) {
        let world = Arc::new(Mutex::new(World::default()));
        let node = |n| Node {
            world: world.clone(),
            secret: secret(n),
            network: "regtest",
        };
        (node(1), node(2))
    }

    /// `node`'s statement about `key` at `at`, as an event that `publisher` signs.
    fn event(
        node: &Node,
        action: Action,
        network: Network,
        key: &Keys,
        publisher: &Keys,
        at: u64,
    ) -> Event {
        let event = node.says(action, network, key, at);
        event.finalize(publisher).expect("sign")
    }

    /// Whether `node` may be paid after a read of `statements` at `now`; if not, why.
    fn hear(
        held: &HeldBack,
        node: &Node,
        statements: &[SignedStatement],
        wanted: Wanted<'_>,
        now: u64,
    ) -> Result<(), &'static str> {
        let key = secp256k1::PublicKey::from_str(&node.id()).expect("key");
        let keys = held.hear(&node.id(), &key, statements, wanted, now);
        keys.map(|_| ())
    }

    fn payments(node: &Node) -> usize {
        node.world.lock().expect("world").payments.len()
    }

    /// The reason a payment did not go out.
    async fn held(check: &PayeeCheck<'_>, invoice: &str) -> String {
        match check.pay_invoice(invoice, 10, 5).await.expect("an answer") {
            PaymentState::Failed { reason } => reason,
            other => panic!("it was paid: {other:?}"),
        }
    }

    #[test]
    fn the_newest_statement_decides() {
        use Action::{Bind, Revoke};
        use Network::{Regtest, Signet};
        let (_, theirs) = nodes();
        let (key, other) = (Keys::generate(), Keys::generate());
        let said = |action, network, key: &Keys, at| {
            SignedStatement::from_event(&event(&theirs, action, network, key, key, at))
                .expect("verifies")
        };
        let bound = said(Bind, Regtest, &key, 100);
        let ask = |statements: &[SignedStatement], key: Option<&Keys>, unlisted| {
            let key = key.map(Keys::public_key);
            let wanted = Wanted {
                network: Regtest,
                key: key.as_ref(),
                unlisted,
            };
            hear(&HeldBack::default(), &theirs, statements, wanted, NOW)
        };
        assert_eq!(ask(std::slice::from_ref(&bound), None, false), Ok(()));
        assert_eq!(ask(std::slice::from_ref(&bound), Some(&key), false), Ok(()));
        // Revoked since, at the same second too, whatever the order they were read in.
        for at in [100, 101] {
            let revoked = said(Revoke, Regtest, &key, at);
            for statements in [[bound.clone(), revoked.clone()], [revoked, bound.clone()]] {
                // Owed or not: a revocation always holds the payment back.
                for unlisted in [false, true] {
                    let why = ask(&statements, None, unlisted).expect_err("revoked");
                    assert!(why.contains("revoked"), "{why}");
                }
            }
        }
        // Bound again since: an old revocation counts no more.
        let again = [
            said(Revoke, Regtest, &key, 100),
            said(Bind, Regtest, &key, 200),
        ];
        assert_eq!(ask(&again, Some(&key), false), Ok(()));
        // To another key: fine where any key will do, not for an instance's node.
        let moved = [bound.clone(), said(Bind, Regtest, &other, 200)];
        assert_eq!(ask(&moved, None, false), Ok(()));
        assert!(ask(&moved, Some(&key), false).is_err());
        let elsewhere = [bound, said(Bind, Signet, &key, 200)];
        assert!(ask(&elsewhere, None, true).is_err());
        // No statement at all.
        assert!(ask(&[], None, false).is_err());
        assert_eq!(ask(&[], None, true), Ok(()));
    }

    /// What a run knows of a node over several reads, each of what the relays hold by then.
    #[test]
    fn what_was_read_of_a_node_stands_whatever_the_relays_still_hold() {
        use Action::{Bind, Revoke};
        use Network::{Regtest, Signet};
        let (_, theirs) = nodes();
        let key = Keys::generate();
        let said = |action, network, at| {
            SignedStatement::from_event(&event(&theirs, action, network, &key, &key, at))
                .expect("verifies")
        };
        // An earned share, and any other payment: whether each may go out after this read.
        let look = |held: &HeldBack, statements: &[SignedStatement], now| {
            [true, false].map(|unlisted| {
                let wanted = Wanted {
                    network: Regtest,
                    key: None,
                    unlisted,
                };
                hear(held, &theirs, statements, wanted, now).is_ok()
            })
        };
        let (paid, waits, share_only) = ([true, true], [false, false], [true, false]);
        let bound = said(Bind, Regtest, NOW - 60);
        let revoked = said(Revoke, Regtest, NOW - 30);
        let again = said(Bind, Regtest, NOW - 10);

        // Dropped by the relays, or behind an older binding: it still stands.
        let held = HeldBack::default();
        assert_eq!(look(&held, &[bound.clone(), revoked.clone()], NOW), waits);
        assert_eq!(look(&held, &[], NOW), waits);
        assert_eq!(look(&held, std::slice::from_ref(&bound), NOW), waits);
        // Bound again, which ends it for good: also when the relays drop that binding, or show
        // the old revocation alone. A binding only we remember is no reason to pay.
        assert_eq!(look(&held, std::slice::from_ref(&again), NOW), paid);
        assert_eq!(look(&held, &[], NOW), share_only);
        assert_eq!(look(&held, std::slice::from_ref(&revoked), NOW), share_only);
        // An older binding will do where the newest one would, also one to another key.
        assert_eq!(look(&held, std::slice::from_ref(&bound), NOW), paid);
        let other = Keys::generate();
        let other = event(&theirs, Bind, Regtest, &other, &other, NOW - 5);
        let other = SignedStatement::from_event(&other).expect("verifies");
        assert_eq!(look(&held, &[other], NOW), paid);
        assert_eq!(look(&held, std::slice::from_ref(&bound), NOW), paid);

        // Bound again on another network, revoked before or not: not for this lease, whether the
        // relays keep it or not, until a newer binding on this one.
        let elsewhere = said(Bind, Signet, NOW - 10);
        for first in [&revoked, &bound] {
            let held = HeldBack::default();
            look(&held, std::slice::from_ref(first), NOW);
            assert_eq!(look(&held, std::slice::from_ref(&elsewhere), NOW), waits);
            assert_eq!(look(&held, &[], NOW), waits);
            assert_eq!(look(&held, std::slice::from_ref(&bound), NOW), waits);
            assert_eq!(look(&held, &[said(Bind, Regtest, NOW - 5)], NOW), paid);
        }

        // Our clock goes back, so that the revocation is dated too far ahead of it.
        let held = HeldBack::default();
        let ahead = said(Revoke, Regtest, NOW + 500);
        assert_eq!(look(&held, std::slice::from_ref(&ahead), NOW), waits);
        let earlier = NOW - 200;
        assert_eq!(look(&held, std::slice::from_ref(&bound), earlier), waits);
        assert_eq!(look(&held, &[], earlier), waits);
        // Our clock was behind when it was read: it counts once the clock is right, whether the
        // relays kept it or not. Until then an earned share waits as well, unless the relays hold
        // a binding or the node said something newer.
        let held = HeldBack::default();
        assert_eq!(look(&held, std::slice::from_ref(&ahead), earlier), waits);
        assert_eq!(look(&held, &[], earlier), waits);
        assert_eq!(look(&held, std::slice::from_ref(&bound), earlier), paid);
        assert_eq!(look(&held, &[], NOW), waits);
        let held = HeldBack::default();
        let newer = said(Bind, Regtest, NOW + 501);
        assert_eq!(look(&held, &[ahead, newer], earlier), share_only);
        assert_eq!(look(&held, &[], NOW), share_only);
        // So does a binding.
        let held = HeldBack::default();
        let later = said(Bind, Regtest, NOW + 500);
        assert_eq!(look(&held, &[revoked.clone(), later], earlier), waits);
        assert_eq!(look(&held, &[], NOW), share_only);

        // Our clock was ahead when a binding was read, and is right again: that binding is from
        // the future now, and ends no revocation, also not one that the relays show no more.
        let far = said(Bind, Regtest, NOW + 5_000);
        let held = HeldBack::default();
        assert_eq!(look(&held, std::slice::from_ref(&far), NOW + 5_000), paid);
        assert_eq!(look(&held, &[far.clone(), revoked.clone()], NOW), waits);
        assert_eq!(look(&held, std::slice::from_ref(&far), NOW), waits);
        assert_eq!(look(&held, &[], NOW), waits);
        // Another binding does, for good. So does that one, in its own time.
        assert_eq!(look(&held, &[revoked.clone(), again], NOW), paid);
        assert_eq!(look(&held, &[], NOW), share_only);
        let held = HeldBack::default();
        let both = [far.clone(), revoked];
        assert_eq!(look(&held, &both, NOW + 5_000), paid);
        assert_eq!(look(&held, std::slice::from_ref(&far), NOW), waits);
        assert_eq!(look(&held, &[far], NOW + 5_000), paid);

        // A node never heard of.
        assert_eq!(look(&HeldBack::default(), &[], NOW), share_only);
    }

    /// Every order of three reads that show up to two statements each, while our clock is right,
    /// ahead or behind, held against the rule itself, over all that was read. A reason not to pay
    /// counts for good from the first look at which it is not from the future. It stands until a
    /// binding that fits is newer, and that binding is not from the future by our clock now. What
    /// is owed waits as well while the newest of all is a reason not to pay, and no binding listed.
    /// Two of them share a second, a binding and a revocation; the next test has the other pairs.
    #[test]
    fn no_order_of_reads_loses_what_stands_against_a_payment() {
        use Action::{Bind, Revoke};
        use Network::{Regtest, Signet};
        let (_, theirs) = nodes();
        let node = secp256k1::PublicKey::from_str(&theirs.id()).expect("key");
        let key = Keys::generate();
        let far = NOW + 5_000;
        // When each was signed, whether it is a binding that fits, and the statement.
        let said = [
            (Bind, Regtest, NOW - 50),
            (Revoke, Regtest, NOW - 50),
            (Bind, Signet, NOW - 40),
            (Bind, Regtest, NOW - 30),
            (Revoke, Regtest, far - 10),
            (Bind, Regtest, far),
        ]
        .map(|(action, network, at)| {
            let event = event(&theirs, action, network, &key, &key, at);
            let signed = SignedStatement::from_event(&event).expect("verifies");
            (at, action == Bind && network == Regtest, signed)
        });
        let mut shown = vec![vec![]];
        for (i, one) in said.iter().enumerate() {
            shown.push(vec![one]);
            shown.extend(said[..i].iter().map(|other| vec![one, other]));
        }
        let wanted = |unlisted| Wanted {
            network: Regtest,
            key: None,
            unlisted,
        };
        // The last one is so far behind that all signed after `NOW - 45` is from the future.
        let clocks = [NOW, far, NOW - 645];
        let mut paid = 0;
        // What was read: when it was signed, whether it fits, and whether it has counted.
        let mut open = vec![(Heard::default(), Vec::<(u64, bool, bool)>::new(), 1)];
        while let Some((heard, known, reads)) = open.pop() {
            for (now, shown) in clocks
                .into_iter()
                .flat_map(|now| shown.iter().map(move |shown| (now, shown)))
            {
                let (mut heard, mut known) = (heard.clone(), known.clone());
                let in_time = |at: u64| at <= now + MAX_FUTURE_SKEW_SECS;
                known.extend(shown.iter().map(|(at, fits, _)| (*at, *fits, false)));
                for (at, _, counted) in &mut known {
                    *counted |= in_time(*at);
                }
                let ended = |against| {
                    let ends = |at, fits| fits && at > against && in_time(at);
                    known.iter().any(|(at, fits, _)| ends(*at, *fits))
                };
                let stands = known
                    .iter()
                    .any(|(at, fits, counted)| !fits && *counted && !ended(*at));
                let statements: Vec<_> = shown.iter().map(|(.., signed)| signed.clone()).collect();
                let owed = heard.hear(&node, &statements, wanted(true), now).is_ok();
                let any = heard.hear(&node, &statements, wanted(false), now).is_ok();
                let shown = shown.iter().filter(|(at, ..)| in_time(*at));
                let listed = shown.max_by_key(|(at, fits, _)| (*at, !fits));
                let listed = listed.is_some_and(|(_, fits, _)| *fits);
                let last = known.iter().max_by_key(|(at, fits, _)| (*at, !fits));
                let clear = listed || last.is_none_or(|(_, fits, _)| *fits);
                assert_eq!(owed, !stands && clear, "at {now} after {known:?}");
                // What is not owed asks for a binding on the relays as well.
                assert_eq!(any, !stands && listed, "at {now} after {known:?}");
                paid += u32::from(owed);
                if reads < 3 {
                    open.push((heard, known, reads + 1));
                }
            }
        }
        assert!(paid > 0);
    }

    /// Of one second the same statement decides here as in [`latest_for_node`], in whatever order
    /// they are read, and also when the relays show only one of them at a time.
    #[test]
    fn of_one_second_the_statement_decides_that_decides_for_every_verifier() {
        let (_, theirs) = nodes();
        let node = secp256k1::PublicKey::from_str(&theirs.id()).expect("key");
        let mut keys = [(); 3].map(|()| Keys::generate());
        keys.sort_by_key(|key| key.public_key().to_hex());
        // Each revocation has a binding of the same second that is greater but for the action.
        let mut said = vec![
            (Action::Revoke, Network::Regtest, &keys[0]),
            (Action::Revoke, Network::Bitcoin, &keys[1]),
        ];
        for key in &keys {
            // One name is less than the network's own, the other greater.
            for network in [Network::Bitcoin, Network::Regtest, Network::Signet] {
                said.push((Action::Bind, network, key));
            }
        }
        let said: Vec<_> = said
            .into_iter()
            .map(|(action, network, key)| {
                let event = event(&theirs, action, network, key, key, NOW - 50);
                SignedStatement::from_event(&event).expect("verifies")
            })
            .collect();
        let instance = keys[1].public_key();
        // By a clock that is behind, all of them are still to come.
        let behind = NOW - 5_000;
        let mut paid = 0;
        for key in [None, Some(&instance)] {
            let wanted = |unlisted| Wanted {
                network: Network::Regtest,
                key,
                unlisted,
            };
            for (a, b, c) in said
                .iter()
                .flat_map(|a| said.iter().map(move |b| (a, b)))
                .flat_map(|(a, b)| said.iter().map(move |c| (a, b, c)))
            {
                let read = [a, b, c].map(Clone::clone);
                let decides = latest_for_node(&node, &read, NOW).expect("one of them");
                let fits = matches!(wanted(false).reads(&decides.statement), Said::Bound(_));
                let at_once = Heard::default().hear(&node, &read, wanted(false), NOW);
                assert_eq!(at_once.is_ok(), fits, "{read:?}");
                for now in [NOW, behind] {
                    let mut heard = Heard::default();
                    let mut owed = false;
                    for one in read.chunks(1) {
                        owed = heard.hear(&node, one, wanted(true), now).is_ok();
                    }
                    assert_eq!(owed, fits, "at {now}: {read:?}");
                }
                paid += u32::from(fits);
            }
        }
        assert!(paid > 0);
    }

    /// A node that was bound to many keys: the relays are asked for the latest of them, each once.
    #[test]
    fn the_latest_keys_of_a_node_are_asked_for() {
        let (_, theirs) = nodes();
        let node = secp256k1::PublicKey::from_str(&theirs.id()).expect("key");
        let keys: Vec<_> = (0..=MAX_KEYS).map(|_| Keys::generate()).collect();
        // Each key twice, one after the other.
        let dates = NOW - 100..;
        let bound = keys.iter().chain(&keys).zip(dates).map(|(key, at)| {
            let event = event(&theirs, Action::Bind, Network::Regtest, key, key, at);
            SignedStatement::from_event(&event).expect("verifies")
        });
        let bound: Vec<_> = bound.collect();
        let wanted = Wanted {
            network: Network::Regtest,
            key: None,
            unlisted: false,
        };
        let asked = Heard::default().hear(&node, &bound, wanted, NOW);
        let latest = keys.iter().rev().take(MAX_KEYS).map(Keys::public_key);
        assert_eq!(asked, Ok(latest.collect()));
    }

    /// What is remembered of a node has an end. That loses neither a revocation, also one still
    /// to come, nor the binding that counts.
    #[test]
    fn a_node_that_signs_without_end_hides_no_revocation() {
        let (_, theirs) = nodes();
        let node = secp256k1::PublicKey::from_str(&theirs.id()).expect("key");
        let key = Keys::generate();
        let said = |action, at| {
            let event = event(&theirs, action, Network::Regtest, &key, &key, at);
            SignedStatement::from_event(&event).expect("verifies")
        };
        let bound = said(Action::Bind, NOW);
        // More bindings than are remembered, a second apart.
        let many = |from: u64| -> Vec<_> {
            let dates = from..from + 2 * MAX_SAID as u64;
            dates
                .map(|at| {
                    let mut one = bound.clone();
                    one.statement.created_at = at;
                    one
                })
                .collect()
        };
        let old = many(NOW - 5_000);
        let owed = Wanted {
            network: Network::Regtest,
            key: None,
            unlisted: true,
        };
        let look = |heard: &mut Heard, statements: &[_], now| {
            let paid = heard.hear(&node, statements, owed, now).is_ok();
            assert!(heard.said.len() <= MAX_SAID);
            paid
        };

        // A revocation in the same read. It ends with a newer binding, as ever.
        let mut heard = Heard::default();
        let revoked = said(Action::Revoke, NOW - 30);
        assert!(!look(&mut heard, &[&old[..], &[revoked]].concat(), NOW));
        assert!(!look(&mut heard, &old, NOW));
        assert!(look(&mut heard, &[said(Action::Bind, NOW - 10)], NOW));
        assert!(look(&mut heard, &[], NOW));

        // One that is still to come, and that the relays drop before it counts.
        let mut heard = Heard::default();
        let ahead = said(Action::Revoke, NOW + MAX_FUTURE_SKEW_SECS + 1);
        assert!(look(&mut heard, &[&old[..], &[ahead]].concat(), NOW));
        assert!(!look(&mut heard, &[], NOW + 31));

        // The newest binding, which ends a revocation that is read only later.
        let mut heard = Heard::default();
        let newest = said(Action::Bind, NOW - 10);
        assert!(look(&mut heard, &[&old[..], &[newest]].concat(), NOW));
        assert!(look(&mut heard, &[said(Action::Revoke, NOW - 20)], NOW));

        // The oldest, which is the only one to count after our clock was ahead and is set back.
        let mut heard = Heard::default();
        let first = [
            said(Action::Revoke, NOW + 999),
            said(Action::Bind, NOW + 1_000),
        ];
        let all = [&first[..], &many(NOW + 2_000)].concat();
        assert!(look(&mut heard, &all, NOW + 5_000));
        assert!(look(&mut heard, &[], NOW + 1_000 - MAX_FUTURE_SKEW_SECS));
        assert!(!look(&mut heard, &[], NOW + 999 - MAX_FUTURE_SKEW_SECS));

        // More to come than can be followed: not paid any more, whatever is said later.
        let mut heard = Heard::default();
        assert!(!look(&mut heard, &many(NOW + 5_000), NOW));
        assert!(!look(&mut heard, &[said(Action::Bind, NOW - 10)], NOW));
        assert!(!look(&mut heard, &[], NOW + 50_000));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_revocation_stops_a_payment_until_the_node_is_bound_again() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let client = relay::connected(&relays).await.expect("connect");
        let (ours, theirs) = nodes();
        let (key, stranger) = (Keys::generate(), Keys::generate());
        let memory = HeldBack::default();
        let check =
            |now| PayeeCheck::new(&ours, client.clone(), memory.clone(), Network::Regtest, now);
        let publish = |action, key: &Keys, publisher: &Keys, at| {
            let event = event(&theirs, action, Network::Regtest, key, publisher, at);
            let relays = relays.clone();
            async move { relay::publish(&event, &relays).await.expect("publish") }
        };
        let mut invoices = Vec::new();
        for _ in 0..3 {
            invoices.push(theirs.add_invoice(1_000, 600, "").await.expect("invoice"));
        }

        // Bound: paid.
        publish(Action::Bind, &key, &key, NOW - 60).await;
        let state = check(NOW).pay_invoice(&invoices[0], 10, 5).await;
        assert!(matches!(state, Ok(PaymentState::Succeeded { .. })));
        assert_eq!(payments(&ours), 1);
        // What the node says of an open it did not answer passes through (#154).
        let ends_after = Some(std::time::Duration::from_secs(7));
        ours.world.lock().expect("world").open_ends_after = ends_after;
        for (ago, may) in [(6, true), (7, false)] {
            let ago = std::time::Duration::from_secs(ago);
            assert_eq!(check(NOW).may_still_open(&theirs.id(), ago).await, Ok(may));
        }

        // The owner lost the key as well, and publishes the revocation under another.
        publish(Action::Revoke, &key, &stranger, NOW - 30).await;
        let step = check(NOW + 1);
        assert!(held(&step, &invoices[1]).await.contains("revoked"));
        let notes = step.notes();
        assert!(
            notes.len() == 1 && notes[0].contains("revoked"),
            "{notes:?}"
        );
        assert_eq!(payments(&ours), 1, "the node was not asked to pay");
        // A lease's last share waits as well, and twice as long.
        let last_asked = NOW + HOLD_SECS + 20;
        let step = check(last_asked).with_owed(true);
        assert!(held(&step, &invoices[1]).await.contains("revoked"));

        // Bound again. The relays are asked again only after the wait, and nothing is said twice.
        publish(Action::Bind, &key, &key, NOW - 10).await;
        let step = check(last_asked + 2 * HOLD_SECS - 10);
        assert!(held(&step, &invoices[1]).await.contains("revoked"));
        assert_eq!(step.notes(), Vec::<String>::new());
        let step = check(last_asked + 2 * HOLD_SECS + 20);
        let state = step.pay_invoice(&invoices[1], 10, 5).await;
        assert!(matches!(state, Ok(PaymentState::Succeeded { .. })));
        assert_eq!(payments(&ours), 2);
        client.shutdown().await;
    }

    /// Strangers' events that name the node fill the page of a relay that gives five at a time.
    /// A lease's last share is paid when a node has no statement at all, so a read that took them
    /// for all the relay holds would pay a node that was revoked.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_flood_on_a_relay_with_small_pages_hides_no_revocation() {
        let key = Keys::generate();
        // After the revocation, and in its own second.
        for flooded in [NOW - 10, NOW - 30] {
            let (ours, theirs) = nodes();
            let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
            let relay = LocalRelay::builder().max_filter_limit(5).build();
            relay.run().await.expect("relay");
            let relays = vec![relay.url().await.to_string()];
            for (action, at) in [(Action::Bind, NOW - 60), (Action::Revoke, NOW - 30)] {
                // The revocation under another key, or it would replace the binding.
                let publisher = match action {
                    Action::Bind => key.clone(),
                    Action::Revoke => Keys::generate(),
                };
                let event = event(&theirs, action, Network::Regtest, &key, &publisher, at);
                relay::publish(&event, &relays).await.expect("publish");
            }
            for _ in 0..10 {
                let junk = EventBuilder::new(Kind::Custom(KIND_NODE_BINDING), "")
                    .tag(Tag::identifier(theirs.id()))
                    .custom_created_at(Timestamp::from(flooded))
                    .finalize(&Keys::generate())
                    .expect("sign");
                relay::publish(&junk, &relays).await.expect("publish");
            }
            let client = relay::connected(&relays).await.expect("connect");
            let step = PayeeCheck::new(
                &ours,
                client.clone(),
                HeldBack::default(),
                Network::Regtest,
                NOW,
            )
            .with_owed(true);
            let why = held(&step, &invoice).await;
            assert!(
                why.contains("revoked") || why.contains("not all be read"),
                "{why}"
            );
            if flooded > NOW - 30 {
                assert!(why.contains("revoked"), "read behind the flood: {why}");
            }
            assert_eq!(payments(&ours), 0);
            client.shutdown().await;
        }
    }

    /// A relay that leaves expired events out only when it has cut its answer to the limit gives an
    /// empty one behind a flood of them, as if it held nothing. What each of the node's keys
    /// published is asked for by itself, so a revocation under a key that the run knows is found
    /// all the same, also when the flood comes from whoever has another of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_flood_hides_no_revocation_under_a_key_that_is_known() {
        let (ours, theirs) = nodes();
        let (key, old) = (Keys::generate(), Keys::generate());
        let says = |action, key: &Keys, at| {
            let event = event(&theirs, action, Network::Regtest, key, key, at);
            (at, event.as_json())
        };
        let expired = flood(&theirs.id(), NOW - 500, 100, &[["expiration", "1"]]);
        let mut flooded = Fake::holding(by(&old, expired));
        flooded.rows.push(says(Action::Revoke, &key, NOW - 600));
        flooded.cuts_first = true;
        let revoked = flooded.client().await;
        let both = [(&old, NOW - 800), (&key, NOW - 700)];
        let bound = Fake::holding(both.map(|(key, at)| says(Action::Bind, key, at)).into());
        let bound = bound.client().await;
        let check = |client: &Client, held: &HeldBack| {
            PayeeCheck::new(&ours, client.clone(), held.clone(), Network::Regtest, NOW)
                .with_owed(true)
        };
        // The keys are known from an earlier look, or the last one from when the lease began.
        let memory = HeldBack::default();
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let state = check(&bound, &memory).pay_invoice(&invoice, 10, 5).await;
        assert!(matches!(state, Ok(PaymentState::Succeeded { .. })));
        let next = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let why = held(&check(&revoked, &memory), &next).await;
        assert!(why.contains("revoked"), "{why}");
        let from_the_start = |node| {
            let step = check(&revoked, &HeldBack::default());
            step.with_seller(Some(key.public_key()), node)
        };
        let why = held(&from_the_start(theirs.id()), &next).await;
        assert!(why.contains("revoked"), "{why}");
        assert_eq!(payments(&ours), 1);
        // That is what finds it: with no key, or another node's, nothing shows that it is there.
        let state = from_the_start(ours.id()).pay_invoice(&next, 10, 5).await;
        assert!(matches!(state, Ok(PaymentState::Succeeded { .. })));
    }

    /// The search by name of some relays can miss that a node is bound again. Its seller is owed the
    /// last share all the same, so a lease asks for what the key of the take published while a
    /// revocation holds that share back. Nothing else is paid by it: a newer revocation could be
    /// missing in the same way.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_seller_bound_again_under_its_key_gets_what_it_is_owed() {
        let (ours, theirs) = nodes();
        let key = Keys::generate();
        let relay = |action, at, finds| {
            let event = event(&theirs, action, Network::Regtest, &key, &key, at);
            let mut relay = Fake::holding(vec![(at, event.as_json())]);
            relay.finds = finds;
            relay.client()
        };
        let revoked = relay(Action::Revoke, NOW - 60, Finds::Its).await;
        let again = relay(Action::Bind, NOW - 30, Finds::Nothing).await;
        // Two steps of a run: one reads the revocation, the next one asks a relay that has the new
        // binding.
        let second = async |owed, node: String| {
            let memory = HeldBack::default();
            let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
            let step = |client: &Client, now| {
                let held = memory.clone();
                PayeeCheck::new(&ours, client.clone(), held, Network::Regtest, now)
                    .with_owed(owed)
                    .with_seller(Some(key.public_key()), node.clone())
            };
            let why = held(&step(&revoked, NOW), &invoice).await;
            assert!(why.contains("revoked"), "{why}");
            let paid = step(&again, NOW + HOLD_SECS + 20);
            let paid = paid.pay_invoice(&invoice, 10, 5).await;
            paid.expect("an answer")
        };
        for (owed, node) in [(false, theirs.id()), (true, ours.id())] {
            let PaymentState::Failed { reason } = second(owed, node).await else {
                panic!("it was paid: {owed}");
            };
            assert!(reason.contains("revoked"), "{reason}");
        }
        assert_eq!(payments(&ours), 0);
        let paid = second(true, theirs.id()).await;
        assert!(matches!(paid, PaymentState::Succeeded { .. }), "{paid:?}");
    }

    /// What was read allows the payment, or shows no binding, but the relay stopped before it had
    /// given all it holds: in the middle of the reading, or when it was asked for what the node's
    /// key published. The reason names the relay.
    #[tokio::test(flavor = "multi_thread")]
    async fn nothing_is_paid_on_half_an_answer() {
        let (ours, theirs) = nodes();
        let key = Keys::generate();
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let at = NOW - 60;
        let bound = event(&theirs, Action::Bind, Network::Regtest, &key, &key, at);
        let bound = (at, bound.as_json());
        let strangers = junk(&theirs.id(), at, 1, &[]);
        // A look at a relay that answers so many requests and refuses the next one, but none after.
        let look = async |holds: &(u64, String), answers, owed| {
            let mut relay = Fake::holding(vec![holds.clone()]);
            relay.ways = [vec![Way::Well; answers], vec![Way::Refuses, Way::Well]].concat();
            let client = relay.client().await;
            let held = HeldBack::default();
            let step = PayeeCheck::new(&ours, client, held, Network::Regtest, NOW);
            let paid = step.with_owed(owed).pay_invoice(&invoice, 10, 5).await;
            paid.expect("an answer")
        };
        let halves = [1, 2, 3, 4].map(|answers| (&bound, answers, false));
        let none = [false, true].map(|owed| (&strangers, 1, owed));
        for (holds, answers, owed) in [&halves[..], &none].concat() {
            let PaymentState::Failed { reason } = look(holds, answers, owed).await else {
                panic!("it was paid after {answers}");
            };
            let half = reason.contains("not all be read (ws://127.0.0.1:");
            assert!(half && reason.contains("enough"), "{answers}: {reason}");
        }
        let PaymentState::Failed { reason } = look(&strangers, 3, false).await else {
            panic!("it was paid without a binding");
        };
        assert!(reason.contains("no binding"), "{reason}");
        assert_eq!(payments(&ours), 0);
        let paid = look(&bound, 5, false).await;
        assert!(matches!(paid, PaymentState::Succeeded { .. }));
    }

    /// A binding can expire while the relays are still asked for the rest. Then it pays nobody.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_binding_that_expires_during_the_look_does_not_count() {
        let (ours, theirs) = nodes();
        let key = Keys::generate();
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        // A look at `NOW` that takes twice as long as `slow`.
        let look = async |expires: u64, slow| {
            let bound = theirs.says(Action::Bind, Network::Regtest, &key, NOW - 60);
            let bound = bound.tag(Tag::expiration(Timestamp::from(expires)));
            let bound = bound.finalize(&key).expect("sign");
            let mut relay = Fake::holding(vec![(NOW - 60, bound.as_json())]);
            relay.slow = slow;
            let (client, held) = (relay.client().await, HeldBack::default());
            let step = PayeeCheck::new(&ours, client, held, Network::Regtest, NOW);
            let paid = step.pay_invoice(&invoice, 10, 5).await;
            paid.expect("an answer")
        };
        for (expires, slow) in [(NOW - 1, 0), (NOW + 1, 1)] {
            let paid = look(expires, Duration::from_secs(slow)).await;
            let PaymentState::Failed { reason } = paid else {
                panic!("it was paid: {expires}");
            };
            assert!(reason.contains("no binding"), "{reason}");
        }
        assert_eq!(payments(&ours), 0);
        let paid = look(NOW + 600, Duration::ZERO).await;
        assert!(matches!(paid, PaymentState::Succeeded { .. }));
    }

    /// A relay that stops in the middle may have shown a revocation first. That stands, also when
    /// it is not read again and the other relays know nothing of it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_revocation_in_half_an_answer_counts() {
        let (ours, theirs) = nodes();
        let (key, stranger) = (Keys::generate(), Keys::generate());
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let says = |action, by: &Keys, at| {
            let event = event(&theirs, action, Network::Regtest, &key, by, at);
            (at, event.as_json())
        };
        let bound = says(Action::Bind, &key, NOW - 60);
        let mut stops = Fake::holding(vec![says(Action::Revoke, &stranger, NOW - 30)]);
        stops.ways = vec![Way::BreaksOff];
        let knows_less = Fake::holding(vec![bound]);
        let memory = HeldBack::default();
        let looks = [(stops, NOW), (knows_less, NOW + HOLD_SECS + 20)];
        for (relay, now) in looks {
            let (client, held_back) = (relay.client().await, memory.clone());
            let step = PayeeCheck::new(&ours, client, held_back, Network::Regtest, now);
            let why = held(&step, &invoice).await;
            assert!(why.contains("revoked"), "{why}");
        }
        assert_eq!(payments(&ours), 0);
    }

    /// Our node cannot make a payment that the relays allow, or it is under way and fails later.
    /// The relays are asked before each try, and that is not at every step for as long as it takes.
    /// The last try comes shortly before the invoice expires.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_payment_our_node_cannot_make_does_not_wear_out_the_relays() {
        let (key, at) = (Keys::generate(), NOW - 60);
        let no_route = PaymentState::Failed {
            reason: "no route".into(),
        };
        for cannot in [
            Ok(no_route.clone()),
            Ok(PaymentState::InFlight),
            Err(BackendError::Unavailable("no answer".into())),
            Err(BackendError::Rejected("no route".into())),
        ] {
            let (ours, theirs) = nodes();
            let invoice = theirs.add_invoice(1_000, 3_600, "").await;
            let invoice = invoice.expect("invoice");
            let bound = event(&theirs, Action::Bind, Network::Regtest, &key, &key, at);
            let relay = Fake::holding(vec![(at, bound.as_json())]);
            let heard = relay.heard.clone();
            let (client, memory) = (relay.client().await, HeldBack::default());
            let pay = async |invoice: &str, now| {
                let (client, memory) = (client.clone(), memory.clone());
                let check = PayeeCheck::new(&ours, client, memory, Network::Regtest, now)
                    .with_seller(Some(key.public_key()), theirs.id());
                let paid = check.pay_invoice(invoice, 10, 5).await;
                (paid, check.notes())
            };
            let step = async |now| pay(&invoice, now).await;
            // A look asks once for all that the node's key published.
            let looks = || {
                let heard = heard.lock().expect("heard");
                let by_key = heard.iter().filter(|m| m.contains("authors"));
                by_key.filter(|m| !m.contains("#d")).count()
            };
            ours.world.lock().expect("world").pays_nothing = Some(cannot.clone());
            let (paid, notes) = step(NOW).await;
            assert_eq!(paid, cannot, "the node's own answer");
            let failed = cannot != Ok(PaymentState::InFlight);
            assert_eq!(notes.len(), usize::from(failed), "{notes:?}");
            let why = |note: &String| note.contains("no route") || note.contains("no answer");
            assert!(notes.iter().all(why), "{notes:?}");

            // An hour of steps. The second try comes soon, and each one after it later than the last.
            let mut tried = vec![NOW];
            for now in (NOW + 5..NOW + 3_600).step_by(5) {
                let (paid, _) = step(now).await;
                if paid == cannot {
                    tried.push(now);
                } else {
                    let paid = format!("{paid:?}");
                    assert!(paid.contains("not sent, the last try "), "{paid}");
                }
                assert!(tried.len() <= 13, "{tried:?}");
            }
            assert!(tried.len() >= 8 && tried[1] <= NOW + 20, "{tried:?}");
            let last = tried.last().expect("a try");
            assert!(*last >= NOW + 3_600 - LAST_TRY_SECS, "{tried:?}");
            let tries = ours.world.lock().expect("world").tries as usize;
            assert_eq!((tries, looks()), (tried.len(), tried.len()));

            // Once our node can make it, it goes out with the next try. Another payment to the same
            // node does not wait for that.
            ours.world.lock().expect("world").pays_nothing = None;
            let another = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
            let (paid, _) = step(NOW + 3_600).await;
            assert!(matches!(paid, Ok(PaymentState::Failed { .. })));
            let (paid, _) = pay(&another, NOW + 3_600).await;
            assert!(matches!(paid, Ok(PaymentState::Succeeded { .. })));
            let (paid, _) = step(NOW + 3_600 + LONGEST_HOLD_SECS).await;
            assert!(matches!(paid, Ok(PaymentState::Succeeded { .. })));
        }
    }

    /// However long a payment waits by then, because of the relays or of our own node, it is tried
    /// once more while its invoice is still good.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_invoice_expires_while_its_payment_only_waits() {
        let (ours, theirs) = nodes();
        let (key, at) = (Keys::generate(), NOW - 60);
        let bound = event(&theirs, Action::Bind, Network::Regtest, &key, &key, at);
        let client = Fake::holding(vec![(at, bound.as_json())]).client().await;
        for of_node in [true, false] {
            let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
            let parsed = Bolt11Invoice::from_str(&invoice).expect("invoice");
            let hash = parsed.payment_hash().to_string();
            let what = if of_node { theirs.id() } else { hash };
            // The longest wait there is: as long as the invoice is good.
            let memory = HeldBack::default();
            for _ in 0..6 {
                memory.wait(&what, NOW, HOLD_SECS, u64::MAX, "the reason");
            }
            let step = |now| {
                let (client, held_back) = (client.clone(), memory.clone());
                PayeeCheck::new(&ours, client, held_back, Network::Regtest, now)
            };
            let last = NOW + 600 - LAST_TRY_SECS;
            let why = held(&step(last - 30), &invoice).await;
            assert!(why.contains("the reason"), "{why}");
            let paid = step(last).pay_invoice(&invoice, 10, 5).await;
            assert!(matches!(paid, Ok(PaymentState::Succeeded { .. })));
        }
    }

    /// A step that waited a long time judges the statements, and counts the wait it sets, by the
    /// time it is when it pays and not by the time it began.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_long_step_goes_by_the_time_it_pays() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let client = relay::connected(&relays).await.expect("connect");
        let (ours, theirs) = nodes();
        let key = Keys::generate();
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        // Dated further ahead of the step's start than a statement may be (600 s).
        for (action, at) in [(Action::Bind, NOW - 60), (Action::Revoke, NOW + 900)] {
            let event = event(&theirs, action, Network::Regtest, &key, &key, at);
            relay::publish(&event, &relays).await.expect("publish");
        }
        let memory = HeldBack::default();
        let network = Network::Regtest;
        let mut step = PayeeCheck::new(&ours, client.clone(), memory.clone(), network, NOW);
        step.began.1 -= Duration::from_secs(1_200);
        assert!(held(&step, &invoice).await.contains("revoked"));
        assert_eq!(payments(&ours), 0);
        let then = NOW + 1_200 + HOLD_SECS - 1;
        assert!(memory.at(&theirs.id(), then, u64::MAX).is_some());
        client.shutdown().await;
    }

    /// Our clock was ahead when the step began and is set right before it pays. A binding from
    /// the future by the right time ends no revocation, and the wait goes by the right time.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_clock_set_back_during_a_step_is_followed() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let client = relay::connected(&relays).await.expect("connect");
        let (ours, theirs) = nodes();
        let key = Keys::generate();
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        // Under two keys: of one key's statements a relay keeps the newest.
        let stranger = Keys::generate();
        for (action, publisher, at) in [
            (Action::Revoke, &stranger, NOW - 30),
            (Action::Bind, &key, NOW + 900),
        ] {
            let event = event(&theirs, action, Network::Regtest, &key, publisher, at);
            relay::publish(&event, &relays).await.expect("publish");
        }
        let memory = HeldBack::default();
        let (network, ahead) = (Network::Regtest, NOW + 1_200);
        let mut step = PayeeCheck::new(&ours, client.clone(), memory.clone(), network, ahead);
        step.began.1 += Duration::from_secs(1_200);
        let why = held(&step, &invoice).await;
        assert!(why.contains("revoked"), "{why}");
        assert_eq!(payments(&ours), 0);
        let then = NOW + HOLD_SECS - 5;
        assert!(memory.at(&theirs.id(), then, u64::MAX).is_some());
        // Had it not been set, that binding would have counted.
        let step = PayeeCheck::new(&ours, client.clone(), HeldBack::default(), network, ahead);
        let state = step.pay_invoice(&invoice, 10, 5).await;
        assert!(matches!(state, Ok(PaymentState::Succeeded { .. })));
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_instances_node_is_paid_only_while_bound_to_the_instance() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let client = relay::connected(&relays).await.expect("connect");
        let (ours, theirs) = nodes();
        let (instance, other) = (Keys::generate(), Keys::generate());
        let bond = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let check = |now| {
            PayeeCheck::new(
                &ours,
                client.clone(),
                HeldBack::default(),
                Network::Regtest,
                now,
            )
            .with_bond_to(instance.public_key(), Some(&theirs.id()))
            // Never loosens what a bond asks.
            .with_owed(true)
        };
        assert!(held(&check(NOW), &bond).await.contains("no binding"));
        for (key, at) in [(&instance, NOW - 60), (&other, NOW - 50)] {
            let event = event(&theirs, Action::Bind, Network::Regtest, key, key, at);
            relay::publish(&event, &relays).await.expect("publish");
        }
        assert!(held(&check(NOW), &bond).await.contains("another key"));
        assert_eq!(payments(&ours), 0);
        let event = event(
            &theirs,
            Action::Bind,
            Network::Regtest,
            &instance,
            &instance,
            NOW - 40,
        );
        relay::publish(&event, &relays).await.expect("publish");
        let state = check(NOW).pay_invoice(&bond, 10, 5).await;
        assert!(matches!(state, Ok(PaymentState::Succeeded { .. })));
        client.shutdown().await;
    }

    #[tokio::test]
    async fn nothing_is_paid_while_the_relays_do_not_answer() {
        let (ours, theirs) = nodes();
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let check = PayeeCheck::new(
            &ours,
            Client::default(),
            HeldBack::default(),
            Network::Regtest,
            NOW,
        )
        .with_owed(true);
        let why = held(&check, &invoice).await;
        assert!(why.contains("could not be looked up"), "{why}");
        assert_eq!(payments(&ours), 0);
        // What is not a payment does not wait for the relays.
        check.node_info().await.expect("info");
        check.reconnect(&theirs.id()).await.expect("forwarded");
    }

    /// A payment that is out is never called unsent, whatever the relays say of its payee now.
    #[tokio::test]
    async fn an_invoice_paid_before_is_answered_with_where_its_payment_stands() {
        let (ours, theirs) = nodes();
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let hash = Bolt11Invoice::from_str(&invoice)
            .expect("invoice")
            .payment_hash()
            .to_string();
        let stands = |state: PaymentState| {
            let mut world = ours.world.lock().expect("world");
            world.payments.insert(hash.clone(), state);
        };
        // No relay to ask: anything not paid yet is held back.
        let check = |held: &HeldBack| {
            PayeeCheck::new(
                &ours,
                Client::default(),
                held.clone(),
                Network::Regtest,
                NOW,
            )
        };
        let paid = PaymentState::Succeeded {
            preimage: "00".repeat(32),
        };
        for out in [PaymentState::InFlight, paid] {
            stands(out.clone());
            let memory = HeldBack::default();
            // Asked for the first time, and again while the payee is held back.
            for _ in 0..2 {
                let step = check(&memory);
                assert_eq!(
                    step.pay_invoice(&invoice, 10, 5).await.ok(),
                    Some(out.clone())
                );
                assert_eq!(step.notes(), Vec::<String>::new());
            }
        }
        // One that failed is a new payment, and waits.
        stands(PaymentState::Failed {
            reason: "no route".into(),
        });
        let step = check(&HeldBack::default());
        assert!(held(&step, &invoice).await.contains("not sent"));
        assert_eq!(step.notes().len(), 1);
        // The node cannot say whether it is out: neither can we.
        ours.world.lock().expect("world").fail_payment_lookups = 1;
        let step = check(&HeldBack::default());
        assert!(matches!(
            step.pay_invoice(&invoice, 10, 5).await,
            Err(BackendError::Unavailable(_))
        ));
        assert_eq!(step.notes().len(), 1);
    }

    /// A lease's last share is paid to a node without any statement, but not to one whose
    /// revocation was read before and is gone from the relays since.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_revocation_once_read_holds_after_the_relays_dropped_it() {
        let (ours, theirs) = nodes();
        let key = Keys::generate();
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let (first, later) = (
            MockRelay::run().await.expect("relay"),
            MockRelay::run().await.expect("relay"),
        );
        let first_urls = vec![first.url().await.to_string()];
        let later_urls = vec![later.url().await.to_string()];
        let publish = |action, at, relays: &[String]| {
            let event = event(&theirs, action, Network::Regtest, &key, &key, at);
            let relays = relays.to_vec();
            async move { relay::publish(&event, &relays).await.expect("publish") }
        };
        publish(Action::Revoke, NOW - 30, &first_urls).await;
        let before = relay::connected(&first_urls).await.expect("connect");
        // A relay that holds nothing of the node, as the first one would after a deletion.
        let after = relay::connected(&later_urls).await.expect("connect");
        let memory = HeldBack::default();
        let check = |client: &Client, held: &HeldBack, now| {
            PayeeCheck::new(&ours, client.clone(), held.clone(), Network::Regtest, now)
                .with_owed(true)
        };
        let why = held(&check(&before, &memory, NOW), &invoice).await;
        assert!(why.contains("revoked"), "{why}");
        let mut now = NOW + LONGEST_HOLD_SECS;
        let why = held(&check(&after, &memory, now), &invoice).await;
        assert!(why.contains("revoked"), "{why}");
        // An older binding does not bring it back; a newer one does.
        publish(Action::Bind, NOW - 60, &later_urls).await;
        now += LONGEST_HOLD_SECS;
        let why = held(&check(&after, &memory, now), &invoice).await;
        assert!(why.contains("revoked"), "{why}");
        assert_eq!(payments(&ours), 0);
        publish(Action::Bind, NOW - 10, &later_urls).await;
        now += LONGEST_HOLD_SECS;
        let state = check(&after, &memory, now)
            .pay_invoice(&invoice, 10, 5)
            .await;
        assert!(matches!(state, Ok(PaymentState::Succeeded { .. })));
        // That ended the revocation: with the newer binding gone from the relays as well, the
        // node has no statement again, and an earned share goes out.
        let empty = MockRelay::run().await.expect("relay");
        let empty = relay::connected(&[empty.url().await.to_string()])
            .await
            .expect("connect");
        let next = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        let state = check(&empty, &memory, now).pay_invoice(&next, 10, 5).await;
        assert!(matches!(state, Ok(PaymentState::Succeeded { .. })));
        for client in [before, after, empty] {
            client.shutdown().await;
        }
    }

    /// Each wait is twice as long as the one before, up to a limit, until the relays allow the
    /// payment. It is over early when our clock goes back, or it could last for as long as that.
    /// So it is when an invoice is about to expire, but not one that was set only then.
    #[test]
    fn a_payment_held_back_again_waits_longer() {
        let held = HeldBack::default();
        let at = |what: &str, now| held.at(what, now, u64::MAX);
        let wait = |what: &str, now, first| held.wait(what, now, first, u64::MAX, "why");
        assert_eq!(at("node", NOW), None);
        let (mut now, why) = (NOW, || Some("why".to_string()));
        for secs in [30, 60, 120, 240, 480, 600, 600] {
            assert_eq!(wait("node", now, HOLD_SECS), secs);
            assert_eq!(at("node", now), why());
            assert_eq!(at("node", now + secs - 1), why());
            assert_eq!(at("node", now - 1), None);
            assert_eq!(at("another", now), None);
            let last = now + 20;
            assert_eq!(held.at("node", last - 1, last), why());
            assert_eq!(held.at("node", last, last), None);
            assert_eq!(held.at("node", now + 29, last), None);
            assert_eq!(held.at("node", now + 29, now), why());
            assert_eq!(held.at("node", now + 29, now - 1), why());
            now += secs;
            assert_eq!(at("node", now), None);
        }
        // What our node has tried waits by itself.
        for secs in [5, 10, 20, 40, 80, 160, 320, 600, 600] {
            assert_eq!(wait("payment", now, RETRY_SECS), secs);
        }
        held.end("node");
        assert_eq!(at("node", now), None);
        assert_eq!(wait("node", now, HOLD_SECS), HOLD_SECS);
        assert_eq!(wait("payment", now, RETRY_SECS), 600);
        // What is told is when it is looked at again, also when that is for the last time.
        for (last, told) in [(601, 600), (599, 599), (1, 1), (0, 600)] {
            let last = now + last;
            let secs = held.wait("payment", now, RETRY_SECS, last, "why");
            assert_eq!(secs, told);
            assert_eq!(held.at("payment", now + secs - 1, last), why());
            assert_eq!(held.at("payment", now + secs, last), None);
        }
    }
}
