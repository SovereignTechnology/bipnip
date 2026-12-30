//! A lease run on relays: brings a run the messages the relays hold for it, saves the run, and
//! sends what it answers.
//!
//! The order within a step is the point of this module:
//!
//! 1. a message is handed to the run, or the run looks at its node (`tick`);
//! 2. the run is saved;
//! 3. only then are its answers sent.
//!
//! So a crash never leaves a message out that the stored run does not know it sent, and a
//! buyer's take ([`launch_buyer`]) never leaves before its preimage is on disk. A failed save
//! stops the step: a run that cannot be saved must not go on.
//!
//! Relays are polled, not subscribed to. A lease moves at the pace of payments and block
//! confirmations, so a few seconds between looks cost nothing, and a poll needs no connection
//! state to get wrong.
//!
//! A link either has a relay connection of its own (one command, one run) or shares the
//! daemon's ([`Link::shared`]): the daemon asks the relays once for all of its runs and hands
//! each link the events addressed to its trade key ([`Link::deliver`]).
//!
//! Only messages a run could act on are asked for: its instance's and, while a seller waits for
//! the preimage, its buyer's, or while a buyer has an invoice to pay, its seller's. Anyone can
//! address a trade key; what strangers write to it is never read. The peer's are asked for by the
//! run's own step ([`Link::poll_peer`]), on the daemon's link too: a round that could not read the
//! instance still finds the preimage.
//!
//! An answer no relay took is owed, not lost. The run is marked and saved, and the next step
//! starts by making the message its state implies again and sending that. What is sent twice
//! does no harm: the instance refuses a step it already recorded, and a run refuses a message
//! it already handled.

use std::collections::{HashSet, VecDeque};

use bipnip_ln::{BackendError, LightningBackend};
use mostro_core::node_binding::Network;
use mostro_core::prelude::Message;
use nostr_sdk::prelude::{
    Client, Event, EventBuilder, EventId, FinalizeEvent, Keys, PublicKey, Timestamp,
};

use super::LeaseStepError;
use super::run::{BuyerRun, BuyerState, Outgoing, RunError, SellerRun};
use super::store::{LeaseStore, StoreError};
use crate::config::{PublishOutcomes, Repeats};
use crate::lease_wire::{self, Incoming, Opened};
use crate::payee::{HeldBack, PayeeCheck};
use crate::relay::{RELAY_TIMEOUT, connected, fetch_mail};
use crate::ring_wire::{self, RingIncoming};

/// A message a poll found, not handled yet.
#[derive(Debug)]
pub struct Received {
    /// The event that carried it.
    pub id: EventId,
    /// When that event says it was made.
    pub at: Timestamp,
    /// The message, and who sent it.
    pub opened: Opened,
}

/// Where a link's events come from.
enum Source {
    /// The link asks the relays itself and owns its connection.
    Own,
    /// The daemon asks for all runs at once; these are the events it last found for this link
    /// and whether that read reached the start of its window, or why it could not ask this
    /// round.
    Shared(Result<(Vec<Event>, bool), String>),
}

/// How many processed event ids to remember per run. A relay resends everything it holds,
/// so without a cap this set grows without bound in a long-lived daemon.
const DONE_CAP: usize = 4096;

/// A bounded set of handled event ids: eviction is oldest-first, and an event evicted
/// before the run ends is at worst processed twice (runs are idempotent over replays).
#[derive(Default)]
struct DoneSet {
    set: HashSet<EventId>,
    order: VecDeque<EventId>,
}

impl DoneSet {
    fn insert(&mut self, id: EventId) {
        if self.set.insert(id) {
            self.order.push_back(id);
            while self.order.len() > DONE_CAP {
                if let Some(oldest) = self.order.pop_front() {
                    self.set.remove(&oldest);
                }
            }
        }
    }
    fn contains(&self, id: &EventId) -> bool {
        self.set.contains(id)
    }
}

/// One run's connection to its instance's relays, under one trade key.
pub struct Link {
    client: Client,
    source: Source,
    identity: Keys,
    trade: Keys,
    instance: PublicKey,
    pow: u8,
    since: Timestamp,
    done: DoneSet,
    /// Which finished leases and ring edges this link writes up as outcomes.
    outcomes: PublishOutcomes,
    /// Whether the last poll read everything the relays hold in its window. Nothing may end
    /// for want of an answer on a round that could not read it all.
    read_complete: bool,
    /// Whether the instance answers an offer or a take sent again with what its first copy
    /// made, so a run may send one again (#115).
    repeats: Repeats,
    /// The payments held back for the payee's binding, from one step to the next.
    held_back: HeldBack,
}

impl std::fmt::Debug for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Link(trade key {})", self.trade.public_key())
    }
}

impl Link {
    /// Connects to `relays`. Messages are read for the `trade` key from `since` (unix seconds)
    /// on; after a restart, pass a time before the run's last save, and the run itself refuses
    /// what it already handled. `pow` is the proof of work the instance asks for.
    pub async fn connect(
        relays: &[String],
        identity: Keys,
        trade: Keys,
        instance: PublicKey,
        pow: u8,
        since: u64,
    ) -> Result<Self, String> {
        Ok(Link {
            client: connected(relays).await?,
            source: Source::Own,
            identity,
            trade,
            instance,
            pow,
            since: Timestamp::from(since),
            done: DoneSet::default(),
            outcomes: PublishOutcomes::default(),
            read_complete: false,
            repeats: Repeats::default(),
            held_back: HeldBack::default(),
        })
    }

    /// A link over a relay connection the daemon owns and shares between its runs. It sends
    /// through that connection and reads only what [`Link::deliver`] hands it.
    pub fn shared(
        client: Client,
        identity: Keys,
        trade: Keys,
        instance: PublicKey,
        pow: u8,
    ) -> Self {
        Link {
            client,
            source: Source::Shared(Ok((Vec::new(), false))),
            identity,
            trade,
            instance,
            pow,
            since: Timestamp::from(0),
            done: DoneSet::default(),
            outcomes: PublishOutcomes::default(),
            read_complete: false,
            repeats: Repeats::default(),
            held_back: HeldBack::default(),
        }
    }

    /// Sets which finished leases and ring edges this link writes up as outcomes
    /// (`[policy] publish_outcomes`; announced channels only unless set).
    pub fn with_outcomes(mut self, outcomes: PublishOutcomes) -> Self {
        self.outcomes = outcomes;
        self
    }

    /// Sets whether the instance answers an offer or a take sent again with what its first copy
    /// made ([`crate::config::InstanceConfig::repeats`]). A link starts with
    /// [`Repeats::Once`]: each offer or take goes once.
    pub fn with_repeats(mut self, repeats: Repeats) -> Self {
        self.repeats = repeats;
        self
    }

    /// As [`Link::with_repeats`], for a link already made: the daemon sets it before each step
    /// from what the instance's info event last said.
    pub fn set_repeats(&mut self, repeats: Repeats) {
        self.repeats = repeats;
    }

    /// Signs `builder` with our liquidity identity and publishes it. For outcomes.
    pub async fn publish_signed(&self, builder: EventBuilder) -> Result<(), String> {
        let event = builder
            .finalize(&self.identity)
            .map_err(|e| format!("cannot sign: {e}"))?;
        self.publish(&event).await
    }

    /// Hands a shared link what the relays now hold for its trade key, and whether that read
    /// reached the start of its window. The next poll reads from this, skipping what is marked
    /// done. Nothing happens on a link with a connection of its own.
    pub fn deliver(&mut self, events: Vec<Event>, complete: bool) {
        if let Source::Shared(inbox) = &mut self.source {
            *inbox = Ok((events, complete));
        }
    }

    /// Tells a shared link the daemon could not ask the relays this round: its next poll fails
    /// with `error`, as a link with its own connection does, so nothing that waits for a fetch
    /// that worked happens on this round (an offer's expiry, #98). Nothing happens on a link with
    /// a connection of its own.
    pub fn deliver_failed(&mut self, error: String) {
        if let Source::Shared(inbox) = &mut self.source {
            *inbox = Err(error);
        }
    }

    /// Whether the last poll read everything the relays hold for this trade key in its window.
    /// False after a failed read, and after a read that ran out of pages (a flood may have
    /// pushed an answer back).
    pub fn read_complete(&self) -> bool {
        self.read_complete
    }

    /// `backend` as a step of this link's run at `now` is to pay with it: a payment goes out
    /// only to a node whose binding still stands on the relays ([`PayeeCheck`]).
    pub fn check_payees<'a>(
        &self,
        backend: &'a dyn LightningBackend,
        network: Network,
        now: u64,
    ) -> PayeeCheck<'a> {
        PayeeCheck::new(
            backend,
            self.client.clone(),
            self.held_back.clone(),
            network,
            now,
        )
    }

    /// The trade key this link reads for.
    pub fn trade_pubkey(&self) -> PublicKey {
        self.trade.public_key()
    }

    /// Our liquidity identity, the key our node is bound to.
    pub fn identity(&self) -> &Keys {
        &self.identity
    }

    async fn publish(&self, event: &Event) -> Result<(), String> {
        match tokio::time::timeout(RELAY_TIMEOUT, self.client.send_event(event)).await {
            Err(_) => Err("no relay answered in time".into()),
            Ok(Err(e)) => Err(format!("publish: {e}")),
            Ok(Ok(output)) if output.success.is_empty() => {
                Err(format!("no relay accepted the event: {:?}", output.failed))
            }
            Ok(Ok(_)) => Ok(()),
        }
    }

    /// Wraps a message for its receiver and sends it. `Ok` means at least one relay took it.
    /// The error names relays and their reasons, never the message.
    pub async fn send(&self, outgoing: &Outgoing) -> Result<(), String> {
        let event = outgoing
            .seal(&self.identity, &self.trade, self.instance, self.pow)
            .map_err(|e| e.to_string())?;
        self.publish(&event).await
    }

    /// Wraps a message for the instance and sends it. For runs whose every message goes to the
    /// instance (rings). A lease preimage is refused here as everywhere.
    pub async fn send_to_instance(&self, message: &Message) -> Result<(), String> {
        let event = lease_wire::seal_for_instance(
            message,
            &self.identity,
            &self.trade,
            self.instance,
            self.pow,
        )
        .map_err(|e| e.to_string())?;
        self.publish(&event).await
    }

    /// The events of our instance's that the relays hold for our trade key and that are not
    /// marked done, oldest first. [`Link::read_complete`] then says whether that was all.
    async fn fresh(&mut self) -> Result<Vec<Event>, String> {
        self.read_complete = false;
        let (mut fresh, complete): (Vec<Event>, bool) = match &self.source {
            Source::Shared(Err(e)) => return Err(e.clone()),
            Source::Shared(Ok((inbox, complete))) => (
                inbox
                    .iter()
                    .filter(|event| !self.done.contains(&event.id))
                    .cloned()
                    .collect(),
                *complete,
            ),
            Source::Own => {
                let us = [self.trade.public_key()];
                let paged = fetch_mail(&self.client, self.instance, us, self.since).await?;
                (
                    paged
                        .events
                        .into_iter()
                        .filter(|event| !self.done.contains(&event.id))
                        .collect(),
                    paged.complete,
                )
            }
        };
        fresh.sort_by_key(|event| (event.created_at, event.id));
        self.read_complete = complete;
        Ok(fresh)
    }

    /// Our instance's messages the relays hold for our trade key that are not marked done, oldest
    /// first. Events that are not for us, or do not open as a lease message, are marked done and
    /// skipped.
    pub async fn poll(&mut self) -> Result<Vec<Received>, String> {
        let fresh = self.fresh().await?;
        Ok(self.opened(fresh))
    }

    /// As [`Link::poll`], for what `peer`, the lease peer's trade key, wrote to ours. The relays
    /// are asked here and now, on the daemon's link too: a peer is known, and waited for, only in
    /// the middle of a run's own step. [`Link::read_complete`] is about the instance's messages
    /// and stays as it is: nothing ends for want of a peer's.
    pub async fn poll_peer(&mut self, peer: PublicKey) -> Result<Vec<Received>, String> {
        let us = [self.trade.public_key()];
        let mut fresh = fetch_mail(&self.client, peer, us, self.since).await?.events;
        fresh.retain(|event| !self.done.contains(&event.id));
        Ok(self.opened(fresh))
    }

    fn opened(&mut self, events: Vec<Event>) -> Vec<Received> {
        let mut received = Vec::new();
        for event in events {
            match lease_wire::open(&event, &self.trade) {
                Ok(Some(opened)) => received.push(Received {
                    id: event.id,
                    at: event.created_at,
                    opened,
                }),
                Ok(None) | Err(_) => {
                    self.done.insert(event.id);
                }
            }
        }
        received
    }

    /// As [`Link::poll`], for a ring run: the ring messages waiting for our trade key, each with
    /// its event id and the key that authored it.
    pub async fn poll_ring(&mut self) -> Result<Vec<(EventId, RingIncoming, PublicKey)>, String> {
        let mut received = Vec::new();
        for event in self.fresh().await? {
            match ring_wire::open(&event, &self.trade) {
                Ok(Some((incoming, sender))) => received.push((event.id, incoming, sender)),
                Ok(None) | Err(_) => {
                    self.done.insert(event.id);
                }
            }
        }
        Ok(received)
    }

    /// Marks an event as handled: later polls skip it.
    pub fn mark_done(&mut self, id: EventId) {
        self.done.insert(id);
    }

    /// Disconnects from the relays, if the connection is this link's own.
    pub async fn close(self) {
        if matches!(self.source, Source::Own) {
            self.client.shutdown().await;
        }
    }
}

/// What one step did.
#[derive(Debug, Default)]
pub struct StepReport {
    /// Messages the run acted on.
    pub handled: usize,
    /// Answers sent.
    pub sent: usize,
    /// What did not work: a poll that failed, a message the run refused, an answer no relay
    /// took. Never holds message contents.
    pub problems: Vec<String>,
}

impl StepReport {
    /// Tells of an `error` of our node, unless this step has told of it already.
    pub fn node_error(&mut self, error: &impl std::fmt::Display) {
        let error = error.to_string();
        let error = error.strip_prefix("node: ").unwrap_or(&error);
        if !self.problems.iter().any(|told| told.contains(error)) {
            self.problems.push(format!("node: {error}"));
        }
    }

    /// What to tell the operator after a launch. When the first message reached no relay: that
    /// it will be sent again, and why. Once it went out: each problem on its own, a run not saved
    /// after its message went out, say, which still runs (#93).
    pub fn launch_notes(&self, what: &str) -> Vec<String> {
        if self.sent == 0 {
            vec![format!(
                "note: {what} reached no relay yet and will be sent again ({})",
                self.problems.join("; ")
            )]
        } else {
            self.problems
                .iter()
                .map(|problem| format!("note: {what}: {problem}"))
                .collect()
        }
    }
}

/// Sends each message; true when every one reached a relay.
async fn send_all(link: &Link, outgoing: &[Outgoing], report: &mut StepReport) -> bool {
    let mut all_sent = true;
    for message in outgoing {
        match link.send(message).await {
            Ok(()) => report.sent += 1,
            Err(e) => {
                all_sent = false;
                report.problems.push(format!("not sent: {e}"));
            }
        }
    }
    all_sent
}

/// Whether a refused message should be looked at again: one that came too early may fit later
/// (relays do not promise an order, and a completion invoice can arrive before our node agrees
/// the lease is over), a payment our node could not make now may go through later, and a node that
/// gave an error may answer the next time. A buyer sends its preimage once: lost to such an error,
/// it would leave the seller unpaid.
fn retry_later(error: &RunError) -> bool {
    matches!(
        error,
        RunError::OutOfOrder(_)
            | RunError::PaymentFailed(_)
            | RunError::Step(LeaseStepError::Node(_))
    )
}

/// The error of our node that a message is looked at again for, if it was one. The run does not
/// say it anywhere else, so it goes in the step's report.
fn node_failed(error: &RunError) -> Option<&BackendError> {
    match error {
        RunError::Step(LeaseStepError::Node(e)) => Some(e),
        _ => None,
    }
}

/// Saves a seller's new run, then sends its offer at `now` (unix seconds). If no relay takes it,
/// the run is saved again as owing it, and the next step sends it. If one does, the run is saved
/// with when, so the offer goes out again only after the wait ([`SellerRun::send_again_due`]).
/// Fails only when the first save fails: once the offer may be out, the run must stay with the
/// caller, so a failed save after it is a problem in the report, and the run, which knows what
/// was sent, is saved again when it next changes.
pub async fn launch_seller(
    run: &mut SellerRun,
    offer: &Outgoing,
    link: &Link,
    store: &LeaseStore,
    now: u64,
) -> Result<StepReport, StoreError> {
    store.save_seller(run)?;
    let mut report = StepReport::default();
    if send_all(link, std::slice::from_ref(offer), &mut report).await {
        run.note_sent(now);
    } else {
        run.set_unsent(true);
    }
    if let Err(e) = store.save_seller(run) {
        report
            .problems
            .push(format!("not saved after sending: {e}"));
    }
    Ok(report)
}

/// Saves a buyer's new run, preimage included, then sends its take. If no relay takes it, the
/// run is saved again as owing it, and the next step sends it. Fails only when the first save
/// fails, as [`launch_seller`].
pub async fn launch_buyer(
    run: &mut BuyerRun,
    take: &Outgoing,
    link: &Link,
    store: &LeaseStore,
) -> Result<StepReport, StoreError> {
    store.save_buyer(run)?;
    let mut report = StepReport::default();
    if !send_all(link, std::slice::from_ref(take), &mut report).await {
        run.set_unsent(true);
        if let Err(e) = store.save_buyer(run) {
            report
                .problems
                .push(format!("not saved after sending: {e}"));
        }
    }
    Ok(report)
}

/// One step of a seller's run at `now` (unix seconds): the messages waiting on the relays, then
/// a look at the node. Fails only when the run cannot be saved.
pub async fn step_seller(
    run: &mut SellerRun,
    link: &mut Link,
    backend: &dyn LightningBackend,
    store: &LeaseStore,
    now: u64,
) -> Result<StepReport, StoreError> {
    run.set_held(store.held().clone());
    let mut report = StepReport::default();
    // What the state owes goes out again when no relay took it, and also when a relay did but
    // the lease has not moved on for a while: the instance may have been down when it came, and
    // then never reads it (#72).
    if run.unsent() || run.send_again_due(now, link.repeats()) {
        match run.pending() {
            Ok(owed) => {
                if send_all(link, &owed, &mut report).await {
                    run.set_unsent(false);
                    run.note_sent(now);
                    store.save_seller(run)?;
                }
            }
            Err(e) => report.problems.push(format!("cannot send again: {e}")),
        }
    }
    // A read that failed says so and brings nothing; the buyer's messages below are another read.
    let polled = link.poll().await;
    let mut waiting = VecDeque::from(polled.unwrap_or_else(|e| {
        report.problems.push(e);
        Vec::new()
    }));
    let mut asked = None;
    let mut node_errors = Vec::new();
    loop {
        // The buyer's messages, as soon as we wait for one and know whom to ask: that may be only
        // since the message just handled. They are read before the look at our node below, which
        // gives the payment back when its lock runs out without a preimage. What waits is
        // handled in the order it was sent, whoever sent it.
        let peer = run.awaited_peer().filter(|peer| *peer != link.instance);
        if let Some(peer) = peer.filter(|peer| asked != Some(*peer)) {
            asked = Some(peer);
            match link.poll_peer(peer).await {
                Ok(theirs) => {
                    waiting.extend(theirs);
                    let in_order = waiting.make_contiguous();
                    in_order.sort_by_key(|message| (message.at, message.id));
                }
                Err(e) => report.problems.push(format!("the buyer's messages: {e}")),
            }
        }
        let Some(message) = waiting.pop_front() else {
            break;
        };
        let Opened {
            incoming, sender, ..
        } = message.opened;
        match run.on_message(incoming, &sender, backend, now).await {
            Ok(outgoing) => {
                // A new answer replaces whatever was owed before it. A message that
                // needs none (a late answer to an offer sent again) leaves it owed.
                if !outgoing.is_empty() {
                    run.set_unsent(false);
                }
                store.save_seller(run)?;
                link.mark_done(message.id);
                report.handled += 1;
                report.problems.extend(run.take_note());
                if !send_all(link, &outgoing, &mut report).await {
                    run.set_unsent(true);
                    store.save_seller(run)?;
                } else if (outgoing.iter()).any(|sent| matches!(sent, Outgoing::ToInstance(_))) {
                    run.note_sent(now);
                    store.save_seller(run)?;
                }
            }
            Err(e) => {
                // A refusal can still change the run (a refused offer ends it).
                store.save_seller(run)?;
                node_errors.extend(node_failed(&e).cloned());
                if !retry_later(&e) {
                    link.mark_done(message.id);
                    report.problems.push(format!("refused a message: {e}"));
                }
            }
        }
    }
    // Only after a fetch that worked and read its whole window, and after what it brought: an
    // unanswered offer must not end on a round that could not read its answer (#83), nor an
    // untaken one on a round that could not read a take (#98), nor on one where a flood left
    // older events unread.
    if link.read_complete() && run.expire_unanswered(now) {
        store.save_seller(run)?;
    }
    if run.give_up_cancel(now) {
        store.save_seller(run)?;
    }
    match run.step(backend, now, &|run| store.save_seller(run)).await {
        Err(RunError::Store(e)) => return Err(e),
        Ok(outgoing) => {
            store.save_seller(run)?;
            if !send_all(link, &outgoing, &mut report).await {
                run.set_unsent(true);
                store.save_seller(run)?;
            } else if !outgoing.is_empty() {
                run.note_sent(now);
                store.save_seller(run)?;
            }
        }
        Err(e) => {
            // What it learned before the node failed is kept: that a bond claim was paid, say, or
            // when the time to claim one began.
            store
                .save_seller(run)
                .map_err(|save| save.after_node_error(&e))?;
            report.problems.push(format!("node: {e}"));
        }
    }
    // After the look at our node, which may have failed the same way: told once.
    for e in &node_errors {
        report.node_error(e);
    }
    if run.outcome_owed() {
        let done = match (link.outcomes.allows(run.announced()), run.outcome_event()) {
            (true, Some(Ok(builder))) => publish_outcome(link, builder, &mut report).await,
            (true, Some(Err(e))) => {
                report.problems.push(format!("outcome: {e}"));
                true
            }
            _ => true,
        };
        if done {
            run.set_outcome_sent();
            store.save_seller(run)?;
        }
    }
    Ok(report)
}

/// Reads what the seller sent the buyer itself, while the run still waits to hear from it. False
/// when there was nobody to ask for.
async fn hear_seller(run: &mut BuyerRun, link: &mut Link, report: &mut StepReport) -> bool {
    let Some(seller) = run.awaited_peer().filter(|peer| *peer != link.instance) else {
        return false;
    };
    match link.poll_peer(seller).await {
        Err(e) => report.problems.push(format!("the seller's messages: {e}")),
        Ok(theirs) => {
            for message in theirs {
                match run.on_seller_message(&message.opened) {
                    Ok(()) => report.handled += 1,
                    Err(e) => report.problems.push(format!("refused a message: {e}")),
                }
                link.mark_done(message.id);
            }
        }
    }
    true
}

/// One step of a buyer's run at `now` (unix seconds): the messages waiting on the relays, then
/// a look at the node. Fails only when the run cannot be saved.
pub async fn step_buyer(
    run: &mut BuyerRun,
    link: &mut Link,
    backend: &dyn LightningBackend,
    store: &LeaseStore,
    now: u64,
) -> Result<StepReport, StoreError> {
    run.set_held(store.held().clone());
    let mut report = StepReport::default();
    // Every payment of this step looks at its payee's binding first.
    let checked = link
        .check_payees(backend, run.contract().network, now)
        .with_bond_to(run.instance(), run.instance_node())
        .with_seller(run.seller_key(), run.contract().seller_node.to_string());
    if run.unsent() {
        match run.pending(&checked).await {
            Ok(owed) => {
                if send_all(link, &owed, &mut report).await {
                    run.set_unsent(false);
                    store.save_buyer(run)?;
                }
            }
            Err(e) => report.problems.push(format!("cannot send again: {e}")),
        }
    }
    match link.poll().await {
        Err(e) => report.problems.push(e),
        Ok(mut received) => {
            // That the lease is canceled comes first: the seller's invoice, read again after a try
            // that failed, is not paid for a lease that is already over.
            received.sort_by_key(|m| !matches!(m.opened.incoming, Incoming::Canceled { .. }));
            // Once a step, however many invoices wait: the instance says how many there are and
            // whose messages these are, and every run waits until this step is over.
            let mut heard = false;
            for message in received {
                let Opened {
                    incoming, sender, ..
                } = message.opened;
                if matches!(incoming, Incoming::UpfrontInvoice { .. }) {
                    if !heard {
                        heard = hear_seller(run, link, &mut report).await;
                    }
                    // Before this one is paid: by what the seller has shown, a run that stops while
                    // it pays knows afterwards that the payment is its own.
                    store.save_buyer(run)?;
                }
                match run.on_message(incoming, &sender, &checked, now).await {
                    Ok(outgoing) => {
                        // As for the seller: only a new answer replaces what was owed.
                        if !outgoing.is_empty() {
                            run.set_unsent(false);
                        }
                        store.save_buyer(run)?;
                        link.mark_done(message.id);
                        report.handled += 1;
                        if !send_all(link, &outgoing, &mut report).await {
                            run.set_unsent(true);
                            store.save_buyer(run)?;
                        }
                    }
                    Err(e) => {
                        store.save_buyer(run)?;
                        if let Some(e) = node_failed(&e) {
                            report.node_error(e);
                        }
                        if !retry_later(&e) {
                            link.mark_done(message.id);
                            report.problems.push(format!("refused a message: {e}"));
                        }
                    }
                }
            }
        }
    }
    // Only now: a message of this step may have made the lease active, and its last share due.
    let checked = checked.with_owed(run.state() == BuyerState::Active);
    let ticked = run.tick(&checked, now).await;
    report.problems.extend(checked.notes());
    match ticked {
        Ok(outgoing) => {
            store.save_buyer(run)?;
            if !send_all(link, &outgoing, &mut report).await {
                run.set_unsent(true);
                store.save_buyer(run)?;
            }
        }
        Err(e) => report.node_error(&e),
    }
    if run.outcome_owed() {
        let done = match (link.outcomes.allows(run.announced()), run.outcome_event()) {
            (true, Some(Ok(builder))) => publish_outcome(link, builder, &mut report).await,
            (true, Some(Err(e))) => {
                report.problems.push(format!("outcome: {e}"));
                true
            }
            _ => true,
        };
        if done {
            run.set_outcome_sent();
            store.save_buyer(run)?;
        }
    }
    Ok(report)
}

/// Publishes an outcome; true once a relay took it. A failure is told and tried on the next
/// step: the event is dated when the run ended, so it is the same event every time.
pub(crate) async fn publish_outcome(
    link: &Link,
    builder: EventBuilder,
    report: &mut StepReport,
) -> bool {
    match link.publish_signed(builder).await {
        Ok(()) => true,
        Err(e) => {
            report
                .problems
                .push(format!("outcome not published yet: {e}"));
            false
        }
    }
}

impl Link {
    /// Which finished leases and ring edges this link writes up as outcomes.
    pub fn outcomes(&self) -> PublishOutcomes {
        self.outcomes
    }

    /// Whether a run may send its offer or its take to the instance again ([`Repeats`]).
    pub fn repeats(&self) -> Repeats {
        self.repeats
    }

    /// The instance this link talks to.
    pub fn instance(&self) -> PublicKey {
        self.instance
    }
}
