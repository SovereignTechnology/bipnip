//! Whole leases over a relay: both agents poll, save and send through [`Link`], and a small
//! stand-in instance relays between them the way `bipnipd` does.

use std::collections::HashSet;
use std::path::PathBuf;
use std::str::FromStr;

use bipnip_ln::{BackendError, HoldState, LightningBackend, PaymentState};
use lightning_invoice::Bolt11Invoice;
use mostro_core::bond::BOND_CLAIM_WINDOW_SECS;
use mostro_core::node_binding::Network;
use mostro_core::prelude::{Action, Message, Payload, Peer, unwrap_message_nip44};
use nostr_sdk::local_relay::LocalRelay;
use nostr_sdk::prelude::{
    Client, Event, EventBuilder, EventId, Filter, FinalizeEvent, Keys, Kind, PublicKey,
};

use super::super::{NOW, Node, secret};
use super::{
    BOND, BUYER, BindingAction, BondTerms, SELLER, Stage, bond_invoice, owed_a_bond, to_instance,
};
use crate::config::Repeats;
use crate::lease::SELLER_CANCEL_MARGIN_BLOCKS;
use crate::lease::link::{Link, Received, launch_buyer, launch_seller, step_buyer, step_seller};
use crate::lease::run::{
    BuyerRun, BuyerState, OFFER_ANSWER_GRACE_SECS, Outgoing, SellerRun, SellerState,
};
use crate::lease::store::LeaseStore;
use crate::lease_wire::{self, Incoming};
use crate::payee::HOLD_SECS;
use crate::relay::connected;
use crate::statements::tests::{Fake, flood};

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("bipnip-link-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
}

/// The part of an instance a lease needs: it gives the offer an id and relays.
struct Relayer {
    keys: Keys,
    client: Client,
    done: HashSet<EventId>,
    order_id: uuid::Uuid,
    seller: Option<PublicKey>,
    buyer: Option<PublicKey>,
    /// Every action that reached the instance.
    saw: Vec<Action>,
    /// Whether the seller is told the buyer's trade key with the take, as `bipnipd` does.
    names_the_buyer: bool,
}

impl Relayer {
    async fn send(&self, to: PublicKey, message: Message) {
        let event = lease_wire::seal_for_peer(&message, &self.keys, to).expect("seal");
        self.client.send_event(&event).await.expect("send");
    }

    fn peer_key(&self, of: PublicKey) -> Message {
        Message::new_order(
            Some(self.order_id),
            None,
            None,
            Action::TradePubkey,
            Some(Payload::Peer(Peer::new(of.to_hex(), None))),
        )
    }

    /// Everything waiting for the instance goes unread, as for an instance that was down when it
    /// came: `bipnipd` reads from the present on after a restart, and refuses a request older
    /// than ten seconds (#72). Returns how many messages were missed.
    async fn miss(&mut self) -> usize {
        let filter = Filter::new()
            .kind(Kind::PrivateDirectMessage)
            .pubkey(self.keys.public_key());
        let events = self
            .client
            .fetch_events(filter)
            .timeout(std::time::Duration::from_secs(5))
            .await
            .expect("fetch");
        events
            .iter()
            .filter(|event| self.done.insert(event.id))
            .count()
    }

    async fn step(&mut self) {
        let filter = Filter::new()
            .kind(Kind::PrivateDirectMessage)
            .pubkey(self.keys.public_key());
        let events = self
            .client
            .fetch_events(filter)
            .timeout(std::time::Duration::from_secs(5))
            .await
            .expect("fetch");
        let mut fresh: Vec<_> = events
            .iter()
            .filter(|event| !self.done.contains(&event.id))
            .cloned()
            .collect();
        fresh.sort_by_key(|event| (event.created_at, event.id));
        for event in fresh {
            self.done.insert(event.id);
            let opened = unwrap_message_nip44(&event, &self.keys)
                .expect("unwrap")
                .expect("for the instance");
            let kind = opened.message.get_inner_message_kind().clone();
            self.saw.push(kind.action.clone());
            let relayed = Message::new_order(
                Some(self.order_id),
                None,
                None,
                kind.action.clone(),
                kind.payload.clone(),
            );
            match kind.action {
                Action::LeaseOffer => {
                    self.seller = Some(opened.sender);
                    let echo = Message::new_order(
                        Some(self.order_id),
                        kind.request_id,
                        None,
                        Action::LeaseOffer,
                        kind.payload.clone(),
                    );
                    self.send(opened.sender, echo).await;
                }
                Action::TakeLease => {
                    let seller = self.seller.expect("an offer first");
                    self.buyer = Some(opened.sender);
                    self.send(seller, relayed).await;
                    if self.names_the_buyer {
                        self.send(seller, self.peer_key(opened.sender)).await;
                    }
                    self.send(opened.sender, self.peer_key(seller)).await;
                }
                Action::LeaseInvoice | Action::LeaseChannelOpened | Action::LeaseActive => {
                    assert_eq!(Some(opened.sender), self.seller, "only the seller");
                    self.send(self.buyer.expect("a take first"), relayed).await;
                }
                other => panic!("the instance was sent {other:?}"),
            }
        }
    }
}

/// Publishes what `node` says of `key` at `at`, under that key.
async fn publish(relays: &[String], node: &Node, action: BindingAction, key: &Keys, at: u64) {
    let event = node.says(action, Network::Regtest, key, at);
    let event = event.finalize(key).expect("sign");
    let sent = crate::relay::publish(&event, relays).await;
    sent.expect("publish");
}

/// `message` from the instance to the buyer, dated `at`.
fn to_buyer(stage: &Stage, message: &Message, at: u64) -> Event {
    let event = lease_wire::seal_for_peer(message, &stage.instance, stage.buyer.trade.public_key())
        .expect("seal");
    EventBuilder::new(event.kind, event.content)
        .tags(event.tags)
        .custom_created_at(at.into())
        .finalize(&stage.instance)
        .expect("sign")
}

/// A stage on a relay: the instance and both agents' links and stores.
struct Wired {
    stage: Stage,
    relays: Vec<String>,
    _relay: LocalRelay,
    instance: Relayer,
    seller_store: LeaseStore,
    buyer_store: LeaseStore,
    started: u64,
}

impl Wired {
    async fn new(name: &str) -> Self {
        let wired = Self::on(name, LocalRelay::builder().build()).await;
        // A buyer pays a node only while the relays hold its binding.
        wired.seller_says(BindingAction::Bind, NOW - 60).await;
        wired
    }

    /// The same without the seller's binding, on a relay of the test's own making (one with a
    /// write policy).
    async fn on(name: &str, relay: LocalRelay) -> Self {
        relay.run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let stage = Stage::new();
        let instance = Relayer {
            keys: stage.instance.clone(),
            client: connected(&relays).await.expect("connect"),
            done: HashSet::new(),
            order_id: stage.order_id,
            seller: None,
            buyer: None,
            saw: Vec::new(),
            names_the_buyer: true,
        };
        Wired {
            seller_store: LeaseStore::open(&dir(&format!("{name}-seller"))).expect("store"),
            buyer_store: LeaseStore::open(&dir(&format!("{name}-buyer"))).expect("store"),
            stage,
            relays,
            _relay: relay,
            instance,
            started: now() - 60,
        }
    }

    /// Publishes what the seller's node says of the seller at `at`.
    async fn seller_says(&self, action: BindingAction, at: u64) {
        let (node, key) = (&self.stage.seller_node, &self.stage.seller.identity);
        publish(&self.relays, node, action, key, at).await;
    }

    /// The buyer's link as the daemon has it, which reads only what it is given, asking `client`
    /// for the rest.
    fn given_link(stage: &Stage, client: Client) -> Link {
        Link::shared(
            client,
            stage.buyer.identity.clone(),
            stage.buyer.trade.clone(),
            stage.instance_key(),
            0,
        )
    }

    async fn seller_link(&self) -> Link {
        Link::connect(
            &self.relays,
            self.stage.seller.identity.clone(),
            self.stage.seller.trade.clone(),
            self.stage.instance_key(),
            0,
            self.started,
        )
        .await
        .expect("link")
        .with_repeats(Repeats::Answered)
    }

    async fn buyer_link(&self) -> Link {
        Link::connect(
            &self.relays,
            self.stage.buyer.identity.clone(),
            self.stage.buyer.trade.clone(),
            self.stage.instance_key(),
            0,
            self.started,
        )
        .await
        .expect("link")
        .with_repeats(Repeats::Answered)
    }

    /// Confirms whatever channel the seller has opened.
    fn confirm_channels(&self) {
        let mut world = self.stage.world.lock().expect("world");
        for channel in world.channels.iter_mut() {
            channel.confirmations = 3;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_seller_stopped_while_its_node_is_asked_is_stored_as_such() {
    // #154: the step never ends, and the file must know of the open all the same.
    let wired = Wired::new("unanswered").await;
    let (stage, store) = (&wired.stage, &wired.seller_store);
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let mut link = wired.seller_link().await;
    stage.world.lock().expect("world").silent_opens = true;
    let asked = || stage.world.lock().expect("world").opens_asked;
    tokio::select! {
        () = async {
            for at in NOW..NOW + 5 {
                let step = step_seller(&mut seller, &mut link, &stage.seller_node, store, at);
                step.await.expect("step");
            }
        } => panic!("the node was not asked"),
        () = async {
            while asked() == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        } => {}
    }
    // The agent stops there: what goes on is what the file says.
    drop(seller);
    stage.world.lock().expect("world").silent_opens = false;
    let mut stored = store.load().expect("load").sellers.remove(0);
    assert_eq!(stored.state(), SellerState::Opening);
    let at = NOW + 700;
    let report = step_seller(&mut stored, &mut link, &stage.seller_node, store, at)
        .await
        .expect("step");
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert_eq!(asked(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_runs_over_a_relay_and_survives_both_agents_restarting() {
    let mut wired = Wired::new("restart").await;
    let stage_now = super::super::NOW;

    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    let report = launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    assert_eq!((report.sent, report.problems.len()), (1, 0));

    // The seller waits for its order id.
    for _ in 0..20 {
        wired.instance.step().await;
        step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            stage_now,
        )
        .await
        .expect("step");
        if seller.state() == SellerState::Open {
            break;
        }
    }
    assert_eq!(seller.state(), SellerState::Open);

    let (mut buyer, take) = BuyerRun::take(
        &wired.stage.buyer_node,
        wired.stage.instance_key(),
        wired.stage.take_request(),
        BUYER,
        stage_now,
    )
    .await
    .expect("take");
    let mut buyer_link = wired.buyer_link().await;
    launch_buyer(&mut buyer, &take, &buyer_link, &wired.buyer_store)
        .await
        .expect("launch");
    // On disk before anything else happens, preimage included.
    assert_eq!(wired.buyer_store.load().expect("load").buyers.len(), 1);

    let mut restarted = (false, false);
    for round in 0..60 {
        wired.instance.step().await;
        let report = step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            stage_now,
        )
        .await
        .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        wired.instance.step().await;
        let report = step_buyer(
            &mut buyer,
            &mut buyer_link,
            &wired.stage.buyer_node,
            &wired.buyer_store,
            stage_now,
        )
        .await
        .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        wired.confirm_channels();

        // Each agent dies once in the middle: its run comes back from disk, on a new link
        // that sees every message again and acts on none of them twice.
        if !restarted.0 && seller.state() == SellerState::Opening {
            seller_link.close().await;
            seller = wired
                .seller_store
                .load()
                .expect("load")
                .sellers
                .pop()
                .expect("the seller's run");
            seller_link = wired.seller_link().await;
            restarted.0 = true;
        }
        if !restarted.1 && buyer.state() == BuyerState::Verifying {
            buyer_link.close().await;
            buyer = wired
                .buyer_store
                .load()
                .expect("load")
                .buyers
                .pop()
                .expect("the buyer's run");
            buyer_link = wired.buyer_link().await;
            restarted.1 = true;
        }
        if seller.state() == SellerState::Active && buyer.state() == BuyerState::Active {
            break;
        }
        assert!(round < 59, "the lease did not finish: {seller:?} {buyer:?}");
    }
    assert_eq!(restarted, (true, true));
    assert_eq!(wired.stage.channels(), 1);
    assert!(matches!(
        wired.stage.payment(&buyer).await,
        PaymentState::Succeeded { .. }
    ));
    assert_eq!(wired.stage.hold_state(&buyer).await, HoldState::Settled);

    // The instance relayed everything but the preimage, which it never saw.
    assert_eq!(
        wired.instance.saw,
        vec![
            Action::LeaseOffer,
            Action::TakeLease,
            Action::LeaseInvoice,
            Action::LeaseChannelOpened,
            Action::LeaseActive,
        ]
    );
}

/// An unanswered offer ends on a step an hour past the offer's expiry, not at the expiry (#83).
/// The hour is for an answer sent in time that reaches us late: a relay that is down reads as an
/// empty fetch, not a failed one (measured on the mock relay), so only the grace covers it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unanswered_offer_ends_on_a_step_an_hour_past_its_expiry() {
    let wired = Wired::new("unanswered").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    let expires_at = wired.stage.offer.expires_at;
    for (now, state) in [
        (expires_at, SellerState::Offering),
        (expires_at + OFFER_ANSWER_GRACE_SECS, SellerState::Canceled),
    ] {
        let report = step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            now,
        )
        .await
        .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        assert_eq!(seller.state(), state);
        let stored = wired.seller_store.load().expect("load").sellers;
        assert_eq!(stored[0].state(), state, "and stored so");
    }
}

/// An unanswered offer does not end on a round whose read was cut short (a failed read, or a flood
/// that left older events unread): its answer may be among what was not read.
#[tokio::test(flavor = "multi_thread")]
async fn an_unanswered_offer_does_not_end_on_an_incomplete_read() {
    let wired = Wired::new("unanswered-incomplete").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = Link::shared(
        connected(&wired.relays).await.expect("connect"),
        wired.stage.seller.identity.clone(),
        wired.stage.seller.trade.clone(),
        wired.stage.instance_key(),
        0,
    );
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    let late = wired.stage.offer.expires_at + OFFER_ANSWER_GRACE_SECS;
    for (complete, state) in [
        (false, SellerState::Offering),
        (true, SellerState::Canceled),
    ] {
        seller_link.deliver(Vec::new(), complete);
        step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            late,
        )
        .await
        .expect("step");
        assert_eq!(seller.state(), state, "read complete: {complete}");
    }
}

/// An answer the instance sent in time is applied before the run gives the offer up, even when it
/// is first read after the offer's expiry and grace: the run records its order. Nobody took that
/// order, and the instance takes none past the expiry, so the same step ends the run (#98).
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_sent_in_time_and_read_late_is_still_applied() {
    let mut wired = Wired::new("answered-late").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    wired.instance.step().await;
    assert_eq!(wired.instance.saw, vec![Action::LeaseOffer]);
    step_seller(
        &mut seller,
        &mut seller_link,
        &wired.stage.seller_node,
        &wired.seller_store,
        wired.stage.offer.expires_at + OFFER_ANSWER_GRACE_SECS,
    )
    .await
    .expect("step");
    assert_eq!(seller.order_id(), Some(wired.stage.order_id));
    assert_eq!(seller.state(), SellerState::Canceled);
}

/// An offer the instance listed and nobody took ends on a step an hour past its expiry, not at
/// the expiry, and stored so (#98). bipnipd marks such an offer expired and tells the seller
/// nothing, so the run waited in `Open` for good.
#[tokio::test(flavor = "multi_thread")]
async fn an_offer_nobody_took_ends_on_a_step_an_hour_past_its_expiry() {
    let mut wired = Wired::new("untaken").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    wired.instance.step().await;
    let expires_at = wired.stage.offer.expires_at;
    for (now, state) in [
        (NOW, SellerState::Open),
        (expires_at, SellerState::Open),
        (expires_at + OFFER_ANSWER_GRACE_SECS - 1, SellerState::Open),
        (expires_at + OFFER_ANSWER_GRACE_SECS, SellerState::Canceled),
    ] {
        let report = step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            now,
        )
        .await
        .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        assert_eq!(seller.state(), state, "at {now}");
        let stored = wired.seller_store.load().expect("load").sellers;
        assert_eq!(stored[0].state(), state, "and stored so");
    }
}

/// On the daemon's shared link, a round whose relay fetch failed reads nothing, and an untaken
/// offer does not end on it: a take sent in time could be on a relay it could not read (#98). The
/// next round whose fetch works ends it.
#[tokio::test(flavor = "multi_thread")]
async fn an_untaken_offer_does_not_end_on_a_round_whose_relay_fetch_failed() {
    let mut wired = Wired::new("untaken-unread").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    wired.instance.step().await;
    step_seller(
        &mut seller,
        &mut seller_link,
        &wired.stage.seller_node,
        &wired.seller_store,
        NOW,
    )
    .await
    .expect("step");
    assert_eq!(seller.state(), SellerState::Open);
    // The daemon's link for the same run, past the offer's expiry and the hour after it.
    let mut shared = Link::shared(
        Client::default(),
        wired.stage.seller.identity.clone(),
        wired.stage.seller.trade.clone(),
        wired.stage.instance_key(),
        0,
    )
    .with_repeats(Repeats::Answered);
    let late = wired.stage.offer.expires_at + OFFER_ANSWER_GRACE_SECS;
    shared.deliver_failed("the relays could not be read this round".into());
    let report = step_seller(
        &mut seller,
        &mut shared,
        &wired.stage.seller_node,
        &wired.seller_store,
        late,
    )
    .await
    .expect("step");
    assert_eq!(
        seller.state(),
        SellerState::Open,
        "ended on a round that read nothing"
    );
    assert!(
        report
            .problems
            .iter()
            .any(|p| p.contains("could not be read")),
        "{:?}",
        report.problems
    );
    shared.deliver(Vec::new(), true);
    step_seller(
        &mut seller,
        &mut shared,
        &wired.stage.seller_node,
        &wired.seller_store,
        late,
    )
    .await
    .expect("step");
    assert_eq!(seller.state(), SellerState::Canceled);
    let stored = wired.seller_store.load().expect("load").sellers;
    assert_eq!(stored[0].state(), SellerState::Canceled, "and stored so");
}

/// An offer that reached a relay while the instance was down goes out again after the wait, and
/// the instance's answer to it opens the run (#83). When both copies are answered, the second
/// answer is no news: no problem, and not read again.
#[tokio::test(flavor = "multi_thread")]
async fn an_offer_the_instance_missed_while_down_goes_out_again_and_is_answered() {
    let mut wired = Wired::new("offer-missed").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    assert_eq!(wired.instance.miss().await, 1, "the instance was down");
    let mut sent = Vec::new();
    for now in [NOW + 599, NOW + 600] {
        let report = step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            now,
        )
        .await
        .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        sent.push(report.sent);
    }
    assert_eq!(sent, vec![0, 1], "sent again after ten minutes");
    wired.instance.step().await;
    assert_eq!(wired.instance.saw, vec![Action::LeaseOffer]);
    step_seller(
        &mut seller,
        &mut seller_link,
        &wired.stage.seller_node,
        &wired.seller_store,
        NOW + 601,
    )
    .await
    .expect("step");
    assert_eq!(
        (seller.state(), seller.order_id()),
        (SellerState::Open, Some(wired.stage.order_id))
    );

    // Both copies answered: the first opens the run, the second is no news.
    let mut wired = Wired::new("offer-twice").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    wired.instance.step().await;
    let mut seen = Vec::new();
    for now in [NOW + 600, NOW + 601, NOW + 602] {
        let report = step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            now,
        )
        .await
        .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        seen.push((report.sent, report.handled));
        wired.instance.step().await;
    }
    // Sent again before the first answer was read; each answer handled once.
    assert_eq!(seen, vec![(1, 1), (0, 1), (0, 0)]);
    assert_eq!(
        wired.instance.saw,
        vec![Action::LeaseOffer, Action::LeaseOffer]
    );
    assert_eq!(
        (seller.state(), seller.order_id()),
        (SellerState::Open, Some(wired.stage.order_id))
    );
}

/// To an instance that does not say it answers a repeat with the order its first copy made, the
/// offer goes once (#115): a second copy could make a second order. One the instance missed
/// while it was down is not sent again, as before #76; the run ends unanswered an hour past the
/// offer's expiry.
#[tokio::test(flavor = "multi_thread")]
async fn an_offer_goes_once_to_an_instance_that_does_not_answer_repeats() {
    let mut wired = Wired::new("offer-once").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await.with_repeats(Repeats::Once);
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    assert_eq!(wired.instance.miss().await, 1, "the instance was down");
    let mut sent = Vec::new();
    for now in [NOW + 600, NOW + 1_800, wired.stage.offer.expires_at - 1] {
        let report = step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            now,
        )
        .await
        .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        sent.push(report.sent);
    }
    assert_eq!(sent, vec![0, 0, 0]);
    wired.instance.step().await;
    assert!(wired.instance.saw.is_empty(), "{:?}", wired.instance.saw);
    assert_eq!(seller.state(), SellerState::Offering);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_that_is_owed_is_sent_at_the_next_step() {
    let mut wired = Wired::new("owed").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    assert!(!seller.unsent());

    // As if no relay had taken the offer: the run is stored as owing it.
    seller.set_unsent(true);
    wired.seller_store.save_seller(&seller).expect("save");
    let mut seller = wired
        .seller_store
        .load()
        .expect("load")
        .sellers
        .pop()
        .expect("the seller's run");
    assert!(seller.unsent(), "what is owed survives a restart");

    let report = step_seller(
        &mut seller,
        &mut seller_link,
        &wired.stage.seller_node,
        &wired.seller_store,
        super::super::NOW,
    )
    .await
    .expect("step");
    assert_eq!(report.sent, 1);
    assert!(!seller.unsent());
    let stored = wired.seller_store.load().expect("load").sellers;
    assert!(!stored[0].unsent(), "and the store knows it was sent");

    // The instance got the offer twice and answered both; the run takes one answer.
    wired.instance.step().await;
    assert_eq!(
        wired.instance.saw,
        vec![Action::LeaseOffer, Action::LeaseOffer]
    );
    for _ in 0..3 {
        step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            super::super::NOW,
        )
        .await
        .expect("step");
    }
    assert_eq!(seller.state(), SellerState::Open);
    assert_eq!(seller.order_id(), Some(wired.stage.order_id));
}

impl Wired {
    /// One step of the seller's stored run at `at`, as after a restart: the run, and what went wrong.
    async fn step_stored_seller(&self, link: &mut Link, at: u64) -> (SellerRun, Vec<String>) {
        self.stage.set_clock(at);
        let mut stored = self.seller_store.load().expect("load").sellers;
        let mut seller = stored.pop().expect("the seller's run");
        let (node, store) = (&self.stage.seller_node, &self.seller_store);
        let report = step_seller(&mut seller, link, node, store, at).await;
        (seller, report.expect("step").problems)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paid_claim_is_on_file_before_the_upfront_payment_is_given_back() {
    // The instance pays the bond. The agent may stop, or its node fail, at the next call, and until
    // that call worked the node may delete the paid invoice: the run must not have to ask for it
    // again.
    let mut wired = Wired::new("paid").await;
    wired.stage.offer.bond_sat = BOND;
    let mut link = wired.seller_link().await;
    let (mut seller, _buyer) = wired.stage.opened().await;
    let hash = seller.contract().expect("contract").payment_hash.clone();
    let (claim, _) = owed_a_bond(&wired.stage, &mut seller).await;
    wired.seller_store.save_seller(&seller).expect("save");
    let payer = Node {
        world: wired.stage.world.clone(),
        secret: secret(99),
        network: "regtest",
    };
    payer.pay_invoice(&claim, 0, 0).await.expect("the payout");
    let world = wired.stage.world.clone();
    let upfront = || world.lock().expect("world").invoices.get(&hash).copied();

    let (seller, problems) = wired.step_stored_seller(&mut link, NOW).await;
    assert_eq!(problems, Vec::<String>::new());
    assert_eq!(seller.bond_status(), "paid");
    assert_eq!(upfront(), Some(HoldState::Accepted));

    // Past its expiry the node no longer has that invoice.
    {
        let mut world = world.lock().expect("world");
        world.forgets_old_invoices = true;
        world.fail_cancels = 1;
    }
    let (seller, problems) = wired.step_stored_seller(&mut link, NOW + 3_601).await;
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(!seller.finished());
    let (seller, problems) = wired.step_stored_seller(&mut link, NOW + 3_602).await;
    assert_eq!(problems, Vec::<String>::new());
    assert_eq!(
        (seller.state(), seller.bond_status()),
        (SellerState::Canceled, "paid")
    );
    assert_eq!(upfront(), Some(HoldState::Canceled));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paid_claim_gives_the_upfront_payment_back_whatever_else_the_node_cannot_tell() {
    let mut wired = Wired::new("paid-silent").await;
    wired.stage.offer.bond_sat = BOND;
    let mut link = wired.seller_link().await;
    let (mut seller, _buyer) = wired.stage.opened().await;
    let hash = seller.contract().expect("contract").payment_hash.clone();
    let (claim, _) = owed_a_bond(&wired.stage, &mut seller).await;
    wired.seller_store.save_seller(&seller).expect("save");
    let world = wired.stage.world.clone();
    let payer = Node {
        world: world.clone(),
        secret: secret(99),
        network: "regtest",
    };
    payer.pay_invoice(&claim, 0, 0).await.expect("the payout");
    let (seller, problems) = wired.step_stored_seller(&mut link, NOW).await;
    assert_eq!(problems, Vec::<String>::new());
    assert_eq!(seller.bond_status(), "paid");

    // From here the node cannot tell when the upfront payment's lock runs out. Giving it back does
    // not depend on that.
    world.lock().expect("world").fail_lock_expiries = 1;
    let (seller, problems) = wired.step_stored_seller(&mut link, NOW + 1).await;
    assert_eq!(problems, Vec::<String>::new());
    assert_eq!(seller.state(), SellerState::Canceled);
    let upfront = world.lock().expect("world").invoices.get(&hash).copied();
    assert_eq!(upfront, Some(HoldState::Canceled));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_seller_that_cannot_be_saved_after_its_node_failed_tells_both() {
    let mut wired = Wired::new("both").await;
    wired.stage.offer.bond_sat = BOND;
    let mut link = wired.seller_link().await;
    let (mut seller, _buyer) = wired.stage.opened().await;
    let (claim, _) = owed_a_bond(&wired.stage, &mut seller).await;
    {
        let mut world = wired.stage.world.lock().expect("world");
        world.unanswered_invoices.insert(claim);
    }
    let gone = dir("both-gone");
    let store = LeaseStore::open(&gone).expect("store");
    std::fs::remove_dir_all(&gone).expect("remove");
    let node = &wired.stage.seller_node;
    let stopped = step_seller(&mut seller, &mut link, node, &store, NOW).await;
    let why = stopped.expect_err("not saved").to_string();
    assert!(why.contains("the node does not answer"), "{why}");
    assert!(why.contains("No such file"), "{why}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_time_to_claim_a_bond_starts_at_the_first_look_although_the_node_fails() {
    // At the claim itself, or before it: at giving a payment back whose lock runs out.
    for (name, before_the_claim) in [("window", false), ("window-early", true)] {
        let mut wired = Wired::new(name).await;
        wired.stage.offer.bond_sat = BOND;
        let mut link = wired.seller_link().await;
        let (mut seller, _buyer) = wired.stage.opened().await;
        let hash = seller.contract().expect("contract").payment_hash.clone();
        let canceled = wired.stage.canceled();
        let owed = Action::LeaseBondClaim;
        let owed = Message::new_order(Some(wired.stage.order_id), None, None, owed, None);
        for message in [&canceled, &owed] {
            let told = wired.stage.to_seller(&mut seller, message).await;
            told.expect("a message of the instance");
        }
        wired.seller_store.save_seller(&seller).expect("save");
        {
            let mut world = wired.stage.world.lock().expect("world");
            if before_the_claim {
                world.lock_expiry.insert(hash, 200);
                world.fail_cancels = 1;
            } else {
                world.fail_invoices = 1;
            }
        }

        let (seller, problems) = wired.step_stored_seller(&mut link, NOW).await;
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert_eq!(seller.bond_status(), "owed");

        // The agent was off until the time to claim had passed.
        let end = NOW + BOND_CLAIM_WINDOW_SECS;
        let (seller, problems) = wired.step_stored_seller(&mut link, end).await;
        assert_eq!(problems, Vec::<String>::new());
        assert_eq!(
            (seller.state(), seller.bond_status()),
            (SellerState::Canceled, "owed"),
            "before the claim: {before_the_claim}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_report_the_instance_missed_while_down_goes_out_again_and_the_lease_goes_on() {
    // Soak run 3 (#72): the channel report reached a relay forty seconds after the instance was
    // killed. The instance never read it, the buyer never heard of the channel, and the seller
    // waited for a preimage that could not come.
    let mut wired = Wired::new("missed").await;
    let start = super::super::NOW;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    for _ in 0..20 {
        wired.instance.step().await;
        step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            start,
        )
        .await
        .expect("step");
        if seller.state() == SellerState::Open {
            break;
        }
    }
    assert_eq!(seller.state(), SellerState::Open);
    let (mut buyer, take) = BuyerRun::take(
        &wired.stage.buyer_node,
        wired.stage.instance_key(),
        wired.stage.take_request(),
        BUYER,
        start,
    )
    .await
    .expect("take");
    let mut buyer_link = wired.buyer_link().await;
    launch_buyer(&mut buyer, &take, &buyer_link, &wired.buyer_store)
        .await
        .expect("launch");

    // Up to the channel report, which reaches a relay while the instance is down.
    for round in 0..60 {
        wired.instance.step().await;
        step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            start,
        )
        .await
        .expect("step");
        if seller.state() == SellerState::Opened {
            break;
        }
        wired.instance.step().await;
        step_buyer(
            &mut buyer,
            &mut buyer_link,
            &wired.stage.buyer_node,
            &wired.buyer_store,
            start,
        )
        .await
        .expect("step");
        assert!(round < 59, "the channel was not opened: {seller:?}");
    }
    assert_eq!(wired.instance.miss().await, 1, "the channel report, unread");
    wired.confirm_channels();

    // Until the wait is over nothing goes out again, and the buyer never hears of the channel.
    for _ in 0..3 {
        let report = step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            start + 599,
        )
        .await
        .expect("step");
        assert_eq!(report.sent, 0);
        wired.instance.step().await;
        step_buyer(
            &mut buyer,
            &mut buyer_link,
            &wired.stage.buyer_node,
            &wired.buyer_store,
            start + 599,
        )
        .await
        .expect("step");
    }
    assert_eq!(
        (seller.state(), buyer.state()),
        (SellerState::Opened, BuyerState::Paid)
    );

    // Then the report goes out again, and the lease goes on.
    let later = start + 600;
    let report = step_seller(
        &mut seller,
        &mut seller_link,
        &wired.stage.seller_node,
        &wired.seller_store,
        later,
    )
    .await
    .expect("step");
    assert_eq!((report.sent, report.problems.len()), (1, 0), "{report:?}");
    for round in 0..60 {
        wired.instance.step().await;
        step_buyer(
            &mut buyer,
            &mut buyer_link,
            &wired.stage.buyer_node,
            &wired.buyer_store,
            later,
        )
        .await
        .expect("step");
        wired.instance.step().await;
        step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            later,
        )
        .await
        .expect("step");
        if seller.state() == SellerState::Active && buyer.state() == BuyerState::Active {
            break;
        }
        assert!(round < 59, "the lease did not go on: {seller:?} {buyer:?}");
    }
    assert_eq!(wired.stage.hold_state(&buyer).await, HoldState::Settled);
    assert_eq!(
        wired.instance.saw,
        vec![
            Action::LeaseOffer,
            Action::TakeLease,
            Action::LeaseInvoice,
            Action::LeaseChannelOpened,
            Action::LeaseActive,
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_that_reached_the_node_before_a_crash_are_not_done_twice() {
    let stage = Stage::new();

    // The buyer paid, and died before its run was saved: the invoice arrives again.
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    let before = buyer.to_json().expect("json");
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let lease_file = dir("twice").join("lease");
    std::fs::create_dir_all(lease_file.parent().expect("dir")).expect("dir");
    buyer.save_lease(&lease_file).expect("save");
    let lease = crate::lease::BuyerLease::load(&lease_file).expect("load");
    let mut buyer = BuyerRun::from_json(&before, lease).expect("the run as it was saved");
    assert_eq!(buyer.state(), BuyerState::Taking);
    stage
        .to_buyer(&mut buyer, &stage.peer_key(&stage.seller.trade))
        .await
        .expect("peer key");
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    assert_eq!(buyer.state(), BuyerState::Paid);
    assert_eq!(stage.payment(&buyer).await, PaymentState::InFlight);

    // The seller settled, and died before its run was saved: the preimage arrives again.
    let report = stage.open(&mut seller).await;
    stage.to_buyer(&mut buyer, &report).await.expect("report");
    stage.confirm(&seller);
    let out = buyer
        .tick(&stage.buyer_node, super::super::NOW)
        .await
        .expect("tick");
    let before = seller.to_json().expect("json");
    stage
        .peer_to_seller(&mut seller, &out[0])
        .await
        .expect("preimage");
    let mut seller = SellerRun::from_json(&before).expect("the run as it was saved");
    assert_eq!(seller.state(), SellerState::Opened);
    let again = stage
        .peer_to_seller(&mut seller, &out[0])
        .await
        .expect("preimage");
    assert_eq!(seller.state(), SellerState::Active);
    assert!(matches!(again.as_slice(), [Outgoing::ToInstance(_)]));
    assert_eq!(
        stage
            .seller_node
            .hold_invoice_state(&buyer.contract().payment_hash)
            .await
            .expect("state"),
        HoldState::Settled
    );
}

/// Takes every event, refused or not as the test says, and takes the store away as it comes: the
/// save after a launch's send fails, even for root.
#[derive(Debug)]
struct StoreGone {
    store: PathBuf,
    refuse: bool,
}

impl nostr_sdk::local_relay::WritePolicy for StoreGone {
    fn admit_event<'a>(
        &'a self,
        _event: &'a nostr_sdk::prelude::Event,
        _addr: &'a std::net::SocketAddr,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = nostr_sdk::local_relay::WritePolicyResult> + Send + 'a,
        >,
    > {
        use nostr_sdk::local_relay::WritePolicyResult;
        use nostr_sdk::prelude::MachineReadablePrefix;
        let _ = std::fs::remove_dir_all(&self.store);
        let refuse = self.refuse;
        Box::pin(async move {
            if refuse {
                WritePolicyResult::reject(MachineReadablePrefix::Error, "no")
            } else {
                WritePolicyResult::Accept
            }
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_stands_when_the_save_after_its_send_fails() {
    // The offer went out, so the run must stay with the daemon although it could not be saved
    // again (CodeRabbit on #90): it knows the offer is out, and does not send it again at once.
    let store_dir = dir("launch-unsaved-seller");
    let store = LeaseStore::open(&store_dir).expect("store");
    let relay = LocalRelay::builder()
        .write_policy(StoreGone {
            store: store_dir,
            refuse: false,
        })
        .build();
    let wired = Wired::on("launch-unsaved-seller", relay).await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let link = wired.seller_link().await;
    let report = launch_seller(&mut seller, &offer, &link, &store, NOW)
        .await
        .expect("the offer is out: the launch stands");
    assert_eq!(
        (report.sent, report.problems.len()),
        (1, 1),
        "{:?}",
        report.problems
    );
    assert!(!seller.unsent());
    assert!(!seller.send_again_due(NOW + 1, Repeats::Answered));

    // No relay took the take, and the run could not be saved as owing it: it still owes it.
    let store_dir = dir("launch-unsaved-buyer");
    let store = LeaseStore::open(&store_dir).expect("store");
    let relay = LocalRelay::builder()
        .write_policy(StoreGone {
            store: store_dir,
            refuse: true,
        })
        .build();
    let wired = Wired::on("launch-unsaved-buyer", relay).await;
    let (mut buyer, take) = BuyerRun::take(
        &wired.stage.buyer_node,
        wired.stage.instance_key(),
        wired.stage.take_request(),
        BUYER,
        NOW,
    )
    .await
    .expect("take");
    let link = wired.buyer_link().await;
    let report = launch_buyer(&mut buyer, &take, &link, &store)
        .await
        .expect("the run stands");
    assert_eq!(
        (report.sent, report.problems.len()),
        (0, 2),
        "{:?}",
        report.problems
    );
    assert!(buyer.unsent());
}

/// Refuses the events of the keys in its list, which the test holds too.
#[derive(Debug, Clone, Default)]
struct Muted(std::sync::Arc<std::sync::Mutex<Vec<PublicKey>>>);

impl nostr_sdk::local_relay::WritePolicy for Muted {
    fn admit_event<'a>(
        &'a self,
        event: &'a nostr_sdk::prelude::Event,
        _addr: &'a std::net::SocketAddr,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = nostr_sdk::local_relay::WritePolicyResult> + Send + 'a,
        >,
    > {
        use nostr_sdk::local_relay::WritePolicyResult;
        use nostr_sdk::prelude::MachineReadablePrefix;
        let muted = self.0.lock().expect("muted").contains(&event.pubkey);
        Box::pin(async move {
            if muted {
                WritePolicyResult::reject(MachineReadablePrefix::RateLimited, "slow down")
            } else {
                WritePolicyResult::Accept
            }
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_needs_no_answer_leaves_an_owed_answer_owed() {
    // A late answer to an offer sent again is no news, and needs no answer. It must not clear
    // the invoice still owed for the take, or that goes out only after the wait (CodeRabbit on
    // #90).
    let muted = Muted::default();
    let relay = LocalRelay::builder().write_policy(muted.clone()).build();
    let mut wired = Wired::on("owed-kept", relay).await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    for _ in 0..20 {
        wired.instance.step().await;
        step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            NOW,
        )
        .await
        .expect("step");
        if seller.state() == SellerState::Open {
            break;
        }
    }
    assert_eq!(seller.state(), SellerState::Open);
    let (mut buyer, take) = BuyerRun::take(
        &wired.stage.buyer_node,
        wired.stage.instance_key(),
        wired.stage.take_request(),
        BUYER,
        NOW,
    )
    .await
    .expect("take");
    let buyer_link = wired.buyer_link().await;
    launch_buyer(&mut buyer, &take, &buyer_link, &wired.buyer_store)
        .await
        .expect("launch");
    wired.instance.step().await;

    // From here no relay takes what the seller sends.
    muted.0.lock().expect("muted").extend([
        wired.stage.seller.identity.public_key(),
        wired.stage.seller.trade.public_key(),
    ]);
    step_seller(
        &mut seller,
        &mut seller_link,
        &wired.stage.seller_node,
        &wired.seller_store,
        NOW + 1,
    )
    .await
    .expect("step");
    assert_eq!(
        seller.state(),
        SellerState::Invoiced,
        "the take was accepted"
    );
    assert!(seller.unsent(), "its invoice is owed: no relay took it");

    let Outgoing::ToInstance(sent) = &offer else {
        panic!("an offer goes to the instance")
    };
    let kind = sent.get_inner_message_kind();
    let late = Message::new_order(
        Some(wired.stage.order_id),
        kind.request_id,
        None,
        Action::LeaseOffer,
        kind.payload.clone(),
    );
    let to = wired.instance.seller.expect("the seller's key");
    wired.instance.send(to, late).await;
    let report = step_seller(
        &mut seller,
        &mut seller_link,
        &wired.stage.seller_node,
        &wired.seller_store,
        NOW + 2,
    )
    .await
    .expect("step");
    assert_eq!(report.handled, 1, "the late answer was read");
    assert!(seller.unsent(), "and the invoice is still owed");
    assert!(wired.seller_store.load().expect("load").sellers[0].unsent());

    // Once relays take the seller's messages again, the next step sends it.
    muted.0.lock().expect("muted").clear();
    let report = step_seller(
        &mut seller,
        &mut seller_link,
        &wired.stage.seller_node,
        &wired.seller_store,
        NOW + 3,
    )
    .await
    .expect("step");
    assert_eq!(report.sent, 2, "to the instance and to the buyer");
    assert!(!seller.unsent());
}

/// A seller that gives a buyer no lease ends the run by itself, and the buyer's bond is locked
/// until the instance hears of it: the cancel goes out until a relay took it, after a restart too.
#[tokio::test(flavor = "multi_thread")]
async fn a_seller_tells_of_a_refused_take_until_a_relay_took_it() {
    use crate::daemon::policy::{Ask, Grant, Guard, PolicyStore};

    let muted = Muted::default();
    let relay = LocalRelay::builder().write_policy(muted.clone()).build();
    let wired = Wired::on("refused-take", relay).await;
    let (stage, store) = (&wired.stage, &wired.seller_store);
    let grants = PolicyStore::open(&dir("refused-take-grants")).expect("store");
    let policy = crate::config::PolicyConfig {
        allowed_peers: vec![stage.seller_node.id()],
        ..Default::default()
    };
    let grant = Grant::new("seller-01".into(), NOW, Ask::default(), false);
    let guard = Guard::new(&stage.seller_node, &grants, &policy, grant);

    let mut seller = stage.offered().await;
    let (_buyer, take) = stage.take(stage.take_request()).await;
    let trade = stage.seller.trade.public_key();
    wired.instance.send(trade, take).await;
    // No relay takes what the seller sends, before a restart and after it.
    let own = [stage.seller.identity.public_key(), trade];
    muted.0.lock().expect("muted").extend(own);
    let mut link = wired.seller_link().await;
    let report = step_seller(&mut seller, &mut link, &guard, store, NOW).await;
    let report = report.expect("step");
    assert_eq!((report.handled, report.sent), (1, 0));
    assert_eq!(seller.state(), SellerState::Canceled);
    let mut seller = store.load().expect("load").sellers.remove(0);
    let mut link = wired.seller_link().await;
    let report = step_seller(&mut seller, &mut link, &guard, store, NOW + 10).await;
    assert_eq!(report.expect("step").sent, 0);
    assert!(!seller.finished());

    muted.0.lock().expect("muted").clear();
    let report = step_seller(&mut seller, &mut link, &guard, store, NOW + 20).await;
    assert_eq!(report.expect("step").sent, 1);
    assert!(seller.finished());
    assert!(store.load().expect("load").sellers[0].finished());
    let filter = Filter::new()
        .kind(Kind::PrivateDirectMessage)
        .pubkey(wired.instance.keys.public_key());
    let events = wired
        .instance
        .client
        .fetch_events(filter)
        .timeout(std::time::Duration::from_secs(5))
        .await
        .expect("fetch");
    let told = |event: &Event| {
        let opened = unwrap_message_nip44(event, &wired.instance.keys).expect("unwrap");
        let kind = opened.expect("for the instance").message;
        let kind = kind.get_inner_message_kind();
        (kind.action.clone(), kind.id, kind.request_id)
    };
    let told: Vec<_> = events.iter().map(told).collect();
    assert_eq!(told, [(Action::Cancel, Some(stage.order_id), Some(NOW))]);
}

#[test]
fn a_launch_tells_of_every_problem_whether_or_not_its_message_went_out() {
    // A run not saved after its first message went out still runs (#93), and the command line
    // says so: before, it told only of a message no relay took (CodeRabbit on #95).
    use crate::lease::link::StepReport;

    let owed = StepReport {
        sent: 0,
        problems: vec!["not sent: no relay took it".into()],
        ..StepReport::default()
    };
    assert_eq!(
        owed.launch_notes("the offer"),
        vec![
            "note: the offer reached no relay yet and will be sent again (not sent: no relay took it)"
                .to_string()
        ]
    );
    let unsaved = StepReport {
        sent: 1,
        problems: vec!["not saved after sending: the store is gone".into()],
        ..StepReport::default()
    };
    assert_eq!(
        unsaved.launch_notes("the ring"),
        vec!["note: the ring: not saved after sending: the store is gone".to_string()]
    );
    let fine = StepReport {
        sent: 1,
        ..StepReport::default()
    };
    assert!(fine.launch_notes("the take").is_empty());
}

/// A link reads its instance's messages, and the lease peer's when its run asks for them. What
/// anyone else writes to its trade key is not read, however well formed (AUD-11).
#[tokio::test(flavor = "multi_thread")]
async fn a_link_reads_its_instance_and_the_peer_it_is_asked_for_and_nobody_else() {
    let wired = Wired::new("listens").await;
    let us = wired.stage.seller.trade.public_key();
    let buyer = wired.stage.buyer.trade.clone();
    let stranger = Keys::generate();
    // The same message from all three, which opens for us whoever sent it.
    let message = wired.instance.peer_key(buyer.public_key());
    for author in [&wired.instance.keys, &buyer, &stranger] {
        let event = lease_wire::seal_for_peer(&message, author, us).expect("seal");
        let sent = wired.instance.client.send_event(&event).await;
        assert!(!sent.expect("send").success.is_empty());
    }
    let mut link = wired.seller_link().await;
    let senders =
        |received: Vec<Received>| -> Vec<_> { received.iter().map(|m| m.opened.sender).collect() };
    let instance = wired.stage.instance_key();
    assert_eq!(senders(link.poll().await.expect("poll")), vec![instance]);
    assert!(link.read_complete());
    let theirs = link.poll_peer(buyer.public_key()).await.expect("poll");
    assert_eq!(theirs.len(), 1);
    link.mark_done(theirs[0].id);
    assert_eq!(senders(theirs), vec![buyer.public_key()]);
    let again = link.poll_peer(buyer.public_key()).await.expect("poll");
    assert!(again.is_empty(), "handled once");
    link.close().await;
}

/// A buyer with an invoice to pay reads what the trade key that its instance named sent it: only
/// that shows whether the key is the seller's. Until it does, the invoice waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_buyer_with_an_invoice_to_pay_waits_to_hear_from_the_seller() {
    let mut wired = Wired::new("shown").await;
    // The seller cannot write to a buyer it does not know.
    wired.instance.names_the_buyer = false;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    wired.instance.step().await;
    let request = wired.stage.take_request();
    let (instance, node) = (wired.stage.instance_key(), &wired.stage.buyer_node);
    let taken = BuyerRun::take(node, instance, request, BUYER, NOW).await;
    let (mut buyer, take) = taken.expect("take");
    let mut buyer_link = wired.buyer_link().await;
    launch_buyer(&mut buyer, &take, &buyer_link, &wired.buyer_store)
        .await
        .expect("launch");

    // One step each, the seller's first: how many messages the seller sent, and what the buyer's
    // step did.
    let mut step = async |wired: &mut Wired| {
        wired.instance.step().await;
        let (node, store) = (&wired.stage.seller_node, &wired.seller_store);
        let sellers = step_seller(&mut seller, &mut seller_link, node, store, NOW).await;
        let sellers = sellers.expect("step");
        assert!(sellers.problems.is_empty(), "{:?}", sellers.problems);
        wired.instance.step().await;
        let (node, store) = (&wired.stage.buyer_node, &wired.buyer_store);
        let buyers = step_buyer(&mut buyer, &mut buyer_link, node, store, NOW).await;
        let waits_on = buyer.waiting_on().map(str::to_string);
        (sellers.sent, buyers.expect("step"), buyer.state(), waits_on)
    };
    // The invoice comes, and nothing else, however often the buyer looks.
    for round in 0..5 {
        let (_, buyers, state, waits_on) = step(&mut wired).await;
        assert!(buyers.problems.is_empty(), "{:?}", buyers.problems);
        assert_eq!(state, BuyerState::Taking);
        if round > 1 {
            let why = waits_on.expect("a reason");
            assert!(why.contains("trade key"), "{why}");
        }
    }
    assert!(wired.instance.saw.contains(&Action::LeaseInvoice));
    assert_eq!(wired.stage.payments(), 0);

    // Something else from that key is refused, once.
    let to = wired.stage.buyer.trade.public_key();
    let other = Outgoing::ToBuyer {
        to,
        message: lease_wire::active(wired.stage.order_id),
    };
    let link = wired.seller_link().await;
    link.send(&other).await.expect("send");
    for refused in [1, 0] {
        let (_, buyers, state, _) = step(&mut wired).await;
        assert_eq!(buyers.problems.len(), refused, "{:?}", buyers.problems);
        assert_eq!((state, wired.stage.payments()), (BuyerState::Taking, 0));
    }

    // Once the seller knows the buyer it shows its key, and the invoice is paid in the same step.
    let (seller_key, named) = (
        wired.stage.seller.trade.public_key(),
        wired.instance.peer_key(to),
    );
    wired.instance.send(seller_key, named).await;
    let (sent, buyers, state, waits_on) = step(&mut wired).await;
    assert_eq!((sent, buyers.handled), (1, 2), "{buyers:?}");
    assert_eq!((state, waits_on), (BuyerState::Paid, None));
    assert_eq!(wired.stage.payments(), 1);
    assert_eq!(wired.instance.saw.len(), 3, "the instance saw none of it");
    // That went to the buyer: the instance's copy goes out again no later for it.
    assert!(seller.send_again_due(NOW + 600, Repeats::Answered));
}

/// The buyer's process stops while its node pays the seller. What it saved before says that the
/// payment is its own, so the next process goes on with it, also when the instance cancels first.
#[tokio::test(flavor = "multi_thread")]
async fn a_buyer_that_stops_while_it_pays_knows_the_payment_afterwards() {
    let wired = Wired::new("stops-while-paying").await;
    let stage = &wired.stage;
    let mut seller = stage.offered().await;
    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let mut link = wired.buyer_link().await;
    launch_buyer(
        &mut buyer,
        &Outgoing::ToInstance(take.clone()),
        &link,
        &wired.buyer_store,
    )
    .await
    .expect("launch");
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    let to = stage.buyer.trade.public_key();
    let theirs = wired.instance.peer_key(to);
    let shown = stage.to_seller(&mut seller, &theirs).await.expect("key");
    let sellers = wired.seller_link().await;
    sellers.send(&shown[0]).await.expect("send");
    let named = stage.peer_key(&stage.seller.trade);
    wired.instance.send(to, named).await;
    wired.instance.send(to, invoice).await;

    stage.world.lock().expect("world").silent_payments = true;
    let paid = async {
        while stage.payments() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    let steps = async {
        for _ in 0..10 {
            let (node, store) = (&stage.buyer_node, &wired.buyer_store);
            let report = step_buyer(&mut buyer, &mut link, node, store, NOW).await;
            report.expect("step");
        }
    };
    tokio::select! {
        () = paid => {}
        () = steps => panic!("nothing was paid"),
    }

    let mut loaded = wired.buyer_store.load().expect("load").buyers;
    let mut again = loaded.pop().expect("the run");
    assert_eq!(
        (again.state(), again.awaited_peer()),
        (BuyerState::Taking, None)
    );
    let canceled = stage.canceled();
    stage
        .to_buyer(&mut again, &canceled)
        .await
        .expect("canceled");
    assert_eq!((again.state(), stage.payments()), (BuyerState::Paid, 1));
}

/// Counts the reads that ask for what one key wrote.
#[derive(Debug, Clone)]
struct Reads(PublicKey, std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl nostr_sdk::local_relay::QueryPolicy for Reads {
    fn admit_query<'a>(
        &'a self,
        query: &'a mut nostr_sdk::prelude::Filter,
        _addr: &'a std::net::SocketAddr,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = nostr_sdk::local_relay::QueryPolicyResult> + Send + 'a,
        >,
    > {
        if (query.authors.as_ref()).is_some_and(|authors| authors.contains(&self.0)) {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Box::pin(async { nostr_sdk::local_relay::QueryPolicyResult::Accept })
    }
}

/// An instance can send many invoices for one lease, and name a key that never shows anything. The
/// buyer reads that key's messages once a step, and lets go at once of an invoice that it would
/// not pay: every other run waits until its step is over.
#[tokio::test(flavor = "multi_thread")]
async fn many_invoices_cost_a_buyer_one_read_of_the_sellers_messages() {
    use std::sync::atomic::Ordering;
    let stranger = Keys::generate();
    let reads = Reads(stranger.public_key(), std::sync::Arc::default());
    let relay = LocalRelay::builder().query_policy(reads.clone()).build();
    let wired = Wired::on("many-invoices", relay).await;
    let stage = &wired.stage;
    let mut seller = stage.offered().await;
    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    let named = format!("lnbcrt30u1{}", "q".repeat(200));
    let bad = lease_wire::upfront_invoice(stage.order_id, buyer.contract(), named);
    // The first invoice comes before the key: there is nobody to ask for yet.
    let mut sent = vec![to_buyer(stage, &invoice, wired.started)];
    sent.push(to_buyer(
        stage,
        &stage.peer_key(&stranger),
        wired.started + 1,
    ));
    for at in 2..22 {
        sent.push(to_buyer(stage, &invoice, wired.started + at));
        sent.push(to_buyer(stage, &bad, wired.started + at));
    }
    for event in &sent {
        wired.instance.client.send_event(event).await.expect("send");
    }
    let mut link = wired.buyer_link().await;
    let mut refused = Vec::new();
    for round in 1..=3 {
        let (node, store) = (&stage.buyer_node, &wired.buyer_store);
        let report = step_buyer(&mut buyer, &mut link, node, store, NOW).await;
        refused.push(report.expect("step").problems.len());
        assert_eq!(reads.1.load(Ordering::Relaxed), round, "one read a step");
        assert_eq!((buyer.state(), stage.payments()), (BuyerState::Taking, 0));
    }
    assert_eq!(refused, [20, 0, 0], "each is refused once");
}

/// An instance that names itself shows nothing either, and its messages are not taken for the
/// seller's.
#[tokio::test(flavor = "multi_thread")]
async fn an_instance_that_names_itself_is_not_heard_as_the_seller() {
    let wired = Wired::new("names-itself").await;
    let stage = &wired.stage;
    let mut seller = stage.offered().await;
    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    let to = stage.buyer.trade.public_key();
    let named = stage.peer_key(&stage.instance);
    wired.instance.send(to, named).await;
    wired.instance.send(to, invoice).await;
    let mut link = wired.buyer_link().await;
    for _ in 0..3 {
        let (node, store) = (&stage.buyer_node, &wired.buyer_store);
        let report = step_buyer(&mut buyer, &mut link, node, store, NOW).await;
        let problems = report.expect("step").problems;
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!((buyer.state(), stage.payments()), (BuyerState::Taking, 0));
    }
    let why = buyer.waiting_on().expect("a reason");
    assert!(why.contains("trade key"), "{why}");
}

/// Runs a lease until the buyer has released the preimage, with the seller not stepped since it
/// opened the channel: the preimage waits for it on the relay.
async fn until_released(wired: &mut Wired) -> (SellerRun, BuyerRun) {
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    wired.instance.step().await;
    let (mut buyer, take) = BuyerRun::take(
        &wired.stage.buyer_node,
        wired.stage.instance_key(),
        wired.stage.take_request(),
        BUYER,
        NOW,
    )
    .await
    .expect("take");
    let mut buyer_link = wired.buyer_link().await;
    launch_buyer(&mut buyer, &take, &buyer_link, &wired.buyer_store)
        .await
        .expect("launch");
    for _ in 0..60 {
        wired.instance.step().await;
        if seller.state() != SellerState::Opened {
            step_seller(
                &mut seller,
                &mut seller_link,
                &wired.stage.seller_node,
                &wired.seller_store,
                NOW,
            )
            .await
            .expect("step");
        }
        wired.instance.step().await;
        step_buyer(
            &mut buyer,
            &mut buyer_link,
            &wired.stage.buyer_node,
            &wired.buyer_store,
            NOW,
        )
        .await
        .expect("step");
        wired.confirm_channels();
        if buyer.state() == BuyerState::Released {
            break;
        }
    }
    assert_eq!(
        (seller.state(), buyer.state()),
        (SellerState::Opened, BuyerState::Released)
    );
    (seller, buyer)
}

/// The preimage is on the relay and the buyer's lock is about to run out, in a round whose read
/// of the instance's messages failed. The buyer's are another read: the seller settles, and does
/// not give the payment back for want of a preimage it could have had.
#[tokio::test(flavor = "multi_thread")]
async fn a_preimage_is_found_in_a_round_that_could_not_read_the_instance() {
    let mut wired = Wired::new("instance-unread").await;
    let (mut seller, buyer) = until_released(&mut wired).await;
    wired.stage.at_height(1_000);
    wired
        .stage
        .lock_expires_at(&buyer, 1_000 + SELLER_CANCEL_MARGIN_BLOCKS);
    let mut link = Link::shared(
        connected(&wired.relays).await.expect("connect"),
        wired.stage.seller.identity.clone(),
        wired.stage.seller.trade.clone(),
        wired.stage.instance_key(),
        0,
    );
    link.deliver_failed("the relays could not be read this round".into());
    let report = step_seller(
        &mut seller,
        &mut link,
        &wired.stage.seller_node,
        &wired.seller_store,
        NOW,
    )
    .await
    .expect("step");
    assert_eq!(seller.state(), SellerState::Active);
    assert_eq!(wired.stage.hold_state(&buyer).await, HoldState::Settled);
    assert_eq!(report.problems.len(), 1, "{:?}", report.problems);
    assert!(report.problems[0].contains("could not be read"));
}

/// The seller's node gives errors when it is to settle. The buyer sends its preimage once, so the
/// message is not marked done: the payment is settled at the next look. The error is told once.
#[tokio::test(flavor = "multi_thread")]
async fn a_preimage_the_node_failed_at_is_settled_at_the_next_look() {
    let mut wired = Wired::new("settle-failed").await;
    let (mut seller, buyer) = until_released(&mut wired).await;
    let mut link = wired.seller_link().await;
    // It is asked twice in one look.
    wired.stage.world.lock().expect("world").fail_settles = 2;
    for (state, held, problems) in [
        (SellerState::Opened, HoldState::Accepted, 1),
        (SellerState::Active, HoldState::Settled, 0),
    ] {
        let (node, store) = (&wired.stage.seller_node, &wired.seller_store);
        let report = step_seller(&mut seller, &mut link, node, store, NOW).await;
        let told = report.expect("step").problems;
        assert_eq!(told.len(), problems, "{told:?}");
        let of_the_node = |line: &String| line.starts_with("node: ") && line.ends_with("no answer");
        assert!(told.iter().all(of_the_node), "{told:?}");
        assert_eq!(seller.state(), state);
        assert_eq!(wired.stage.hold_state(&buyer).await, held);
    }
}

/// The seller's node gives one error when it is to settle, with the lock running out: the look at
/// the node in the same step gives the payment back then, so the settle is tried again before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_preimage_the_node_failed_at_once_is_settled_before_the_payment_goes_back() {
    let mut wired = Wired::new("settle-at-the-end").await;
    let (mut seller, buyer) = until_released(&mut wired).await;
    let stage = &wired.stage;
    stage.at_height(1_000);
    stage.lock_expires_at(&buyer, 1_000 + SELLER_CANCEL_MARGIN_BLOCKS);
    let mut link = wired.seller_link().await;
    stage.world.lock().expect("world").fail_settles = 1;
    let (node, store) = (&stage.seller_node, &wired.seller_store);
    let report = step_seller(&mut seller, &mut link, node, store, NOW).await;
    let told = report.expect("step").problems;
    assert_eq!(seller.state(), SellerState::Active, "{told:?}");
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Settled);
}

/// The buyer's node gives an error while it handles the instance's cancel, and not at the look
/// after it: the payment came back, and is not made again for a lease that was canceled.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_paid_again_after_a_cancel_the_buyers_node_failed_at() {
    let wired = Wired::new("cancel-failed-once").await;
    let stage = &wired.stage;
    let (_seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let hash = buyer.contract().payment_hash.clone();
    stage.set_payment(&hash, super::no_route());
    let mut link = Wired::given_link(stage, wired.instance.client.clone());
    link.deliver(vec![to_buyer(stage, &stage.canceled(), NOW)], true);
    stage.world.lock().expect("world").fail_payment_lookups = 1;
    let (node, store) = (&stage.buyer_node, &wired.buyer_store);
    let report = step_buyer(&mut buyer, &mut link, node, store, NOW).await;
    let told = report.expect("step").problems;
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(buyer.state(), BuyerState::Canceled);
    assert_eq!(stage.payment(&buyer).await, super::no_route());
}

/// The buyer's node gives an error while it handles the instance's cancel: the cancel is looked at
/// again, and still ends the lease once the node says that the payment came back.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_the_buyers_node_failed_at_is_looked_at_again() {
    let wired = Wired::new("cancel-failed").await;
    let stage = &wired.stage;
    let (_seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let hash = buyer.contract().payment_hash.clone();
    stage.set_payment(&hash, super::no_route());
    let mut link = Wired::given_link(stage, wired.instance.client.clone());
    link.deliver(vec![to_buyer(stage, &stage.canceled(), NOW)], true);
    // The message, and the look at the node after it.
    stage.world.lock().expect("world").fail_payment_lookups = 2;
    for (state, problems) in [(BuyerState::Paid, 1), (BuyerState::Canceled, 0)] {
        let (node, store) = (&stage.buyer_node, &wired.buyer_store);
        let report = step_buyer(&mut buyer, &mut link, node, store, NOW).await;
        let report = report.expect("step");
        assert_eq!(report.handled, 1 - problems);
        let told = report.problems;
        assert_eq!(told.len(), problems, "told once: {told:?}");
        assert_eq!(buyer.state(), state);
    }
}

/// A completion payment was out, and the node has no record of it any more. That a payment is held
/// back, as one made again too soon is, says nothing about the one that was out: nothing is paid,
/// then or later (#139).
#[tokio::test(flavor = "multi_thread")]
async fn a_payment_held_back_does_not_say_that_the_one_before_it_failed() {
    let wired = Wired::new("held-back").await;
    let stage = &wired.stage;
    let (_seller, mut buyer) = stage.billed().await;
    let mut link = Wired::given_link(stage, wired.instance.client.clone());
    let mut step = async |buyer: &mut BuyerRun, now| {
        let (node, store) = (&stage.buyer_node, &wired.buyer_store);
        let report = step_buyer(buyer, &mut link, node, store, now).await;
        report.expect("step");
    };
    // Under way, and the node keeps no record of it.
    let world = || stage.world.lock().expect("world");
    world().pays_nothing = Some(Ok(PaymentState::InFlight));
    step(&mut buyer, NOW).await;
    assert!(buyer.completion().is_some_and(|kept| kept.sent));
    world().pays_nothing = None;
    let paid = stage.payments();
    for later in [1, 10, HOLD_SECS + 20] {
        step(&mut buyer, NOW + later).await;
        assert!(buyer.completion().is_some_and(|kept| kept.sent));
        assert_eq!(stage.payments(), paid, "paid again after {later} s");
    }
    let why = buyer.waiting_on().expect("a reason");
    assert!(why.contains("no record"), "{why}");
}

/// The same deadline, and the seller first learns whose preimage it waits for in that very round.
/// An older buyer's agent pays without hearing from the seller, so that can still be.
#[tokio::test(flavor = "multi_thread")]
async fn a_preimage_is_found_in_the_round_that_names_the_buyer() {
    let mut wired = Wired::new("late-peer-key").await;
    let (seller, buyer) = until_released(&mut wired).await;
    let mut unnamed: serde_json::Value =
        serde_json::from_str(&seller.to_json().expect("json")).expect("json");
    unnamed["buyer_trade"] = serde_json::Value::Null;
    let mut seller = SellerRun::from_json(&unnamed.to_string()).expect("the record");
    assert_eq!(seller.awaited_peer(), None);
    wired.stage.at_height(1_000);
    wired
        .stage
        .lock_expires_at(&buyer, 1_000 + SELLER_CANCEL_MARGIN_BLOCKS);
    let named = wired
        .instance
        .peer_key(wired.stage.buyer.trade.public_key());
    let to = wired.stage.seller.trade.public_key();
    wired.instance.send(to, named).await;
    let mut link = wired.seller_link().await;
    let report = step_seller(
        &mut seller,
        &mut link,
        &wired.stage.seller_node,
        &wired.seller_store,
        NOW,
    )
    .await
    .expect("step");
    assert_eq!(seller.state(), SellerState::Active, "{:?}", report.problems);
    assert_eq!(wired.stage.hold_state(&buyer).await, HoldState::Settled);
}

/// The lease becomes active and its completion invoice comes in one step, and the relays hold no
/// binding of the seller's node any more: what it earned is paid in that step.
#[tokio::test(flavor = "multi_thread")]
async fn a_completion_payment_can_follow_activation_in_the_same_step() {
    let wired = Wired::on("late-activation", LocalRelay::builder().build()).await;
    let stage = &wired.stage;
    let (mut seller, mut buyer) = stage.opened().await;
    stage.confirm(&seller);
    let release = buyer.tick(&stage.buyer_node, NOW).await.expect("release");
    assert_eq!(buyer.state(), BuyerState::Released);
    let active = to_instance(
        stage
            .peer_to_seller(&mut seller, &release[0])
            .await
            .expect("preimage"),
    );
    stage.age(&seller, buyer.contract().terms.duration_blocks);
    let bill = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("bill"));

    let mut link = Wired::given_link(stage, wired.instance.client.clone());
    let both = [(&active, NOW - 1), (&bill, NOW)];
    let both = both.map(|(message, at)| to_buyer(stage, message, at));
    link.deliver(both.to_vec(), true);

    let report = step_buyer(
        &mut buyer,
        &mut link,
        &stage.buyer_node,
        &wired.buyer_store,
        NOW,
    )
    .await
    .expect("step");
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert_eq!(buyer.state(), BuyerState::Complete);
}

/// A seller whose node revokes its binding after the take is not paid, although its invoice is
/// all the contract asks for. The lease waits, says why, and goes on once the node is bound again
/// and ours can pay.
#[tokio::test(flavor = "multi_thread")]
async fn a_seller_that_revoked_its_binding_after_the_take_is_not_paid() {
    let mut wired = Wired::new("revoked").await;
    let (mut seller, offer) = SellerRun::offer(
        wired.stage.instance_key(),
        wired.stage.offer.clone(),
        1,
        7,
        SELLER,
    );
    let mut seller_link = wired.seller_link().await;
    launch_seller(&mut seller, &offer, &seller_link, &wired.seller_store, NOW)
        .await
        .expect("launch");
    wired.instance.step().await;
    let (mut buyer, take) = BuyerRun::take(
        &wired.stage.buyer_node,
        wired.stage.instance_key(),
        wired.stage.take_request(),
        BUYER,
        NOW,
    )
    .await
    .expect("take");
    let mut buyer_link = wired.buyer_link().await;
    launch_buyer(&mut buyer, &take, &buyer_link, &wired.buyer_store)
        .await
        .expect("launch");
    wired.seller_says(BindingAction::Revoke, NOW - 30).await;

    // Until the seller's invoice is with the instance, and so with the buyer.
    for _ in 0..20 {
        wired.instance.step().await;
        step_seller(
            &mut seller,
            &mut seller_link,
            &wired.stage.seller_node,
            &wired.seller_store,
            NOW,
        )
        .await
        .expect("step");
        if wired.instance.saw.contains(&Action::LeaseInvoice) {
            break;
        }
    }
    assert!(wired.instance.saw.contains(&Action::LeaseInvoice));

    // At the first look the node does not say whether it paid before: the invoice is not lost.
    let world = || wired.stage.world.lock().expect("world");
    world().fail_payment_lookups = 1;
    let mut step = async |buyer: &mut BuyerRun, now| {
        let (node, store) = (&wired.stage.buyer_node, &wired.buyer_store);
        let report = step_buyer(buyer, &mut buyer_link, node, store, now).await;
        report.expect("step").problems
    };
    let mut problems = Vec::new();
    for now in [NOW, NOW + 10, NOW + 20] {
        problems.extend(step(&mut buyer, now).await);
    }
    assert_eq!(buyer.state(), BuyerState::Taking);
    let why = buyer.waiting_on().expect("a reason");
    assert!(why.contains("revoked"), "{why}");
    assert_eq!(problems.len(), 1, "said once: {problems:?}");
    let paid = world().payments.len();
    assert_eq!(paid, 0, "nothing left the buyer's node");

    // The same invoice, once the seller's node is bound again. Whatever our own node says when it
    // cannot pay at the moment, the invoice is not lost by that either.
    wired.seller_says(BindingAction::Bind, NOW - 10).await;
    let mut now = NOW + HOLD_SECS + 20;
    for cannot in [
        BackendError::Unavailable("no answer".into()),
        BackendError::Rejected("it is starting".into()),
        BackendError::Unsupported("that"),
    ] {
        let why = cannot.to_string();
        world().pays_nothing = Some(Err(cannot));
        let problems = step(&mut buyer, now).await;
        assert!(
            problems.len() == 1 && problems[0].contains(&why),
            "{problems:?}"
        );
        assert!(buyer.waiting_on().expect("a reason").contains(&why));
        assert_eq!(buyer.state(), BuyerState::Taking);
        now += 40;
    }
    world().pays_nothing = None;
    assert_eq!(step(&mut buyer, now).await, Vec::<String>::new());
    assert_eq!(buyer.state(), BuyerState::Paid);
    assert_eq!(buyer.waiting_on(), None);
    assert_eq!(wired.stage.payment(&buyer).await, PaymentState::InFlight);
}

/// Each of the three payments of a lease with a bond waits while its payee's node is revoked, says
/// why, and goes out once that node is bound again. The bond waits also while the instance's node
/// is bound to another key.
#[tokio::test(flavor = "multi_thread")]
async fn every_payment_of_a_lease_waits_for_its_payees_binding() {
    use BindingAction::{Bind, Revoke};

    let mut wired = Wired::on("three-payments", LocalRelay::builder().build()).await;
    wired.stage.offer.bond_sat = BOND;
    let (stage, relays) = (&wired.stage, &wired.relays);
    let house = Node {
        world: stage.world.clone(),
        secret: secret(99),
        network: "regtest",
    };
    let mut request = stage.take_request();
    request.bond = Some(BondTerms {
        instance_node: house.id(),
        bond_sat: BOND,
    });
    let (mut seller, mut buyer, upfront) = stage.taken_with(request).await;
    let bond = bond_invoice(stage, &house, buyer.contract().id(), BOND, 300, 1).await;
    stage.to_buyer(&mut buyer, &bond).await.expect("bond");
    let mut link = Wired::given_link(stage, wired.instance.client.clone());
    // One step with the seller's invoice waiting on the relays or not: what the run waits on then,
    // and how many payments have gone out. What went wrong is told once.
    let told = std::cell::RefCell::new(Vec::new());
    let mut step = async |buyer: &mut BuyerRun, invoice: bool, now| {
        let waiting = invoice.then(|| to_buyer(stage, &upfront, NOW));
        link.deliver(waiting.into_iter().collect(), true);
        let node = &stage.buyer_node;
        let stepped = step_buyer(buyer, &mut link, node, &wired.buyer_store, now).await;
        let problems = stepped.expect("step").problems;
        assert!(problems.len() <= 1, "{problems:?}");
        told.replace(problems);
        let why = buyer.waiting_on().unwrap_or_default().to_string();
        (why, stage.payments())
    };
    // The same while our own node cannot pay: with that, and when it is tried again. The run waits
    // on that then, and no longer on the binding.
    let cannot = |yes: bool| {
        let error = BackendError::Unavailable("no answer".into());
        stage.world.lock().expect("world").pays_nothing = yes.then_some(Err(error));
    };
    let told_of_it = |why: &str, what| {
        let told = told.borrow();
        let once = told.len() == 1 && told[0].contains("no answer; next try in 5 s");
        once && why.contains(what) && why.contains("no answer")
    };

    // The bond.
    let mut now = NOW;
    publish(relays, &house, Bind, &stage.instance, NOW - 60).await;
    publish(relays, &house, Revoke, &stage.instance, NOW - 50).await;
    let (why, paid) = step(&mut buyer, false, now).await;
    assert!(why.contains("bond") && why.contains("revoked"), "{why}");
    assert_eq!(paid, 0);
    publish(relays, &house, Bind, &Keys::generate(), NOW - 40).await;
    now += HOLD_SECS + 20;
    let (why, paid) = step(&mut buyer, false, now).await;
    assert!(why.contains("another key"), "{why}");
    assert_eq!(paid, 0);
    publish(relays, &house, Bind, &stage.instance, NOW - 30).await;
    now += 2 * HOLD_SECS + 20;
    cannot(true);
    let (why, paid) = step(&mut buyer, false, now).await;
    assert!(told_of_it(&why, "bond") && paid == 0, "{why}, {told:?}");
    cannot(false);
    now += 20;
    assert_eq!(step(&mut buyer, false, now).await, (String::new(), 1));
    assert_eq!(buyer.bond_status(), "sent");

    // The upfront share, which needs a binding. The bond is out, and has no say in what the run
    // waits on.
    let (why, paid) = step(&mut buyer, true, now).await;
    assert!(why.contains("no binding"), "{why}");
    assert_eq!(paid, 1);
    wired.seller_says(Bind, NOW - 60).await;
    wired.seller_says(Revoke, NOW - 50).await;
    now += HOLD_SECS + 20;
    for later in [0, 10] {
        let (why, paid) = step(&mut buyer, true, now + later).await;
        assert!(why.contains("upfront") && why.contains("revoked"), "{why}");
        assert_eq!((paid, buyer.state()), (1, BuyerState::Taking));
    }
    wired.seller_says(Bind, NOW - 40).await;
    now += 2 * HOLD_SECS + 20;
    cannot(true);
    let (why, paid) = step(&mut buyer, true, now).await;
    assert!(told_of_it(&why, "upfront") && paid == 1, "{why}, {told:?}");
    cannot(false);
    now += 20;
    assert_eq!(step(&mut buyer, true, now).await, (String::new(), 2));
    assert_eq!(buyer.state(), BuyerState::Paid);

    // The completion share.
    let report = stage.open(&mut seller).await;
    stage.to_buyer(&mut buyer, &report).await.expect("report");
    stage.confirm(&seller);
    let release = buyer.tick(&stage.buyer_node, NOW).await.expect("release");
    let active = stage.peer_to_seller(&mut seller, &release[0]).await;
    let active = to_instance(active.expect("preimage"));
    stage.to_buyer(&mut buyer, &active).await.expect("active");
    stage.age(&seller, buyer.contract().terms.duration_blocks);
    let last = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("bill"));
    stage.to_buyer(&mut buyer, &last).await.expect("bill");
    // An error that no payment came to is told as well.
    stage.world.lock().expect("world").fail_channel_lists = 1;
    step(&mut buyer, false, now).await;
    let of_the_node = |line: &String| line.starts_with("node: ");
    assert!(told.borrow().iter().any(of_the_node), "{told:?}");
    wired.seller_says(Revoke, NOW - 30).await;
    let (why, paid) = step(&mut buyer, false, now).await;
    assert!(
        why.contains("completion") && why.contains("revoked"),
        "{why}"
    );
    assert_eq!((paid, buyer.state()), (2, BuyerState::Active));
    wired.seller_says(Bind, NOW - 20).await;
    now += HOLD_SECS + 20;
    cannot(true);
    let (why, paid) = step(&mut buyer, false, now).await;
    assert!(
        told_of_it(&why, "completion") && paid == 2,
        "{why}, {told:?}"
    );
    cannot(false);
    now += 20;
    assert_eq!(step(&mut buyer, false, now).await, (String::new(), 3));
    assert_eq!(buyer.state(), BuyerState::Complete);
    // The version before this one reads no record that has the seller's key. One of a lease that
    // has ended leaves it out, so its channel is held there too.
    assert!(buyer.seller_key().is_some());
    assert!(!buyer.to_json().expect("json").contains("seller_key"));
}

/// A seller's invoice whose payment failed is read again at every step. Once the instance's word
/// that the lease is over is there too, it is not paid any more, although it was written first.
#[tokio::test(flavor = "multi_thread")]
async fn an_upfront_invoice_is_not_paid_beside_a_cancel_of_its_lease() {
    let wired = Wired::on("canceled-upfront", LocalRelay::builder().build()).await;
    let stage = &wired.stage;
    let (_, mut buyer, upfront) = stage.taken().await;
    wired.seller_says(BindingAction::Bind, NOW - 60).await;
    let mut link = Wired::given_link(stage, wired.instance.client.clone());
    let (node, store) = (&stage.buyer_node, &wired.buyer_store);
    let invoice = to_buyer(stage, &upfront, NOW);
    stage.no_route(true);
    link.deliver(vec![invoice.clone()], true);
    let stepped = step_buyer(&mut buyer, &mut link, node, store, NOW).await;
    stepped.expect("step");
    assert_eq!((buyer.state(), stage.tries()), (BuyerState::Taking, 1));

    // After a restart nothing holds the next try back.
    stage.no_route(false);
    let mut buyer = stage.stored(&buyer, &buyer.to_json().expect("json"));
    let mut link = Wired::given_link(stage, wired.instance.client.clone());
    let canceled = to_buyer(stage, &stage.canceled(), NOW + 60);
    link.deliver(vec![invoice, canceled], true);
    let stepped = step_buyer(&mut buyer, &mut link, node, store, NOW + 120).await;
    assert_eq!(stepped.expect("step").problems, Vec::<String>::new());
    assert_eq!(buyer.state(), BuyerState::Canceled);
    assert_eq!((stage.tries(), stage.payments()), (1, 0));
}

/// An upfront invoice that our node could not pay in time is given up, and said to be, once the
/// node says that no payment of it is out. Until then it may be.
#[tokio::test(flavor = "multi_thread")]
async fn an_upfront_invoice_that_expired_is_given_up() {
    let wired = Wired::on("expired-upfront", LocalRelay::builder().build()).await;
    let stage = &wired.stage;
    let (seller, buyer, upfront) = stage.taken().await;
    let seller_link = wired.seller_link().await;
    for owed in seller.pending().expect("pending") {
        seller_link.send(&owed).await.expect("send");
    }
    let Ok(Incoming::UpfrontInvoice { invoice, .. }) = lease_wire::read(&upfront) else {
        panic!("not the seller's invoice");
    };
    let parsed = Bolt11Invoice::from_str(&invoice.invoice).expect("invoice");
    let expires = parsed.expires_at().expect("a time").as_secs();
    wired.seller_says(BindingAction::Bind, NOW - 60).await;
    let world = || stage.world.lock().expect("world");
    let no_route = PaymentState::Failed {
        reason: "no route".into(),
    };

    // What the node knows of a payment, or that it does not say, and whether the invoice goes. A
    // payment that is out is found at the second question, after the first came to nothing.
    let hash = buyer.contract().payment_hash.clone();
    let record = buyer.to_json().expect("json");
    for (known, says, now, state, gone) in [
        (None, true, expires - 1, BuyerState::Taking, false),
        (None, false, expires, BuyerState::Taking, false),
        (None, true, expires, BuyerState::Taking, true),
        (
            Some(no_route.clone()),
            true,
            expires,
            BuyerState::Taking,
            true,
        ),
        (
            Some(PaymentState::InFlight),
            true,
            expires,
            BuyerState::Paid,
            true,
        ),
    ] {
        let case = format!("{known:?} {says} {}", now + 1 - expires);
        let mut buyer = BuyerRun::from_json(&record, stage.lease_of(&buyer)).expect("the record");
        let mut link = Wired::given_link(stage, wired.instance.client.clone());
        let out = known == Some(PaymentState::InFlight);
        world().pays_nothing = (!out).then(|| Ok(no_route.clone()));
        world().payments.remove(&hash);
        if let Some(known) = known {
            world().payments.insert(hash.clone(), known);
        }
        world().fail_payment_states = u32::from(out);
        world().fail_payment_lookups = u32::from(!says);
        link.deliver(vec![to_buyer(stage, &upfront, NOW)], true);
        let mut step = async || {
            let (node, store) = (&stage.buyer_node, &wired.buyer_store);
            let stepped = step_buyer(&mut buyer, &mut link, node, store, now).await;
            stepped.expect("step").problems
        };
        let told = step().await;
        // Looked at again or not.
        world().fail_payment_lookups = 0;
        let again = step().await;
        assert_eq!(buyer.state(), state, "{case}");
        if state == BuyerState::Paid {
            assert_eq!((told, again), (Vec::new(), Vec::new()), "{case}");
            continue;
        }
        let expired = |told: &[String]| told.len() == 1 && told[0].contains("it has expired");
        let late = now >= expires;
        assert_eq!(
            (expired(&told), expired(&again)),
            (gone, late && !gone),
            "{case}: {told:?}"
        );
        let why = buyer.waiting_on().expect("a reason");
        assert_eq!(why.contains("expired unpaid"), late, "{case}: {why}");
    }
}

/// After a restart a run knows of the seller's node only the key it was bound to at the take. That
/// is enough to find its revocation on a relay where a flood hides it from every other request.
#[tokio::test(flavor = "multi_thread")]
async fn a_revocation_under_the_sellers_key_is_found_after_a_restart() {
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.active().await;
    stage.age(&seller, buyer.contract().terms.duration_blocks);
    let last = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("bill"));
    stage.to_buyer(&mut buyer, &last).await.expect("bill");

    // It leaves expired events out only when it has cut its answer to the limit.
    let (node, key) = (&stage.seller_node, &stage.seller.identity);
    let revoked = node.says(BindingAction::Revoke, Network::Regtest, key, NOW - 600);
    let revoked = revoked.finalize(key).expect("sign").as_json();
    let expired = [["expiration", "1"]];
    let mut relay = Fake::holding(flood(&node.id(), NOW - 500, 100, &expired));
    relay.rows.push((NOW - 600, revoked));
    relay.cuts_first = true;
    let client = relay.client().await;
    let store = LeaseStore::open(&dir("restarted-payer")).expect("store");
    let step = async |record: &str| {
        let mut buyer = BuyerRun::from_json(record, stage.lease_of(&buyer)).expect("the record");
        let mut link = Wired::given_link(&stage, client.clone());
        let stepped = step_buyer(&mut buyer, &mut link, &stage.buyer_node, &store, NOW).await;
        stepped.expect("step");
        buyer
    };

    let record = buyer.to_json().expect("json");
    let held = step(&record).await;
    let why = held.waiting_on().expect("a reason");
    assert!(why.contains("revoked"), "{why}");
    assert_eq!((held.state(), stage.payments()), (BuyerState::Active, 1));

    // A run from before the key was kept is read as well, and does not see it.
    let mut older: serde_json::Value = serde_json::from_str(&record).expect("json");
    let kept = older
        .as_object_mut()
        .expect("an object")
        .remove("seller_key");
    assert_eq!(kept, Some(key.public_key().to_hex().into()));
    let paid = step(&older.to_string()).await;
    assert_eq!(
        (paid.state(), paid.seller_key()),
        (BuyerState::Complete, None)
    );
    // Nor is it written, or an agent from before that could not read the run any more.
    assert!(!paid.to_json().expect("json").contains("seller_key"));
}
