//! The lease runs, seller and buyer, on the two-node simulator. Messages travel sealed, the way
//! an instance and a peer would send them; the test plays the instance.

use std::str::FromStr;
use std::sync::{Arc, Mutex};

use bipnip_ln::{
    BackendError, HoldInvoiceRequest, HoldState, LightningBackend, OpenRequest, PaymentState,
};
use lightning_invoice::Bolt11Invoice;
use mostro_core::bond::{BOND_CLAIM_WINDOW_SECS, MAX_BOND_CLTV_DELTA, payout_sat};
use mostro_core::lease::LeaseContract;
use mostro_core::lease_message::{LeaseInvoice, LeaseOffer, LeasePayload};
use mostro_core::node_binding::{Action as BindingAction, Network};
use mostro_core::prelude::{Action, CantDoReason, Message, Payload, Peer};
use nostr_sdk::prelude::{FinalizeEvent, Keys, PublicKey};
use uuid::Uuid;

use super::{NOW, Node, World, confirm, pair, secret, splice};
use crate::config::{PolicyConfig, Repeats};
use crate::daemon::policy::{Ask, Grant, Guard, PolicyStore};
use crate::held::HeldChannels;
use crate::lease::run::{
    BondTerms, BuyerConfig, BuyerRun, BuyerState, OFFER_ANSWER_GRACE_SECS, Outgoing, RunError,
    SellerConfig, SellerRun, SellerState, TakeRequest,
};
use crate::lease::store::StoreError;
use crate::lease::watch::Ending;
use crate::lease::{
    DEFAULT_MAX_CLTV_DELTA, DEFAULT_SELLER_CLTV_DELTA, LeaseStepError, SELLER_CANCEL_MARGIN_BLOCKS,
    completion_description,
};
use crate::lease_wire::{self, Incoming, WireError};
use crate::stall::{DIAL_GAP_SECS, STALL_WAIT_SECS};

mod link_tests;
mod store_tests;

const SELLER: SellerConfig = SellerConfig {
    cltv_delta: DEFAULT_SELLER_CLTV_DELTA,
    feerate_sat_vb: 2,
};
const BUYER: BuyerConfig = BuyerConfig {
    max_fee_msat: 10_000,
    max_cltv_delta: DEFAULT_MAX_CLTV_DELTA,
};

/// A node runner's Nostr keys.
struct Agent {
    identity: Keys,
    trade: Keys,
}

impl Agent {
    fn new() -> Self {
        Agent {
            identity: Keys::generate(),
            trade: Keys::generate(),
        }
    }
}

/// `node`'s binding of `identity`.
fn binding(node: &Node, identity: &Keys) -> String {
    node.says(BindingAction::Bind, Network::Regtest, identity, NOW - 60)
        .finalize(identity)
        .expect("event")
        .as_json()
}

/// A payment that found no route.
fn no_route() -> PaymentState {
    PaymentState::Failed {
        reason: "no route".into(),
    }
}

/// The one message an answer holds, which must be for the instance.
fn to_instance(out: Vec<Outgoing>) -> Message {
    match out.as_slice() {
        [Outgoing::ToInstance(message)] => message.clone(),
        other => panic!("expected one message for the instance, got {other:?}"),
    }
}

/// Two nodes, their runners, and an instance played by the test.
struct Stage {
    seller_node: Node,
    buyer_node: Node,
    world: Arc<Mutex<World>>,
    instance: Keys,
    seller: Agent,
    buyer: Agent,
    offer: LeaseOffer,
    order_id: Uuid,
}

impl Stage {
    fn new() -> Self {
        let (seller_node, buyer_node, world) = pair();
        let seller = Agent::new();
        let offer = LeaseOffer {
            network: Network::Regtest,
            seller_node: seller_node.id(),
            binding: binding(&seller_node, &seller.identity),
            min_capacity_sat: 1_000_000,
            max_capacity_sat: 5_000_000,
            duration_blocks: 4_320,
            fee_base_sat: 1_000,
            fee_ppm: 2_500,
            upfront_percent: 50,
            min_confirmations: 3,
            announce: true,
            expires_at: NOW + 86_400,
            bond_sat: 0,
            rules: Default::default(),
        };
        Stage {
            seller_node,
            buyer_node,
            world,
            instance: Keys::generate(),
            seller,
            buyer: Agent::new(),
            offer,
            order_id: Uuid::new_v4(),
        }
    }

    /// Another lease beside this one: the same seller and buyer nodes and the same offer, under
    /// an order of its own.
    fn beside(&self) -> Self {
        let node = |of: &Node| Node {
            world: self.world.clone(),
            secret: of.secret,
            network: of.network,
        };
        Stage {
            seller_node: node(&self.seller_node),
            buyer_node: node(&self.buyer_node),
            world: self.world.clone(),
            instance: self.instance.clone(),
            seller: Agent {
                identity: self.seller.identity.clone(),
                trade: Keys::generate(),
            },
            buyer: Agent {
                identity: self.buyer.identity.clone(),
                trade: Keys::generate(),
            },
            offer: self.offer.clone(),
            order_id: Uuid::new_v4(),
        }
    }

    fn instance_key(&self) -> PublicKey {
        self.instance.public_key()
    }

    /// `message` as `from` sends it to the trade key `to`, and as `to` reads it.
    fn sent(message: &Message, from: &Keys, to: &Keys) -> (Incoming, PublicKey) {
        let event = lease_wire::seal_for_peer(message, from, to.public_key()).expect("seal");
        let opened = lease_wire::open(&event, to)
            .expect("open")
            .expect("addressed to the receiver");
        (opened.incoming, opened.sender)
    }

    /// The instance sends `message` to the seller.
    async fn to_seller(
        &self,
        run: &mut SellerRun,
        message: &Message,
    ) -> Result<Vec<Outgoing>, RunError> {
        let (incoming, sender) = Self::sent(message, &self.instance, &self.seller.trade);
        run.on_message(incoming, &sender, &self.seller_node, NOW)
            .await
    }

    /// The instance sends `message` to the buyer.
    async fn to_buyer(
        &self,
        run: &mut BuyerRun,
        message: &Message,
    ) -> Result<Vec<Outgoing>, RunError> {
        self.to_buyer_at(run, message, NOW).await
    }

    /// The instance sends `message` to the buyer, which reads it at `now`.
    async fn to_buyer_at(
        &self,
        run: &mut BuyerRun,
        message: &Message,
        now: u64,
    ) -> Result<Vec<Outgoing>, RunError> {
        let (incoming, sender) = Self::sent(message, &self.instance, &self.buyer.trade);
        run.on_message(incoming, &sender, &self.buyer_node, now)
            .await
    }

    fn peer_key(&self, of: &Keys) -> Message {
        Message::new_order(
            Some(self.order_id),
            None,
            None,
            Action::TradePubkey,
            Some(Payload::Peer(Peer::new(of.public_key().to_hex(), None))),
        )
    }

    /// The buyer reads what the seller sent it itself.
    fn seller_to_buyer(&self, run: &mut BuyerRun, out: &Outgoing) -> Result<(), RunError> {
        let (identity, trade) = (&self.seller.identity, &self.seller.trade);
        let event = out.seal(identity, trade, self.instance_key(), 0);
        let opened = lease_wire::open(&event.expect("seal"), &self.buyer.trade)
            .expect("open")
            .expect("for the buyer");
        run.on_seller_message(&opened)
    }

    /// The instance names each side's trade key to the other, and the seller shows the buyer that
    /// the one it was told is its own.
    async fn introduce(&self, seller: &mut SellerRun, buyer: &mut BuyerRun) {
        let theirs = self.peer_key(&self.buyer.trade);
        let shown = self.to_seller(seller, &theirs).await.expect("peer key");
        let theirs = self.peer_key(&self.seller.trade);
        let out = self.to_buyer(buyer, &theirs).await.expect("peer key");
        assert!(out.is_empty());
        let [shown] = shown.as_slice() else {
            panic!("expected one message for the buyer, got {shown:?}");
        };
        self.seller_to_buyer(buyer, shown).expect("its own key");
    }

    fn canceled(&self) -> Message {
        Message::new_order(Some(self.order_id), None, None, Action::Canceled, None)
    }

    /// The seller's run with its offer open under the stage's order id.
    async fn offered(&self) -> SellerRun {
        let (mut run, out) =
            SellerRun::offer(self.instance_key(), self.offer.clone(), 1, 7, SELLER);
        assert!(to_instance(vec![out]).verify());
        assert_eq!(run.state(), SellerState::Offering);
        let echo = Message::new_order(
            Some(self.order_id),
            Some(1),
            None,
            Action::LeaseOffer,
            Some(Payload::Lease(LeasePayload::Offer(self.offer.clone()))),
        );
        let out = self.to_seller(&mut run, &echo).await.expect("echo");
        assert!(out.is_empty());
        assert_eq!(run.state(), SellerState::Open);
        assert_eq!(run.order_id(), Some(self.order_id));
        run
    }

    fn take_request(&self) -> TakeRequest {
        TakeRequest {
            order_id: self.order_id,
            request_id: 2,
            trade_index: 8,
            seller_node: self.offer.seller_node.clone(),
            seller_key: self.seller.identity.public_key(),
            network: Network::Regtest,
            terms: self.offer.terms_for(2_000_000).expect("terms"),
            binding: binding(&self.buyer_node, &self.buyer.identity),
            node_address: Some("203.0.113.7:9735".into()),
            bond: None,
        }
    }

    /// The buyer's run and its take message.
    async fn take(&self, request: TakeRequest) -> (BuyerRun, Message) {
        let (run, out) = BuyerRun::take(&self.buyer_node, self.instance_key(), request, BUYER, NOW)
            .await
            .expect("take");
        assert_eq!(run.state(), BuyerState::Taking);
        (run, to_instance(vec![out]))
    }

    /// Both runs with the take accepted and the trade keys exchanged; the seller's invoice
    /// message is not delivered yet.
    async fn taken(&self) -> (SellerRun, BuyerRun, Message) {
        self.taken_with(self.take_request()).await
    }

    /// As [`Stage::taken`], for this take.
    async fn taken_with(&self, request: TakeRequest) -> (SellerRun, BuyerRun, Message) {
        let mut seller = self.offered().await;
        let (mut buyer, take) = self.take(request).await;
        let invoice = to_instance(self.to_seller(&mut seller, &take).await.expect("take"));
        assert_eq!(seller.state(), SellerState::Invoiced);
        self.introduce(&mut seller, &mut buyer).await;
        // Sent twice: a repeated key is fine, a changed one is not.
        let out = self
            .to_seller(&mut seller, &self.peer_key(&self.buyer.trade))
            .await;
        assert!(out.expect("peer key").is_empty());
        (seller, buyer, invoice)
    }

    /// Both runs with the buyer's payment locked and the channel opening, unconfirmed.
    async fn opened(&self) -> (SellerRun, BuyerRun) {
        let (mut seller, mut buyer, invoice) = self.taken().await;
        self.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        assert_eq!(buyer.state(), BuyerState::Paid);
        let report = self.open(&mut seller).await;
        assert_eq!(seller.state(), SellerState::Opened);
        self.to_buyer(&mut buyer, &report).await.expect("report");
        assert_eq!(buyer.state(), BuyerState::Verifying);
        (seller, buyer)
    }

    /// The seller notices the locked payment, then opens the channel: two looks at its node,
    /// with room for a save in between.
    async fn open(&self, seller: &mut SellerRun) -> Message {
        let noticed = seller.tick(&self.seller_node, NOW).await.expect("tick");
        assert!(noticed.is_empty());
        assert_eq!(seller.state(), SellerState::Opening);
        let report = to_instance(seller.tick(&self.seller_node, NOW).await.expect("tick"));
        assert_eq!(seller.state(), SellerState::Opened);
        report
    }

    /// A stage whose offer asks for `percent` of the fee upfront.
    fn with_upfront(percent: u8) -> Self {
        let mut stage = Self::new();
        stage.offer.upfront_percent = percent;
        stage
    }

    /// Both runs with the lease active and the channel three blocks deep.
    async fn active(&self) -> (SellerRun, BuyerRun) {
        let (mut seller, mut buyer) = self.opened().await;
        self.confirm(&seller);
        let out = buyer.tick(&self.buyer_node, NOW).await.expect("tick");
        let active = to_instance(
            self.peer_to_seller(&mut seller, &out[0])
                .await
                .expect("preimage"),
        );
        self.to_buyer(&mut buyer, &active).await.expect("active");
        assert_eq!(seller.state(), SellerState::Active);
        assert_eq!(buyer.state(), BuyerState::Active);
        (seller, buyer)
    }

    /// The leased channel now has this many confirmations.
    fn age(&self, seller: &SellerRun, confirmations: u32) {
        confirm(
            &self.world,
            seller.funding_outpoint().expect("an outpoint"),
            confirmations,
        );
    }

    /// An active lease that the buyer saw run its length at [`NOW`], and the seller's bill for it,
    /// which reached the buyer a minute later: right after a reorganisation had taken the lease
    /// back below its length, and before a tick of the buyer's saw that.
    async fn billed_after_a_reorg(&self) -> (SellerRun, BuyerRun) {
        self.world.lock().expect("world").height = Some(10_000);
        let (mut seller, mut buyer) = self.active().await;
        self.age(&seller, 4_320);
        buyer.tick(&self.buyer_node, NOW).await.expect("tick");
        let bill = to_instance(seller.tick(&self.seller_node, NOW).await.expect("tick"));
        self.age(&seller, 2);
        let early = self.to_buyer_at(&mut buyer, &bill, NOW + 60).await;
        assert!(matches!(early, Err(RunError::OutOfOrder(_))), "{early:?}");
        (seller, buyer)
    }

    /// The time the buyer's signed outcome carries.
    fn outcome_date(&self, buyer: &BuyerRun) -> u64 {
        let event = buyer
            .outcome_event()
            .expect("owed")
            .expect("valid")
            .finalize(&self.buyer.identity)
            .expect("signs");
        event.created_at.as_secs()
    }

    fn close_channels(&self) {
        self.world.lock().expect("world").channels.clear();
    }

    /// Splices the leased channel to `capacity_sat`, whatever splices it has been through.
    fn splice(&self, capacity_sat: u64) {
        let at = self.world.lock().expect("world").channels[0]
            .outpoint
            .clone();
        splice(&self.world, &at, capacity_sat);
    }

    /// Both nodes at `height`, with the only channel `confirmations` deep, and one look of each
    /// run. What the seller sends.
    async fn look(
        &self,
        seller: &mut SellerRun,
        buyer: &mut BuyerRun,
        (height, confirmations): (u32, u32),
    ) -> Vec<Outgoing> {
        self.at_height(height);
        self.world.lock().expect("world").channels[0].confirmations = confirmations;
        let out = seller.tick(&self.seller_node, NOW).await.expect("tick");
        buyer.tick(&self.buyer_node, NOW).await.expect("tick");
        out
    }

    /// Closes the leased channel: gone from both nodes' lists, and known to both as closed by
    /// `closer` (as the seller's node sees it) at `close_height`.
    fn close(&self, seller: &SellerRun, closer: bipnip_ln::Closer, close_height: Option<u32>) {
        let outpoint = seller.funding_outpoint().expect("an outpoint").to_string();
        let mut world = self.world.lock().expect("world");
        world
            .channels
            .retain(|channel| channel.outpoint != outpoint);
        world.closed.insert(
            outpoint,
            bipnip_ln::ClosedChannel {
                closer,
                close_height,
                settling: false,
            },
        );
    }

    /// What the simulated nodes take as now, for the invoices they make and their expiry.
    fn set_clock(&self, now: u64) {
        self.world.lock().expect("world").clock = Some(now);
    }

    /// Sets where the buyer's node says the payment for `hash` stands.
    fn set_payment(&self, hash: &str, state: PaymentState) {
        self.world
            .lock()
            .expect("world")
            .payments
            .insert(hash.to_string(), state);
    }

    /// The buyer's node loses its record of the payment for `hash`.
    fn forget_payment(&self, hash: &str) {
        self.world.lock().expect("world").payments.remove(hash);
    }

    /// The buyer's node finds no route for any payment from now on, or pays again.
    fn no_route(&self, yes: bool) {
        let answer = yes.then(|| Ok(no_route()));
        self.world.lock().expect("world").pays_nothing = answer;
    }

    /// How often the buyer's node was asked to pay and did not.
    fn tries(&self) -> u32 {
        self.world.lock().expect("world").tries
    }

    /// The buyer's run after a restart, from `record`.
    fn stored(&self, buyer: &BuyerRun, record: &str) -> BuyerRun {
        BuyerRun::from_json(record, self.lease_of(buyer)).expect("the record")
    }

    /// Both runs with the lease run to its length at [`NOW`] and the seller's bill for it kept.
    async fn billed(&self) -> (SellerRun, BuyerRun) {
        let (mut seller, mut buyer) = self.active().await;
        self.age(&seller, 4_320);
        buyer.tick(&self.buyer_node, NOW).await.expect("tick");
        let bill = to_instance(seller.tick(&self.seller_node, NOW).await.expect("tick"));
        self.to_buyer(&mut buyer, &bill).await.expect("bill");
        assert!(buyer.completion().is_some());
        (seller, buyer)
    }

    /// As [`Stage::billed`], with the payment of the bill seen out.
    async fn paying(&self) -> (SellerRun, BuyerRun) {
        let (seller, mut buyer) = self.billed().await;
        let hash = buyer.completion().expect("kept").payment_hash.clone();
        self.set_payment(&hash, PaymentState::InFlight);
        buyer.tick(&self.buyer_node, NOW).await.expect("tick");
        assert!(buyer.completion().is_some_and(|kept| kept.sent));
        (seller, buyer)
    }

    /// Another bill for the completion share, dated `at`.
    async fn bill_again(&self, buyer: &BuyerRun, at: u64) -> Message {
        self.set_clock(at);
        let contract = buyer.contract();
        let share_msat = contract.terms.completion_sat().expect("share") * 1_000;
        self.bill(&self.seller_node, contract, share_msat).await
    }

    /// The buyer's lease as its own file holds it, for a run read back from its record.
    fn lease_of(&self, buyer: &BuyerRun) -> crate::lease::BuyerLease {
        let file = std::env::temp_dir().join(format!(
            "bipnip-lease-{}-{}",
            std::process::id(),
            buyer.store_key()
        ));
        let _ = std::fs::remove_file(&file);
        buyer.save_lease(&file).expect("save");
        let lease = crate::lease::BuyerLease::load(&file).expect("load");
        let _ = std::fs::remove_file(&file);
        lease
    }

    fn payments(&self) -> usize {
        self.world.lock().expect("world").payments.len()
    }

    /// A completion invoice from `node` for `amount_msat`, as a message for `contract`.
    async fn bill(&self, node: &Node, contract: &LeaseContract, amount_msat: u64) -> Message {
        let bolt11 = node
            .add_invoice(amount_msat, 3_600, &completion_description(contract))
            .await
            .expect("invoice");
        lease_wire::completion_invoice(self.order_id, contract, bolt11)
    }

    fn confirm(&self, seller: &SellerRun) {
        confirm(
            &self.world,
            seller.funding_outpoint().expect("an outpoint"),
            3,
        );
    }

    /// The seller reads what the buyer sent peer to peer.
    async fn peer_to_seller(
        &self,
        run: &mut SellerRun,
        out: &Outgoing,
    ) -> Result<Vec<Outgoing>, RunError> {
        let event = out
            .seal(
                &self.buyer.identity,
                &self.buyer.trade,
                self.instance_key(),
                0,
            )
            .expect("seal");
        assert_eq!(event.pubkey, self.buyer.trade.public_key());
        let opened = lease_wire::open(&event, &self.seller.trade)
            .expect("open")
            .expect("for the seller");
        run.on_message(opened.incoming, &opened.sender, &self.seller_node, NOW)
            .await
    }

    async fn hold_state(&self, run: &BuyerRun) -> HoldState {
        self.seller_node
            .hold_invoice_state(&run.contract().payment_hash)
            .await
            .expect("hold invoice")
    }

    async fn payment(&self, run: &BuyerRun) -> PaymentState {
        self.buyer_node
            .payment_state(&run.contract().payment_hash)
            .await
            .expect("payment")
    }

    fn channels(&self) -> usize {
        self.world.lock().expect("world").channels.len()
    }

    /// Both nodes' block height.
    fn at_height(&self, height: u32) {
        self.world.lock().expect("world").height = Some(height);
    }

    /// The buyer's HTLC locked at the seller's node expires at `height`, as that node reports.
    fn lock_expires_at(&self, run: &BuyerRun, height: u32) {
        self.world
            .lock()
            .expect("world")
            .lock_expiry
            .insert(run.contract().payment_hash.clone(), height);
    }
}

#[tokio::test]
async fn a_lease_runs_from_offer_to_active_on_messages_alone() {
    let stage = Stage::new();
    let mut seller = stage.offered().await;
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );

    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    assert_eq!(seller.state(), SellerState::Invoiced);
    assert_eq!(seller.contract(), Some(buyer.contract()));
    stage.introduce(&mut seller, &mut buyer).await;

    // No channel on a promise: nothing opens until the buyer's payment is locked.
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(stage.channels(), 0);

    assert!(
        stage
            .to_buyer(&mut buyer, &invoice)
            .await
            .expect("invoice")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Paid);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);

    let report = stage.open(&mut seller).await;
    assert_eq!(seller.state(), SellerState::Opened);
    // Opened once, however often the seller looks.
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(stage.channels(), 1);

    stage.to_buyer(&mut buyer, &report).await.expect("report");
    assert_eq!(buyer.state(), BuyerState::Verifying);
    // Unconfirmed: the buyer's node says no, and nothing is released.
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert!(buyer.waiting_on().is_some());
    assert_eq!(buyer.state(), BuyerState::Verifying);

    stage.confirm(&seller);
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Released);
    assert!(buyer.waiting_on().is_none());
    let [Outgoing::ToPeer { to, .. }] = out.as_slice() else {
        panic!("expected the preimage for the peer, got {out:?}");
    };
    assert_eq!(*to, stage.seller.trade.public_key());
    // Released once.
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );

    let active = to_instance(
        stage
            .peer_to_seller(&mut seller, &out[0])
            .await
            .expect("preimage"),
    );
    assert_eq!(seller.state(), SellerState::Active);
    let PaymentState::Succeeded { preimage } = stage.payment(&buyer).await else {
        panic!("the payment did not settle");
    };
    assert!(
        !format!("{out:?}").contains(&preimage),
        "the preimage is never printed"
    );

    stage.to_buyer(&mut buyer, &active).await.expect("active");
    assert_eq!(buyer.state(), BuyerState::Active);
}

#[tokio::test]
async fn a_buyer_pays_only_once_the_seller_has_shown_its_trade_key() {
    // The preimage goes to the trade key that the instance names as the seller's. If that were one
    // of the instance's own, it would hold the preimage while the payment is still locked.
    let stage = Stage::new();
    let mut seller = stage.offered().await;
    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    let theirs = stage.peer_key(&stage.buyer.trade);
    let shown = stage.to_seller(&mut seller, &theirs).await;
    let shown = shown.expect("peer key").remove(0);
    let unpaid = async |buyer: &mut BuyerRun| {
        let result = stage.to_buyer(buyer, &invoice).await;
        assert!(matches!(result, Err(RunError::OutOfOrder(_))), "{result:?}");
        assert_eq!(buyer.state(), BuyerState::Taking);
        let why = buyer.waiting_on().expect("a reason");
        assert!(why.contains("trade key"), "{why}");
        assert_eq!((stage.payments(), stage.tries()), (0, 0));
    };

    // Before the instance has named a key, and before the seller has shown that it is its own.
    let early = stage.seller_to_buyer(&mut buyer, &shown);
    assert!(matches!(early, Err(RunError::Sender)), "{early:?}");
    unpaid(&mut buyer).await;
    assert_eq!(buyer.awaited_peer(), None);
    let ours = stage.peer_key(&stage.seller.trade);
    stage.to_buyer(&mut buyer, &ours).await.expect("peer key");
    assert_eq!(buyer.awaited_peer(), Some(stage.seller.trade.public_key()));
    unpaid(&mut buyer).await;

    // The key alone shows nothing, nor does what the seller says of another order.
    let Outgoing::ToBuyer { to, message } = shown.clone() else {
        panic!("expected a message for the buyer, got {shown:?}");
    };
    let bare = Outgoing::ToPeer { to, message };
    let bare = stage.seller_to_buyer(&mut buyer, &bare);
    assert!(matches!(bare, Err(RunError::Wire(_))), "{bare:?}");
    let Ok(Incoming::UpfrontInvoice { invoice: named, .. }) = lease_wire::read(&invoice) else {
        panic!("not the seller's invoice");
    };
    let elsewhere = lease_wire::upfront_invoice(Uuid::new_v4(), buyer.contract(), named.invoice);
    let elsewhere = Outgoing::ToBuyer {
        to,
        message: elsewhere,
    };
    let elsewhere = stage.seller_to_buyer(&mut buyer, &elsewhere);
    assert!(
        matches!(elsewhere, Err(RunError::OtherOrder)),
        "{elsewhere:?}"
    );
    unpaid(&mut buyer).await;

    // Its invoice with proof of the key its node is bound to does. Read twice, it changes nothing.
    for _ in 0..2 {
        stage.seller_to_buyer(&mut buyer, &shown).expect("shown");
        assert_eq!(buyer.awaited_peer(), None);
    }
    // After a restart it is still known. In a run that an older agent stored it is not.
    let record = buyer.to_json().expect("json");
    let mut again = stage.stored(&buyer, &record);
    assert_eq!(again.awaited_peer(), None);
    let mut older: serde_json::Value = serde_json::from_str(&record).expect("json");
    assert_eq!(older["seller_shown"].take(), serde_json::Value::Bool(true));
    older.as_object_mut().expect("json").remove("seller_shown");
    unpaid(&mut stage.stored(&buyer, &older.to_string())).await;
    for buyer in [&mut buyer, &mut again] {
        stage.to_buyer(buyer, &invoice).await.expect("invoice");
        assert_eq!(
            (buyer.state(), buyer.waiting_on()),
            (BuyerState::Paid, None)
        );
        assert_eq!((stage.payments(), buyer.awaited_peer()), (1, None));
    }
    // It has paid: after another restart nobody has to show anything any more, and an older agent
    // can read the run.
    let record = again.to_json().expect("json");
    assert!(!record.contains("seller_shown"), "{record}");
    let paid = stage.stored(&again, &record);
    assert_eq!(
        (paid.state(), paid.awaited_peer()),
        (BuyerState::Paid, None)
    );
}

#[tokio::test]
async fn a_payment_on_the_leases_hash_is_not_the_buyers_before_the_seller_has_shown_its_key() {
    // The instance names a key of its own, and the buyer's node shows a payment on the hash that
    // the buyer never made for this lease: a bond of another run, say, for an invoice on that hash.
    // Taken for the upfront payment, it would let the instance report a channel and be sent the
    // preimage.
    let stage = Stage::new();
    let own = Keys::generate();
    let mut seller = stage.offered().await;
    let (buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    stage.set_payment(&buyer.contract().payment_hash, PaymentState::InFlight);
    let record = buyer.to_json().expect("json");
    let refused = Message::cant_do(
        Some(stage.order_id),
        Some(2),
        Some(Payload::CantDo(Some(CantDoReason::NotAllowedByStatus))),
    );
    let ends = [stage.canceled(), refused];

    for (late, end) in [(false, &ends[0]), (true, &ends[0]), (false, &ends[1])] {
        let mut buyer = stage.stored(&buyer, &record);
        let named = stage.peer_key(&own);
        stage.to_buyer(&mut buyer, &named).await.expect("peer key");
        // The seller's invoice, while it is good and once it has expired.
        let at = if late { NOW + 7 * 86_400 } else { NOW };
        let unpaid = stage.to_buyer_at(&mut buyer, &invoice, at).await;
        match unpaid {
            Err(RunError::OutOfOrder(why)) if !late => assert!(why.contains("trade key"), "{why}"),
            Err(RunError::Step(LeaseStepError::Invoice(_))) if late => {}
            other => panic!("late: {late}: {other:?}"),
        }
        assert_eq!(buyer.state(), BuyerState::Taking, "late: {late}");
        // Whatever the instance says next, there is no payment to follow.
        let _ = stage.to_buyer(&mut buyer, end).await;
        assert_eq!(buyer.state(), BuyerState::Canceled, "late: {late}");
    }
    assert_eq!((stage.payments(), stage.tries()), (1, 0));
}

#[tokio::test]
async fn an_instance_that_names_a_key_of_its_own_gets_neither_payment_nor_preimage() {
    // It passes everything else on as it should, so all of it fits the contract.
    let stage = Stage::new();
    let own = Keys::generate();
    let mut seller = stage.offered().await;
    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    let theirs = stage.peer_key(&stage.buyer.trade);
    let shown = stage.to_seller(&mut seller, &theirs).await;
    let shown = shown.expect("peer key").remove(0);
    let named = stage.peer_key(&own);
    stage.to_buyer(&mut buyer, &named).await.expect("peer key");

    // What the seller sends comes from another key. The same from the key that was named, with
    // whatever identity the instance has, is not the seller's.
    let real = stage.seller_to_buyer(&mut buyer, &shown);
    assert!(matches!(real, Err(RunError::Sender)), "{real:?}");
    for identity in [&own, &stage.instance, &Keys::generate()] {
        let event = shown.seal(identity, &own, stage.instance_key(), 0);
        let opened = lease_wire::open(&event.expect("seal"), &stage.buyer.trade);
        let opened = opened.expect("open").expect("for the buyer");
        let false_one = buyer.on_seller_message(&opened);
        assert!(matches!(false_one, Err(RunError::Wire(_))), "{false_one:?}");
    }
    let unpaid = stage.to_buyer(&mut buyer, &invoice).await;
    assert!(matches!(unpaid, Err(RunError::OutOfOrder(_))), "{unpaid:?}");
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!((buyer.state(), stage.payments()), (BuyerState::Taking, 0));

    // One that names a key of its own to the seller gets the seller's message, which the buyer
    // then never does.
    let mut seller = stage.offered().await;
    stage.to_seller(&mut seller, &take).await.expect("take");
    let out = stage.to_seller(&mut seller, &named).await.expect("named");
    let [Outgoing::ToBuyer { to, .. }] = out.as_slice() else {
        panic!("expected a message for the buyer, got {out:?}");
    };
    assert_eq!(*to, own.public_key());
    let event = out[0].seal(&stage.seller.identity, &stage.seller.trade, *to, 0);
    let theirs = lease_wire::open(&event.expect("seal"), &stage.buyer.trade);
    assert_eq!(theirs, Ok(None), "not for the buyer");
}

#[tokio::test]
async fn a_seller_shows_the_buyer_its_trade_key_as_soon_as_it_knows_whom_to_send_it() {
    let stage = Stage::new();
    let (_, take) = stage.take(stage.take_request()).await;
    let theirs = stage.peer_key(&stage.buyer.trade);
    // Whom each message goes to: the instance (none), or the buyer.
    let receivers = |out: &[Outgoing]| -> Vec<Option<PublicKey>> {
        out.iter()
            .map(|outgoing| match outgoing {
                Outgoing::ToBuyer { to, .. } => Some(*to),
                Outgoing::ToInstance(_) => None,
                Outgoing::ToPeer { .. } => panic!("not with its trade key alone"),
            })
            .collect()
    };
    let buyer = Some(stage.buyer.trade.public_key());

    // The take first, as the instance sends them, or the key first: relays promise no order.
    let mut seller = stage.offered().await;
    let answer = stage.to_seller(&mut seller, &take).await.expect("take");
    assert_eq!(receivers(&answer), [None]);
    let answer = stage.to_seller(&mut seller, &theirs).await.expect("key");
    assert_eq!(receivers(&answer), [buyer]);
    let answer = stage.to_seller(&mut seller, &theirs).await.expect("key");
    assert!(answer.is_empty(), "said once: {answer:?}");
    let mut other = stage.offered().await;
    let answer = stage.to_seller(&mut other, &theirs).await.expect("key");
    assert!(answer.is_empty(), "nothing to show yet: {answer:?}");
    let answer = stage.to_seller(&mut other, &take).await.expect("take");
    assert_eq!(receivers(&answer), [None, buyer]);
    let [to_instance, to_buyer] = wire(&answer).try_into().expect("two messages");
    assert_eq!(to_instance, to_buyer, "the same invoice");

    // Made again it is both, until the payment is locked.
    for seller in [&seller, &other] {
        let owed = seller.pending().expect("pending");
        assert_eq!(receivers(&owed), [None, buyer]);
    }
    // An invoice that no relay took yet for the instance is still owed when the key comes.
    let mut owing = stage.offered().await;
    stage.to_seller(&mut owing, &take).await.expect("take");
    owing.set_unsent(true);
    let answer = stage.to_seller(&mut owing, &theirs).await.expect("key");
    assert_eq!(receivers(&answer), [None, buyer]);

    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    stage.open(&mut seller).await;
    let owed = seller.pending().expect("pending");
    assert_eq!(receivers(&owed), [None], "the channel report");
}

/// The messages as they travel, for comparing two answers.
fn wire(out: &[Outgoing]) -> Vec<String> {
    out.iter()
        .map(|outgoing| match outgoing {
            Outgoing::ToInstance(message)
            | Outgoing::ToPeer { message, .. }
            | Outgoing::ToBuyer { message, .. } => message.as_json().expect("json"),
        })
        .collect()
}

#[tokio::test]
async fn a_buyer_whose_confirmed_channel_never_turns_active_has_its_node_reconnect() {
    // Two nodes can lose the exchange that makes a confirmed channel usable, and then wait on
    // each other for good (soak run 4: Core Lightning waiting on LND's reestablish for five
    // hours). The buyer's agent asks its node to reconnect to the seller's after a wait (#92).
    let stage = Stage::new();
    let mut seller = stage.offered().await;
    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    stage.introduce(&mut seller, &mut buyer).await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let report = stage.open(&mut seller).await;
    stage.to_buyer(&mut buyer, &report).await.expect("report");
    stage.confirm(&seller);
    for c in stage.world.lock().expect("world").channels.iter_mut() {
        c.stalled = true;
    }
    let reconnects = || stage.world.lock().expect("world").reconnects;
    for now in [NOW, NOW + STALL_WAIT_SECS - 1] {
        assert!(
            buyer
                .tick(&stage.buyer_node, now)
                .await
                .expect("tick")
                .is_empty()
        );
        assert_eq!(buyer.state(), BuyerState::Verifying);
        assert_eq!(buyer.waiting_on(), Some("it is not active yet"));
    }
    assert_eq!(reconnects(), 0, "not before the wait");
    // The wait is over: the node reconnects, and the channel is set up again.
    let at = NOW + STALL_WAIT_SECS;
    assert!(
        buyer
            .tick(&stage.buyer_node, at)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(reconnects(), 1);
    assert!(
        buyer
            .waiting_on()
            .is_some_and(|why| why.contains("reset its connection to the peer"))
    );
    let out = buyer.tick(&stage.buyer_node, at + 1).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Released);
    assert!(matches!(out.as_slice(), [Outgoing::ToPeer { .. }]));

    // A node that cannot reconnect says so, and is asked again only after another wait.
    let stage = Stage::new();
    let mut seller = stage.offered().await;
    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    stage.introduce(&mut seller, &mut buyer).await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let report = stage.open(&mut seller).await;
    stage.to_buyer(&mut buyer, &report).await.expect("report");
    stage.confirm(&seller);
    for c in stage.world.lock().expect("world").channels.iter_mut() {
        c.stalled = true;
    }
    stage.world.lock().expect("world").refuse_reconnects = true;
    for now in [NOW, NOW + STALL_WAIT_SECS] {
        buyer.tick(&stage.buyer_node, now).await.expect("tick");
    }
    assert!(
        buyer
            .waiting_on()
            .is_some_and(|why| why.contains("could not reset its connection")),
        "{:?}",
        buyer.waiting_on()
    );
    buyer
        .tick(&stage.buyer_node, NOW + 2 * STALL_WAIT_SECS - 1)
        .await
        .expect("tick");
    assert_eq!(buyer.waiting_on(), Some("it is not active yet"));
    buyer
        .tick(&stage.buyer_node, NOW + 2 * STALL_WAIT_SECS)
        .await
        .expect("tick");
    assert!(
        buyer
            .waiting_on()
            .is_some_and(|why| why.contains("could not reset its connection"))
    );
    assert_eq!(buyer.state(), BuyerState::Verifying);
}

#[tokio::test]
async fn a_seller_dials_the_buyer_while_their_channel_is_not_active() {
    // A buyer's node that dropped the connection to set a stalled channel up again may know no
    // address to dial back, and the seller's node may not dial again by itself: LND forgets the
    // address it dialed once the buyer's node announces none. So the seller's agent dials the
    // address the buyer gave in its take, while the channel is confirmed but not active (#92).
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    stage.open(&mut seller).await;
    stage.confirm(&seller);
    let dials = || stage.world.lock().expect("world").dials.clone();
    let buyer_dialed = (stage.buyer_node.id(), "203.0.113.7:9735".to_string());

    // Active: nothing to dial.
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert!(dials().is_empty());

    for c in stage.world.lock().expect("world").channels.iter_mut() {
        c.stalled = true;
    }
    for (now, expected) in [
        (NOW + 1, 1),
        (NOW + DIAL_GAP_SECS, 1),
        (NOW + 1 + DIAL_GAP_SECS, 2),
    ] {
        assert!(
            seller
                .tick(&stage.seller_node, now)
                .await
                .expect("tick")
                .is_empty()
        );
        assert_eq!(dials().len(), expected, "at {now}");
    }
    assert!(
        dials().iter().all(|dial| *dial == buyer_dialed),
        "{:?}",
        dials()
    );
    assert_eq!(seller.state(), SellerState::Opened);

    // Active again: no more dials.
    for c in stage.world.lock().expect("world").channels.iter_mut() {
        c.stalled = false;
    }
    seller
        .tick(&stage.seller_node, NOW + 1 + 2 * DIAL_GAP_SECS)
        .await
        .expect("tick");
    assert_eq!(dials().len(), 2);
}

#[tokio::test]
async fn a_released_preimage_is_sent_again_after_a_restart_and_nothing_else_is() {
    let stage = Stage::new();
    let (seller, mut buyer) = stage.opened().await;
    // Taken up again while it waits for confirmations: nothing is owed.
    buyer.resumed();
    assert!(!buyer.unsent());

    stage.confirm(&seller);
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Released);
    assert_eq!(out.len(), 1);
    assert!(!buyer.unsent());
    // The process ends here, the release stored and the preimage perhaps never sent. The next
    // process owes it again, and makes it again from its own node's view of the channel.
    buyer.resumed();
    assert!(buyer.unsent());
    let again = buyer.pending(&stage.buyer_node).await.expect("pending");
    let [Outgoing::ToPeer { to, .. }] = again.as_slice() else {
        panic!("expected the preimage for the peer, got {again:?}");
    };
    assert_eq!(*to, stage.seller.trade.public_key());
    // If the channel is gone by then, nothing is released.
    stage.close_channels();
    assert!(buyer.pending(&stage.buyer_node).await.is_err());
}

#[tokio::test]
async fn a_preimage_that_did_not_leave_is_sent_again_after_a_splice() {
    let stage = Stage::new();
    let (seller, mut buyer) = stage.opened().await;
    stage.confirm(&seller);
    let released = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(released.len(), 1, "the preimage");
    // No relay took it, and the channel is spliced before the agent runs again.
    let lease = stage.lease_of(&buyer);
    let mut buyer = BuyerRun::from_json(&buyer.to_json().expect("json"), lease).expect("stored");
    buyer.resumed();
    stage.splice(2_000_000);
    let again = buyer.pending(&stage.buyer_node).await.expect("pending");
    assert_eq!(wire(&again), wire(&released));

    // What it is spliced to is checked as the channel was before.
    for (capacity_sat, confirmations) in [(2_000_000, 2), (1_999_999, 6)] {
        stage.splice(capacity_sat);
        stage.world.lock().expect("world").channels[0].confirmations = confirmations;
        let refused = buyer.pending(&stage.buyer_node).await;
        assert!(
            matches!(refused, Err(RunError::Step(LeaseStepError::Channel(_)))),
            "{capacity_sat} sat, {confirmations} confirmations: {refused:?}"
        );
    }
}

#[tokio::test]
async fn each_state_can_make_its_message_again() {
    let stage = Stage::new();

    // The seller: its offer, its invoice, its channel report, its active notice.
    let (mut seller, offer) =
        SellerRun::offer(stage.instance_key(), stage.offer.clone(), 1, 7, SELLER);
    assert_eq!(wire(&seller.pending().expect("pending")), wire(&[offer]));
    let echo = Message::new_order(
        Some(stage.order_id),
        Some(1),
        None,
        Action::LeaseOffer,
        Some(Payload::Lease(LeasePayload::Offer(stage.offer.clone()))),
    );
    stage.to_seller(&mut seller, &echo).await.expect("echo");
    assert!(
        seller.pending().expect("pending").is_empty(),
        "open says nothing"
    );

    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let again = buyer.pending(&stage.buyer_node).await.expect("pending");
    assert_eq!(wire(&again), vec![take.as_json().expect("json")]);

    let invoice = stage.to_seller(&mut seller, &take).await.expect("take");
    assert_eq!(wire(&seller.pending().expect("pending")), wire(&invoice));
    stage.introduce(&mut seller, &mut buyer).await;
    stage
        .to_buyer(&mut buyer, &to_instance(invoice))
        .await
        .expect("invoice");
    let paid = buyer.pending(&stage.buyer_node).await.expect("pending");
    assert!(paid.is_empty(), "paid says nothing");

    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert!(
        seller.pending().expect("pending").is_empty(),
        "opening says nothing"
    );
    let report = seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert_eq!(wire(&seller.pending().expect("pending")), wire(&report));

    stage
        .to_buyer(&mut buyer, &to_instance(report))
        .await
        .expect("report");
    stage.confirm(&seller);
    let released = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Released);
    // The preimage again, to the same key, through the same check of the channel.
    let again = buyer.pending(&stage.buyer_node).await.expect("pending");
    assert_eq!(wire(&again), wire(&released));
    assert!(matches!(
        again.as_slice(),
        [Outgoing::ToPeer { to, .. }] if *to == stage.seller.trade.public_key()
    ));
    // If the channel no longer passes the check, nothing is made.
    confirm(
        &stage.world,
        seller.funding_outpoint().expect("an outpoint"),
        0,
    );
    let gone = buyer.pending(&stage.buyer_node).await;
    assert!(
        matches!(gone, Err(RunError::Step(LeaseStepError::Channel(_)))),
        "{gone:?}"
    );
    stage.confirm(&seller);

    let active = stage
        .peer_to_seller(&mut seller, &released[0])
        .await
        .expect("preimage");
    assert_eq!(wire(&seller.pending().expect("pending")), wire(&active));

    // What is owed is part of the stored run.
    seller.set_unsent(true);
    let stored = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
    assert!(stored.unsent());
    assert_eq!(wire(&stored.pending().expect("pending")), wire(&active));
}

#[tokio::test]
async fn a_seller_whose_opens_are_refused_gives_the_payment_back_before_its_lock_runs_out() {
    // Soak run 3 (#81): a buyer's node kept refusing the seller's opens, the seller stayed in
    // `Opening` with the buyer's payment locked, and the HTLC ran into its own expiry.
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Opening);
    stage.world.lock().expect("world").refuse_opens = u32::MAX;
    let expiry = 400;
    stage.lock_expires_at(&buyer, expiry);
    let margin = SELLER_CANCEL_MARGIN_BLOCKS + stage.offer.min_confirmations;

    // One block before the margin the seller still tries, and is refused.
    stage.at_height(expiry - margin - 1);
    assert!(seller.tick(node, NOW).await.is_err());
    assert_eq!(seller.state(), SellerState::Opening);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);

    // Within it, even while it waits to try again, the payment goes back and the lease is over,
    // with no channel opened.
    stage.at_height(expiry - margin);
    assert!(seller.tick(node, NOW + 1).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Canceled);
    assert!(seller.ended());
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);
    assert_eq!(stage.channels(), 0);

    // The buyer sees its payment back and ends too, once the invoice has expired.
    assert!(
        buyer
            .tick(&stage.buyer_node, upfront_expiry(&invoice))
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Canceled);
}

#[tokio::test]
async fn a_seller_opens_no_channel_whose_confirmations_come_too_late() {
    // The seller gives the payment back 18 blocks before its lock expires. A channel opened so late
    // that the buyer cannot see its confirmations by then costs the funding fee and is never paid.
    let expiry = 400;
    let last = expiry - SELLER_CANCEL_MARGIN_BLOCKS - 3 - 1;
    for (height, unanswered, state, hold, channels) in [
        (last, false, SellerState::Opened, HoldState::Accepted, 1),
        (
            last + 1,
            false,
            SellerState::Canceled,
            HoldState::Canceled,
            0,
        ),
        // An open from before may still give a channel: its payment is kept as long as it can be.
        (last + 1, true, SellerState::Opening, HoldState::Accepted, 0),
        (last + 3, true, SellerState::Opening, HoldState::Accepted, 0),
        (
            last + 4,
            true,
            SellerState::Canceled,
            HoldState::Canceled,
            0,
        ),
    ] {
        let stage = Stage::new();
        assert_eq!(stage.offer.min_confirmations, 3);
        let (mut seller, mut buyer, invoice) = stage.taken().await;
        stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        let node = &stage.seller_node;
        stage.lock_expires_at(&buyer, expiry);
        stage.at_height(last);
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        if unanswered {
            stage.world.lock().expect("world").unanswered_opens = 1;
            assert!(seller.tick(node, NOW).await.is_err(), "no answer");
        }
        assert_eq!(seller.state(), SellerState::Opening);

        stage.at_height(height);
        seller.tick(node, NOW + 1).await.expect("tick");
        assert_eq!(
            (
                seller.state(),
                stage.hold_state(&buyer).await,
                stage.channels()
            ),
            (state, hold, channels),
            "at {height}, an open without an answer: {unanswered}"
        );
    }
}

#[tokio::test]
async fn a_seller_under_a_grant_opens_again_once_the_open_before_came_to_nothing() {
    // The daemon's runs reach their node through a grant for one channel. Neither an open that the
    // buyer's node never answered nor one that never reached it may use the grant up: the seller
    // would hold a paid lease and could not open its channel.
    let dir = std::env::temp_dir().join(format!("bipnip-grant-again-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = PolicyStore::open(&dir).expect("store");
    let policy = PolicyConfig::default();
    for (run, unanswered) in [("seller-0a", true), ("seller-0b", false)] {
        let stage = Stage::new();
        let (mut seller, mut buyer, invoice) = stage.taken().await;
        stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        let node = &stage.seller_node;
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        {
            let mut world = stage.world.lock().expect("world");
            world.open_ends_after = Some(std::time::Duration::from_secs(1_800));
            match unanswered {
                true => world.unanswered_opens = 1,
                false => world.fail_opens = 1,
            }
        }
        let ask = Ask {
            capacity_sat: buyer.contract().terms.capacity_sat,
            feerate_sat_vb: SELLER.feerate_sat_vb,
            ..Ask::default()
        };
        let mut grant = Grant::new(run.into(), NOW, ask, false);
        // Each step has a guard of its own, as in the daemon.
        for (after, opens) in [(0, false), (1_000, !unanswered), (2_000, true)] {
            let guard = Guard::new(node, &store, &policy, grant);
            let step = seller.tick(&guard, NOW + after).await;
            assert_eq!(
                step.is_err(),
                after == 0,
                "{run}, {after} s later: {step:?}"
            );
            grant = guard.into_grant();
            assert_eq!(
                stage.channels(),
                usize::from(opens),
                "{run}, {after} s later"
            );
        }
        assert_eq!(seller.state(), SellerState::Opened);
        assert_eq!(grant.opened_sat, grant.ask.capacity_sat);
        // One channel is what it was granted.
        let another = OpenRequest {
            remote_pubkey: stage.buyer_node.id(),
            remote_addr: None,
            capacity_sat: 1,
            announce: true,
            feerate_sat_vb: 1,
        };
        let guard = Guard::new(node, &store, &policy, grant);
        assert!(guard.open_channel(&another).await.is_err());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_seller_gives_the_payment_back_before_its_lock_runs_out_while_another_open_is_under_way()
{
    // #124 (CodeRabbit on #123): while another run's open to the same buyer is under way, the
    // seller cannot tell whether a channel there is its own. Its deadline does not wait for that:
    // the payment goes back, and the look once the other open is over ends the run.
    let stage = Stage::new();
    let held = HeldChannels::default();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    seller.set_held(held.clone());
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Opening);
    let expiry = 400;
    stage.lock_expires_at(&buyer, expiry);
    stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS);

    let other = held.opening(&stage.buyer_node.id());
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(
        stage.hold_state(&buyer).await,
        HoldState::Canceled,
        "given back"
    );
    assert_eq!(
        seller.state(),
        SellerState::Opening,
        "until a look can tell"
    );
    drop(other);
    assert!(seller.tick(node, NOW + 1).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Canceled);
    assert_eq!(stage.channels(), 0);
}

#[tokio::test]
async fn a_channel_funded_by_an_open_that_came_back_as_an_error_is_found_during_the_wait() {
    // The node funded the channel but its answer was lost: the seller must not hide that channel
    // behind the wait for its next try, which can outlast the buyer's lock.
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    stage.world.lock().expect("world").lose_open_answers = 1;
    assert!(seller.tick(node, NOW).await.is_err());
    assert_eq!(stage.channels(), 1, "funded, though the answer said no");

    // One second later, inside the wait: the channel is found and reported, nothing opened again.
    let report = seller.tick(node, NOW + 1).await.expect("tick");
    assert_eq!((seller.state(), report.len()), (SellerState::Opened, 1));
    assert_eq!(stage.channels(), 1);
}

#[tokio::test]
async fn a_refused_open_is_tried_again_after_a_growing_wait() {
    // Soak run 3 (#73): a buyer's node with a channel already pending refused the seller's open
    // about every 2 s, 1,300 times. Each refusal now waits longer before the next try.
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Opening);
    stage.world.lock().expect("world").refuse_opens = 3;
    let left = |stage: &Stage| stage.world.lock().expect("world").refuse_opens;

    // Refused at NOW: nothing is tried for 30 s, then 60, then 120.
    assert!(seller.tick(node, NOW).await.is_err());
    for (at, waited) in [(NOW + 29, 2), (NOW + 30 + 59, 1), (NOW + 90 + 119, 0)] {
        let before = left(&stage);
        assert!(
            seller.tick(node, at).await.expect("waiting").is_empty(),
            "a try at {at}"
        );
        assert_eq!(left(&stage), before, "no open tried while waiting");
        assert_eq!(left(&stage), waited);
        if waited > 0 {
            assert!(seller.tick(node, at + 1).await.is_err(), "refused again");
        }
    }
    assert_eq!(seller.state(), SellerState::Opening);

    // The next try goes through.
    let report = seller.tick(node, NOW + 210).await.expect("tick");
    assert_eq!((seller.state(), report.len()), (SellerState::Opened, 1));
}

#[tokio::test]
async fn a_seller_asks_for_no_second_channel_while_its_node_may_still_open_the_first() {
    // #154, as for a ring's member: the buyer's node takes the connection and says nothing.
    for ends_after in [Some(1_800), None] {
        let stage = Stage::new();
        let (mut seller, mut buyer, invoice) = stage.taken().await;
        stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        let node = &stage.seller_node;
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        {
            let mut world = stage.world.lock().expect("world");
            world.unanswered_opens = u32::MAX;
            world.open_ends_after = ends_after.map(std::time::Duration::from_secs);
        }
        let asked = || stage.world.lock().expect("world").opens_asked;
        // On disk before the node is asked: once it is not, nothing is asked.
        let full = |_: &SellerRun| Err(StoreError::Corrupt("the disk is full".into()));
        let failed = seller.step(node, NOW, &full).await;
        assert!(matches!(failed, Err(RunError::Store(_))), "{failed:?}");
        assert_eq!(asked(), 0);
        let kept = std::sync::Mutex::new(Vec::new());
        let keep = |run: &SellerRun| {
            kept.lock().expect("kept").push((asked(), run.to_json()?));
            Ok(())
        };
        assert!(seller.step(node, NOW, &keep).await.is_err(), "no answer");
        assert_eq!(asked(), 1);
        let kept = kept.lock().expect("kept").clone();
        assert_eq!(kept[0].0, 0, "kept before the node was asked");
        assert_eq!((kept.len(), kept[1].0), (2, 1), "and once more after");
        let mut stopped = SellerRun::from_json(&kept[0].1).expect("run");
        let end = NOW + ends_after.unwrap_or(7 * 86_400);
        for now in (NOW + 1..end).step_by(601).chain([end - 1]) {
            assert!(seller.tick(node, now).await.expect("tick").is_empty());
            assert!(stopped.tick(node, now).await.expect("tick").is_empty());
        }
        assert_eq!((asked(), seller.state()), (1, SellerState::Opening));
        if ends_after.is_some() {
            stage.world.lock().expect("world").unanswered_opens = 0;
            assert_eq!(stopped.tick(node, end + 1).await.expect("tick").len(), 1);
            assert_eq!((asked(), stage.channels()), (2, 1));
        }
    }
}

/// An instance that ends the lease while our node may still open the channel (#154): the buyer does
/// not get its payment back beside a channel.
#[tokio::test]
async fn a_cancel_waits_while_the_node_may_still_open_the_channel() {
    #[derive(Debug, PartialEq)]
    enum Then {
        NoneComes,
        ItOpens,
        TheLockRunsOut,
        ThePaymentIsBack,
    }
    for then in [
        Then::NoneComes,
        Then::ItOpens,
        Then::TheLockRunsOut,
        Then::ThePaymentIsBack,
    ] {
        let stage = Stage::new();
        let (mut seller, mut buyer, invoice) = stage.taken().await;
        stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        let node = &stage.seller_node;
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        {
            let mut world = stage.world.lock().expect("world");
            world.open_ends_after = Some(std::time::Duration::from_secs(1_800));
            if then == Then::ItOpens {
                world.lose_open_answers = 1;
            } else {
                world.unanswered_opens = 1;
            }
        }
        assert!(seller.tick(node, NOW).await.is_err(), "no answer");
        // The channel, if there is one, is not on the node's list yet.
        stage.world.lock().expect("world").hide_channel_lists = 1;
        let out = stage.to_seller(&mut seller, &stage.canceled()).await;
        assert!(out.expect("canceled").is_empty());
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        assert_eq!(seller.state(), SellerState::Opening, "{then:?}");
        assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);

        // Stopped and taken up again, it still knows.
        let marked = |seller: &SellerRun| {
            let json = seller.to_json().expect("json");
            json.contains("open_asked_at")
        };
        assert!(marked(&seller), "{then:?}");
        let mut seller = SellerRun::from_json(&seller.to_json().expect("json")).expect("run");
        if then == Then::TheLockRunsOut {
            stage.lock_expires_at(&buyer, 1_000);
            stage.at_height(1_000);
        }
        if then == Then::ThePaymentIsBack {
            let hash = &buyer.contract().payment_hash;
            node.cancel_hold_invoice(hash).await.expect("given back");
        }
        assert!(
            seller
                .tick(node, NOW + 1_799)
                .await
                .expect("tick")
                .is_empty()
        );
        let (state, hold) = match then {
            Then::NoneComes | Then::ItOpens => (SellerState::Opening, HoldState::Accepted),
            Then::TheLockRunsOut | Then::ThePaymentIsBack => {
                (SellerState::Canceled, HoldState::Canceled)
            }
        };
        assert_eq!(seller.state(), state);
        assert_eq!(stage.hold_state(&buyer).await, hold, "{then:?}");
        assert!(
            seller
                .tick(node, NOW + 1_800)
                .await
                .expect("tick")
                .is_empty()
        );
        let (state, hold) = match then {
            Then::ItOpens => (SellerState::Opened, HoldState::Accepted),
            _ => (SellerState::Canceled, HoldState::Canceled),
        };
        assert_eq!(seller.state(), state);
        assert_eq!(stage.hold_state(&buyer).await, hold, "{then:?}");
        // An older agent, which knows no such mark, can have it back.
        assert!(!marked(&seller), "{then:?}");
        assert_eq!(stage.world.lock().expect("world").opens_asked, 1);
        assert_eq!(stage.channels(), usize::from(then == Then::ItOpens));
    }
}

/// The instance cancels while our node cannot tell whether it has the channel: another run's open
/// to the buyer is under way, or it lists none. No channel is opened for that lease any more, and
/// the buyer has its payment back once our node can tell (#154).
#[tokio::test]
async fn a_cancel_is_kept_although_the_node_cannot_tell_what_was_opened() {
    for other_opens in [true, false] {
        let stage = Stage::new();
        let held = HeldChannels::default();
        let (mut seller, mut buyer, invoice) = stage.taken().await;
        seller.set_held(held.clone());
        stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        let node = &stage.seller_node;
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        assert_eq!(seller.state(), SellerState::Opening);

        let other = other_opens.then(|| held.opening(&stage.buyer_node.id()));
        stage.world.lock().expect("world").fail_channel_lists = u32::from(!other_opens);
        let _ = stage.to_seller(&mut seller, &stage.canceled()).await;
        let _ = seller.tick(node, NOW).await;
        assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);
        drop(other);
        assert!(seller.tick(node, NOW + 1).await.expect("tick").is_empty());
        assert_eq!(stage.world.lock().expect("world").opens_asked, 0);
        assert_eq!(seller.state(), SellerState::Canceled);
        assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);
    }
}

/// Two leases of one capacity to one buyer, and neither open is answered (#154). One is canceled,
/// then a channel shows up: it goes to the one that is paid for it, whoever looks first.
#[tokio::test]
async fn a_canceled_lease_leaves_the_channel_to_the_one_that_is_paid_for_it() {
    for looked in [true, false] {
        let first = Stage::new();
        let second = first.beside();
        let held = HeldChannels::default();
        let (mut one, mut one_buyer, one_invoice) = first.taken().await;
        let (mut two, mut two_buyer, two_invoice) = second.taken().await;
        one.set_held(held.clone());
        two.set_held(held.clone());
        let invoiced = first.to_buyer(&mut one_buyer, &one_invoice).await;
        invoiced.expect("invoice");
        let invoiced = second.to_buyer(&mut two_buyer, &two_invoice).await;
        invoiced.expect("invoice");
        let node = &first.seller_node;
        assert!(one.tick(node, NOW).await.expect("tick").is_empty());
        assert!(two.tick(node, NOW).await.expect("tick").is_empty());
        {
            let mut world = first.world.lock().expect("world");
            world.open_ends_after = Some(std::time::Duration::from_secs(1_800));
            world.unanswered_opens = 1;
        }
        assert!(one.tick(node, NOW).await.is_err(), "no answer");
        if looked {
            assert!(one.tick(node, NOW).await.expect("tick").is_empty());
        }
        let out = first.to_seller(&mut one, &first.canceled()).await;
        assert!(out.expect("canceled").is_empty());
        // Stopped and taken up again, it keeps nobody off the buyer's node.
        let stored = one.to_json().expect("json");
        drop(one);
        let mut one = SellerRun::from_json(&stored).expect("run");
        one.take_up_held(held.clone());
        assert!(!held.opening_to(&first.buyer_node.id()));

        {
            let mut world = first.world.lock().expect("world");
            world.lose_open_answers = 1;
            world.hide_channel_lists = 0;
        }
        assert!(two.tick(node, NOW + 1).await.is_err(), "lost");
        first.world.lock().expect("world").hide_channel_lists = 1;
        assert!(two.tick(node, NOW + 1).await.expect("tick").is_empty());

        // The channel shows up. The canceled one looks first, and is canceled a second time.
        assert!(one.tick(node, NOW + 2).await.expect("tick").is_empty());
        let out = first.to_seller(&mut one, &first.canceled()).await;
        assert!(out.expect("canceled").is_empty());
        assert_eq!(one.state(), SellerState::Opening);
        to_instance(two.tick(node, NOW + 2).await.expect("tick"));
        assert_eq!(two.state(), SellerState::Opened);

        assert!(one.tick(node, NOW + 1_800).await.expect("tick").is_empty());
        assert_eq!(one.state(), SellerState::Canceled);
        assert_eq!(first.hold_state(&one_buyer).await, HoldState::Canceled);
        assert_eq!(second.hold_state(&two_buyer).await, HoldState::Accepted);
        assert_eq!(first.channels(), 1);
    }
}

/// A node that does not list its channels, whether or not the instance has canceled the lease: the
/// buyer's payment still goes back before its lock runs out.
#[tokio::test]
async fn a_payment_goes_back_in_time_although_the_node_lists_no_channels() {
    for canceled in [false, true] {
        let stage = Stage::new();
        let (mut seller, mut buyer, invoice) = stage.taken().await;
        stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        let node = &stage.seller_node;
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        stage.world.lock().expect("world").unanswered_opens = 1;
        assert!(seller.tick(node, NOW).await.is_err(), "no answer");
        if canceled {
            let out = stage.to_seller(&mut seller, &stage.canceled()).await;
            assert!(out.expect("canceled").is_empty());
        }
        stage.world.lock().expect("world").fail_channel_lists = u32::MAX;
        let expiry = 400;
        stage.lock_expires_at(&buyer, expiry);
        stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS - 1);
        let _ = seller.tick(node, NOW + 1).await;
        assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);

        stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS);
        assert!(seller.tick(node, NOW + 2).await.is_err(), "still said");
        let hold = stage.hold_state(&buyer).await;
        assert_eq!(hold, HoldState::Canceled, "canceled: {canceled}");
        assert_eq!(seller.state(), SellerState::Opening);

        // The look that can tell ends the run.
        stage.world.lock().expect("world").fail_channel_lists = 0;
        assert!(seller.tick(node, NOW + 3).await.expect("tick").is_empty());
        assert_eq!(seller.state(), SellerState::Canceled);
    }
}

#[tokio::test]
async fn a_disk_that_fails_after_an_unanswered_open_does_not_end_the_run() {
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    stage.world.lock().expect("world").unanswered_opens = 1;
    let asked = || stage.world.lock().expect("world").opens_asked;
    let keep = |_: &SellerRun| match asked() {
        0 => Ok(()),
        _ => Err(StoreError::Corrupt("the disk is full".into())),
    };
    let answer = seller.step(node, NOW, &keep).await;
    assert!(matches!(answer, Err(RunError::Step(_))), "{answer:?}");
}

#[tokio::test]
async fn a_seller_whose_open_was_refused_keeps_that_too() {
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    stage.world.lock().expect("world").refuse_opens = 1;
    let kept = std::sync::Mutex::new(String::new());
    let keep = |run: &SellerRun| {
        *kept.lock().expect("kept") = run.to_json()?;
        Ok(())
    };
    assert!(seller.step(node, NOW, &keep).await.is_err(), "refused");
    let last = kept.lock().expect("kept").clone();
    let mut resumed = SellerRun::from_json(&last).expect("run");
    assert_eq!(resumed.tick(node, NOW + 1).await.expect("tick").len(), 1);
    assert_eq!(stage.channels(), 1);
}

/// The first moment at or after `from` when the run sends again, looked for up to two days on.
fn next_send(seller: &SellerRun, from: u64) -> Option<u64> {
    (from..=from + 2 * 86_400).find(|&at| seller.send_again_due(at, Repeats::Answered))
}

#[tokio::test]
async fn a_seller_sends_what_the_instance_has_not_acted_on_again_less_and_less_often() {
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;

    // The upfront invoice reached a relay: again after ten minutes, then after twice as long
    // each time, up to a day.
    seller.note_sent(NOW);
    let mut at = NOW;
    let mut waits = Vec::new();
    for _ in 0..10 {
        let next = next_send(&seller, at + 1).expect("sent again within two days");
        waits.push(next - at);
        seller.note_sent(next);
        at = next;
    }
    assert_eq!(
        waits,
        [
            600, 1_200, 2_400, 4_800, 9_600, 19_200, 38_400, 76_800, 86_400, 86_400
        ]
    );

    // A new state starts over: the channel report waits ten minutes, not a day.
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let report = stage.open(&mut seller).await;
    assert!(matches!(
        report.get_inner_message_kind().action,
        Action::LeaseChannelOpened
    ));
    seller.note_sent(at);
    assert_eq!(next_send(&seller, at), Some(at + 600));

    // The wait is part of the stored run.
    let stored = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
    assert_eq!(next_send(&stored, at), Some(at + 600));

    // A run stored before the wait was kept sends once at its next step.
    let mut old: serde_json::Value =
        serde_json::from_str(&seller.to_json().expect("json")).expect("json");
    old.as_object_mut().expect("object").remove("sent_at");
    let old = SellerRun::from_json(&old.to_string()).expect("an older seller record");
    assert!(old.send_again_due(at, Repeats::Answered));
}

/// The offer goes out again only to an instance that says it answers a repeat with the order its
/// first copy made (#115): to any other a second copy could make a second order, so it goes once.
/// What the seller owes once its offer is taken still goes out again: the instance refuses a
/// step it already acted on.
#[tokio::test]
async fn a_seller_sends_its_offer_once_to_an_instance_that_does_not_answer_repeats() {
    let stage = Stage::new();
    let (mut seller, _) = SellerRun::offer(stage.instance_key(), stage.offer.clone(), 1, 7, SELLER);
    // Not even a run with no record yet.
    assert!(!seller.send_again_due(NOW, Repeats::Once));
    seller.note_sent(NOW);
    assert!(
        (NOW..stage.offer.expires_at)
            .step_by(60)
            .all(|at| !seller.send_again_due(at, Repeats::Once)),
        "never while the offer can be taken"
    );
    assert!(
        seller.send_again_due(NOW + 600, Repeats::Answered),
        "as before #115"
    );

    let (mut seller, _buyer, _invoice) = stage.taken().await;
    seller.note_sent(NOW);
    assert!(!seller.send_again_due(NOW + 599, Repeats::Once));
    assert!(
        seller.send_again_due(NOW + 600, Repeats::Once),
        "the upfront invoice"
    );
}

/// An offer the instance never answered goes out again after the wait while it can still be
/// taken: one that reached a relay while the instance was down is never read (#83). The instance
/// answers a repeat with the order its first copy made. That answer, read once the run is open,
/// is no news; an answer naming another order is not this run's.
#[tokio::test]
async fn a_seller_sends_an_unanswered_offer_again_while_it_can_be_taken() {
    let stage = Stage::new();
    let (mut seller, first) =
        SellerRun::offer(stage.instance_key(), stage.offer.clone(), 1, 7, SELLER);
    seller.note_sent(NOW);
    assert_eq!(next_send(&seller, NOW + 1), Some(NOW + 600));
    assert_eq!(
        to_instance(seller.pending().expect("pending"))
            .as_json()
            .expect("json"),
        to_instance(vec![first]).as_json().expect("json"),
        "the same offer, under the same request id"
    );
    // Not once the offer can no longer be taken; a run with no record yet sends before that.
    let (unrecorded, _) = SellerRun::offer(stage.instance_key(), stage.offer.clone(), 1, 7, SELLER);
    assert!(unrecorded.send_again_due(stage.offer.expires_at - 1, Repeats::Answered));
    assert!(!unrecorded.send_again_due(stage.offer.expires_at, Repeats::Answered));

    let answer = |order_id| {
        Message::new_order(
            Some(order_id),
            Some(1),
            None,
            Action::LeaseOffer,
            Some(Payload::Lease(LeasePayload::Offer(stage.offer.clone()))),
        )
    };
    let first_answer = answer(stage.order_id);
    assert!(
        stage
            .to_seller(&mut seller, &first_answer)
            .await
            .expect("answer")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Open);
    // The answer to the repeat names the same order: no news.
    assert!(
        stage
            .to_seller(&mut seller, &first_answer)
            .await
            .expect("the answer to the repeat")
            .is_empty()
    );
    assert_eq!(
        (seller.state(), seller.order_id()),
        (SellerState::Open, Some(stage.order_id))
    );
    // Another order for the same offer is not this run's; it is not kept to be read again.
    let other = stage
        .to_seller(&mut seller, &answer(uuid::Uuid::new_v4()))
        .await;
    assert!(matches!(other, Err(RunError::OtherOrder)), "{other:?}");
    assert_eq!(seller.order_id(), Some(stage.order_id));
}

#[tokio::test]
async fn a_seller_never_sends_again_where_a_refusal_would_change_the_run() {
    let stage = Stage::new();
    let late = NOW + 10 * 86_400;

    // Offering past the offer's expiry: it can no longer be taken. Open and opening owe nothing.
    let (mut seller, _offer) =
        SellerRun::offer(stage.instance_key(), stage.offer.clone(), 1, 7, SELLER);
    seller.note_sent(NOW);
    assert!(!seller.send_again_due(late, Repeats::Answered), "offering");
    let mut seller = stage.offered().await;
    assert_eq!(seller.state(), SellerState::Open);
    assert!(!seller.send_again_due(late, Repeats::Answered), "open");
    let (mut buyer, take) = stage.take(stage.take_request()).await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    stage.introduce(&mut seller, &mut buyer).await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Opening);
    assert!(!seller.send_again_due(late, Repeats::Answered), "opening");
    let report = seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert_eq!((seller.state(), report.len()), (SellerState::Opened, 1));
    seller.note_sent(NOW);
    assert!(seller.send_again_due(late, Repeats::Answered), "opened");

    // A bond owed: a refusal would drop an unpaid claim.
    let mut owed: serde_json::Value =
        serde_json::from_str(&seller.to_json().expect("json")).expect("json");
    owed["bond_owed"] = serde_json::Value::Bool(true);
    let owed = SellerRun::from_json(&owed.to_string()).expect("a run owed a bond");
    assert!(!owed.send_again_due(late, Repeats::Answered), "bond owed");

    // Canceled by the instance: it acts on nothing more for this lease.
    stage
        .to_seller(&mut seller, &stage.canceled())
        .await
        .expect("canceled");
    assert!(seller.canceled_by_instance());
    assert!(
        !seller.send_again_due(late, Repeats::Answered),
        "canceled by the instance"
    );
}

#[tokio::test]
async fn the_completion_share_is_billed_once_the_lease_has_run_and_paid_while_the_channel_stands() {
    let stage = Stage::new(); // half the fee upfront, 4 320 blocks
    let (mut seller, mut buyer) = stage.active().await;
    assert!(!seller.finished() && !buyer.finished());
    assert!(seller.watching() && buyer.watching());
    assert!(!seller.at_rest() && !buyer.at_rest());
    let completion_msat = buyer.contract().terms.completion_sat().expect("share") * 1000;
    assert!(completion_msat > 0);

    // One block short of the lease's length: no bill.
    stage.age(&seller, 4_319);
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Active);
    assert_eq!(seller.watch().seen_confirmations, 4_319);

    stage.age(&seller, 4_320);
    let bill = seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert_eq!(seller.state(), SellerState::Completing);
    assert_eq!(wire(&seller.pending().expect("pending")), wire(&bill));
    // Billed once, and stored.
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    let stored = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
    assert_eq!(stored.state(), SellerState::Completing);

    let bill = to_instance(bill);
    let Incoming::CompletionInvoice { invoice, .. } = lease_wire::read(&bill).expect("bill") else {
        panic!("not a completion invoice");
    };
    let parsed = Bolt11Invoice::from_str(&invoice.invoice).expect("bolt11");
    assert_eq!(parsed.amount_milli_satoshis(), Some(completion_msat));

    // The bill is kept first, and paid on the next look at our node.
    let before = buyer.to_json().expect("json");
    let paid_before = stage.payments();
    stage.to_buyer(&mut buyer, &bill).await.expect("bill");
    assert_eq!(buyer.state(), BuyerState::Active);
    assert_eq!(stage.payments(), paid_before);
    let kept = buyer.completion().expect("kept").clone();
    assert_eq!(kept.invoice, invoice.invoice);
    assert!(!kept.sent);
    let stored = BuyerRun::from_json(&buyer.to_json().expect("json"), stage.lease_of(&buyer))
        .expect("stored");
    assert_eq!(stored.completion(), Some(&kept));
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert!(buyer.ended());
    assert_eq!(stage.payments(), paid_before + 1);

    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Complete);
    assert!(seller.ended());

    // A buyer that stopped after paying and before it was saved does not pay again: its node
    // is asked first.
    let mut buyer = BuyerRun::from_json(&before, stage.lease_of(&buyer)).expect("as saved");
    assert_eq!(buyer.state(), BuyerState::Active);
    stage.to_buyer(&mut buyer, &bill).await.expect("bill");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert_eq!(stage.payments(), paid_before + 1);
}

#[tokio::test]
async fn a_kept_completion_invoice_is_not_paid_while_a_reorg_holds_the_lease_below_its_length() {
    // A reorganisation that moves the funding tx takes the lease back below its length (#104):
    // a bill the buyer kept while the lease had run waits, and is paid only once it has again.
    let stage = Stage::new(); // half the fee upfront, 4 320 blocks
    stage.world.lock().expect("world").height = Some(10_000);
    let (mut seller, mut buyer) = stage.active().await;
    stage.age(&seller, 4_320);
    let bill = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("tick"));
    let paid_before = stage.payments();
    stage.to_buyer(&mut buyer, &bill).await.expect("bill");
    assert!(buyer.completion().is_some());
    stage.age(&seller, 2);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(
        stage.payments(),
        paid_before,
        "paid a share the lease no longer earned"
    );
    assert_eq!(buyer.state(), BuyerState::Active);
    assert!(buyer.completion().is_some(), "the bill is kept");
    stage.age(&seller, 4_320);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(stage.payments(), paid_before + 1);
    assert_eq!(buyer.state(), BuyerState::Complete);

    // The channel goes before the lease is back at its length: the share is never paid, the
    // lease ends closed, as one never billed does, and its outcome is dated when it closed, not
    // when the lease first seemed to have run.
    let stage = Stage::new();
    stage.world.lock().expect("world").height = Some(10_000);
    let (mut seller, mut buyer) = stage.active().await;
    stage.age(&seller, 4_320);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    let bill = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("tick"));
    let paid_before = stage.payments();
    stage.to_buyer(&mut buyer, &bill).await.expect("bill");
    stage.age(&seller, 2);
    buyer.tick(&stage.buyer_node, NOW + 60).await.expect("tick");
    stage.close(&seller, bipnip_ln::Closer::Remote, None);
    for _ in 0..2 {
        buyer
            .tick(&stage.buyer_node, NOW + 120)
            .await
            .expect("tick");
    }
    assert_eq!(stage.payments(), paid_before);
    assert_eq!(buyer.state(), BuyerState::Closed);
    assert_eq!(buyer.completion(), None);
    let event = buyer
        .outcome_event()
        .expect("owed")
        .expect("valid")
        .finalize(&stage.buyer.identity)
        .expect("signs");
    assert_eq!(
        event.created_at.as_secs(),
        NOW + 120,
        "dated from before the reorg"
    );

    // A payment already under way when the reorg came succeeds while the lease is below its
    // length: the lease is complete, and ends when the payment is seen to have succeeded.
    let stage = Stage::new();
    stage.world.lock().expect("world").height = Some(10_000);
    let (mut seller, mut buyer) = stage.active().await;
    stage.age(&seller, 4_320);
    let bill = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("tick"));
    stage.to_buyer(&mut buyer, &bill).await.expect("bill");
    let hash = buyer.completion().expect("kept").payment_hash.clone();
    stage.set_payment(&hash, PaymentState::InFlight);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    stage.age(&seller, 2);
    buyer.tick(&stage.buyer_node, NOW + 60).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Active);
    stage.set_payment(
        &hash,
        PaymentState::Succeeded {
            preimage: "00".repeat(32),
        },
    );
    buyer
        .tick(&stage.buyer_node, NOW + 120)
        .await
        .expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    let event = buyer
        .outcome_event()
        .expect("owed")
        .expect("valid")
        .finalize(&stage.buyer.identity)
        .expect("signs");
    assert_eq!(event.created_at.as_secs(), NOW + 120, "no end time");
}

#[tokio::test]
async fn a_reorg_first_seen_when_a_bill_comes_in_takes_back_the_end_of_the_lease() {
    // The buyer looks at its node when a bill comes in, too. A reorganisation seen there first
    // takes back the end the lease had, as one seen by a tick does (#137): here the channel
    // closes before the next tick, and the outcome is dated from that tick.
    let stage = Stage::new(); // half the fee upfront, 4 320 blocks
    let (seller, mut buyer) = stage.billed_after_a_reorg().await;
    stage.close(&seller, bipnip_ln::Closer::Remote, None);
    buyer
        .tick(&stage.buyer_node, NOW + 120)
        .await
        .expect("tick");
    assert_eq!(buyer.state(), BuyerState::Closed);
    assert_eq!(
        stage.outcome_date(&buyer),
        NOW + 120,
        "dated from before the reorg"
    );
}

#[tokio::test]
async fn a_seller_has_two_weeks_to_bill_a_lease_from_when_it_ran_again() {
    // As above (#137), but the lease has run its length again by the next tick: the wait for
    // the bill starts then, not when the lease first seemed to have run.
    let stage = Stage::new();
    let (seller, mut buyer) = stage.billed_after_a_reorg().await;
    stage.age(&seller, 4_320);
    for (days, state) in [
        (14, BuyerState::Active),
        (27, BuyerState::Active),
        (28, BuyerState::Unbilled),
    ] {
        buyer
            .tick(&stage.buyer_node, NOW + days * 86_400)
            .await
            .expect("tick");
        assert_eq!(buyer.state(), state, "after {days} days");
    }
}

#[tokio::test]
async fn a_lease_that_closed_early_keeps_its_end_while_a_payment_is_under_way() {
    // The completion payment was out when a reorganisation took the lease back below its
    // length, and then the channel closed: the lease ended there, however long the payment
    // takes.
    let stage = Stage::new();
    stage.world.lock().expect("world").height = Some(10_000);
    let (mut seller, mut buyer) = stage.active().await;
    stage.age(&seller, 4_320);
    let bill = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("tick"));
    stage.to_buyer(&mut buyer, &bill).await.expect("bill");
    let hash = buyer.completion().expect("kept").payment_hash.clone();
    stage.set_payment(&hash, PaymentState::InFlight);
    stage.age(&seller, 2);
    buyer.tick(&stage.buyer_node, NOW + 60).await.expect("tick");
    stage.close(&seller, bipnip_ln::Closer::Remote, None);
    for after in [120, 180] {
        buyer
            .tick(&stage.buyer_node, NOW + after)
            .await
            .expect("tick");
        assert_eq!(buyer.state(), BuyerState::Active, "the payment is out");
    }
    let preimage = "00".repeat(32);
    stage.set_payment(&hash, PaymentState::Succeeded { preimage });
    buyer
        .tick(&stage.buyer_node, NOW + 240)
        .await
        .expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert_eq!(
        stage.outcome_date(&buyer),
        NOW + 120,
        "dated from a later look"
    );
}

#[tokio::test]
async fn a_bill_that_is_early_or_wrong_is_not_paid() {
    let stage = Stage::new();
    let (seller, mut buyer) = stage.active().await;
    let contract = buyer.contract().clone();
    let completion_msat = contract.terms.completion_sat().expect("share") * 1000;
    let paid_before = stage.payments();
    let good = stage
        .bill(&stage.seller_node, &contract, completion_msat)
        .await;

    // Before the channel is as old as the lease is long. It may fit later.
    let result = stage.to_buyer(&mut buyer, &good).await;
    assert!(matches!(result, Err(RunError::OutOfOrder(_))), "{result:?}");
    assert!(buyer.completion().is_none());
    stage.age(&seller, 4_320);

    // More than the agreed share; an invoice that pays another node; another lease's id.
    let too_much = stage
        .bill(&stage.seller_node, &contract, completion_msat + 1_000)
        .await;
    let elsewhere = stage
        .bill(&stage.buyer_node, &contract, completion_msat)
        .await;
    for wrong in [too_much, elsewhere] {
        let result = stage.to_buyer(&mut buyer, &wrong).await;
        assert!(
            matches!(result, Err(RunError::Step(LeaseStepError::Invoice(_)))),
            "{result:?}"
        );
    }
    let mut other = contract.clone();
    other.created_at += 1;
    let other_lease = stage
        .bill(&stage.seller_node, &other, completion_msat)
        .await;
    let result = stage.to_buyer(&mut buyer, &other_lease).await;
    assert!(
        matches!(result, Err(RunError::Wire(WireError::NotOurs(_)))),
        "{result:?}"
    );
    // A bill that does not come from the instance.
    let (incoming, sender) = Stage::sent(&good, &Keys::generate(), &stage.buyer.trade);
    let result = buyer
        .on_message(incoming, &sender, &stage.buyer_node, NOW)
        .await;
    assert!(matches!(result, Err(RunError::Sender)), "{result:?}");
    // A bill that has expired.
    let result = stage.to_buyer_at(&mut buyer, &good, NOW + 3_600).await;
    assert!(
        matches!(result, Err(RunError::Step(LeaseStepError::Invoice(_)))),
        "{result:?}"
    );

    assert_eq!(buyer.state(), BuyerState::Active);
    assert!(buyer.completion().is_none());
    assert_eq!(stage.payments(), paid_before, "nothing was paid");

    stage
        .to_buyer(&mut buyer, &good)
        .await
        .expect("the real bill");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert_eq!(stage.payments(), paid_before + 1);
}

#[tokio::test]
async fn a_channel_that_closes_early_ends_the_lease_unbilled_and_unpaid() {
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.active().await;
    let contract = buyer.contract().clone();
    let completion_msat = contract.terms.completion_sat().expect("share") * 1000;
    let bill = stage
        .bill(&stage.seller_node, &contract, completion_msat)
        .await;
    let paid_before = stage.payments();
    // Both runs see the channel a hundred blocks deep, then the seller closes it.
    stage.age(&seller, 100);
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    stage.close(&seller, bipnip_ln::Closer::Local, Some(250));

    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Closed);
    assert!(seller.ended());
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Closed);
    assert!(buyer.ended());
    let gone = buyer.watch().gone.expect("gone");
    assert_eq!(gone.ending, Ending::Early);
    assert_eq!(gone.close_height, Some(250));

    // A seller that bills anyway is not paid.
    let result = stage.to_buyer(&mut buyer, &bill).await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(stage.payments(), paid_before);
}

#[tokio::test]
async fn a_channel_gone_without_a_word_from_the_node_is_closed_on_the_second_look() {
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.active().await;
    stage.age(&seller, 100);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    // Gone from the channel list, and the node says nothing of a close (as LDK Server).
    stage.close_channels();
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Active);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Closed);
    // The seller, which never saw a confirmation, cannot say how it ended.
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert_eq!(seller.state(), SellerState::Closed);
}

#[tokio::test]
async fn a_spliced_channel_runs_its_lease_to_the_end_and_is_billed() {
    use mostro_core::outcome::OutcomeResult;
    let stage = Stage::new(); // half the fee upfront, 4 320 blocks
    let (mut seller, mut buyer) = stage.active().await;
    let funded = seller.funding_outpoint().expect("opened").to_string();
    // Funded in block 101, so the lease's last block is 4 420.
    let look = async |seller: &mut SellerRun, buyer: &mut BuyerRun, at| {
        let out = stage.look(seller, buyer, at).await;
        // Every look is on file, as a run stopped and taken up again has it.
        *seller = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
        out
    };
    assert!(look(&mut seller, &mut buyer, (200, 100)).await.is_empty());

    // Two splices, each in a new funding transaction that the nodes count from: to more, and back
    // to the leased capacity.
    for (capacity_sat, looks) in [
        (3_000_000, [(206, 6), (207, 7)]),
        (2_000_000, [(1_000, 6), (4_419, 3_425)]),
    ] {
        stage.splice(capacity_sat);
        for at in looks {
            let out = look(&mut seller, &mut buyer, at).await;
            assert!(out.is_empty(), "nothing is billed at {at:?}: {out:?}");
            assert_eq!(seller.state(), SellerState::Active, "at {at:?}");
            assert_eq!(buyer.state(), BuyerState::Active, "at {at:?}");
        }
    }
    let bill = to_instance(look(&mut seller, &mut buyer, (4_420, 3_426)).await);
    stage.to_buyer(&mut buyer, &bill).await.expect("the bill");
    look(&mut seller, &mut buyer, (4_421, 3_427)).await;
    look(&mut seller, &mut buyer, (4_422, 3_428)).await;
    assert_eq!(seller.state(), SellerState::Complete);
    assert_eq!(buyer.state(), BuyerState::Complete);
    for outcome in [seller.outcome(), buyer.outcome()] {
        let outcome = outcome.expect("an outcome");
        assert_eq!(outcome.result, OutcomeResult::Kept);
        assert_eq!(outcome.outpoint.as_deref(), Some(funded.as_str()));
        assert_eq!(outcome.funding_height, Some(101));
    }
}

#[tokio::test]
async fn a_channel_that_the_buyer_splices_before_it_pays_is_still_the_leased_one() {
    // The buyer decides when the preimage goes out, and has all that time to splice the channel.
    // A block that comes in during its look at the release leaves the height to the next look.
    for (restart, block_meanwhile) in [(false, false), (true, false), (false, true), (true, true)] {
        let stage = Stage::new(); // half the fee upfront, 4 320 blocks
        let (mut seller, mut buyer) = stage.opened().await;
        let node = &stage.seller_node;
        // A node that does not show the channel for some looks has said nothing about it.
        stage.world.lock().expect("world").hide_channel_lists = 100;
        for _ in 0..3 {
            assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        }
        stage.world.lock().expect("world").hide_channel_lists = 0;
        stage.confirm(&seller); // the third confirmation in block 200
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        if block_meanwhile {
            stage.world.lock().expect("world").next_heights = [200, 201].into();
        }
        let preimage = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
        assert_eq!(preimage.len(), 1);
        if block_meanwhile {
            assert_eq!(buyer.watch().funding_height, None);
            assert!(
                buyer
                    .tick(&stage.buyer_node, NOW)
                    .await
                    .expect("tick")
                    .is_empty()
            );
        }
        assert_eq!(buyer.watch().funding_height, Some(198));
        if restart {
            seller = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
            let lease = stage.lease_of(&buyer);
            buyer = BuyerRun::from_json(&buyer.to_json().expect("json"), lease).expect("stored");
        }

        stage.splice(2_000_000);
        stage.at_height(210);
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        assert_eq!(seller.state(), SellerState::Opened);
        let active = stage.peer_to_seller(&mut seller, &preimage[0]).await;
        let active = to_instance(active.expect("the preimage"));
        stage.to_buyer(&mut buyer, &active).await.expect("active");

        // Funded in block 198, so the lease's last block is 4 517.
        for at in [(211, 7), (212, 8), (213, 9), (4_516, 4_312)] {
            let out = stage.look(&mut seller, &mut buyer, at).await;
            assert!(out.is_empty(), "nothing is billed at {at:?}: {out:?}");
            assert_eq!(seller.state(), SellerState::Active, "at {at:?}");
        }
        let bill = to_instance(stage.look(&mut seller, &mut buyer, (4_517, 4_313)).await);
        assert_eq!(seller.state(), SellerState::Completing);
        let read = stage.to_buyer(&mut buyer, &bill).await;
        read.expect("the bill, which the buyer finds due as well");
    }
}

#[tokio::test]
async fn a_channel_spliced_while_the_buyer_waits_for_its_confirmations_is_paid_for() {
    for restart in [false, true] {
        let stage = Stage::new();
        let (seller, mut buyer) = stage.opened().await;
        confirm(
            &stage.world,
            seller.funding_outpoint().expect("an outpoint"),
            2,
        );
        let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(buyer.waiting_on(), Some("2 of 3 confirmations"));
        if restart {
            let lease = stage.lease_of(&buyer);
            buyer = BuyerRun::from_json(&buyer.to_json().expect("json"), lease).expect("stored");
        }

        stage.splice(2_000_000);
        stage.at_height(210);
        let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
        assert_eq!(out.len(), 1, "the preimage: {:?}", buyer.waiting_on());
        assert_eq!(buyer.state(), BuyerState::Released);
        assert_eq!(buyer.watch().funding_height, Some(199));
    }
}

#[tokio::test]
async fn a_channel_that_closes_during_the_buyers_look_is_not_paid_for() {
    let stage = Stage::new();
    let (seller, mut buyer) = stage.opened().await;
    stage.confirm(&seller);
    stage.world.lock().expect("world").close_after_lists = Some(1);
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(buyer.state(), BuyerState::Verifying);
    assert_eq!(
        buyer.waiting_on(),
        Some("our node has no channel at that funding outpoint")
    );
}

#[tokio::test]
async fn a_splice_below_the_leased_capacity_ends_the_lease_there() {
    use mostro_core::outcome::{ClosedBy as Closer, OutcomeResult};
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.active().await;
    stage.look(&mut seller, &mut buyer, (200, 100)).await;
    stage.splice(1_999_999);
    let out = stage.look(&mut seller, &mut buyer, (206, 6)).await;
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(seller.state(), SellerState::Closed);
    assert_eq!(buyer.state(), BuyerState::Closed);
    for outcome in [seller.outcome(), buyer.outcome()] {
        let outcome = outcome.expect("an outcome");
        assert_eq!(outcome.result, OutcomeResult::ClosedEarly);
        // No node says which of the two asked for a splice.
        assert_eq!(outcome.closer, Some(Closer::Unknown));
        assert_eq!(outcome.close_height, Some(201));
    }

    // One in a block after the lease's last one: the lease had run by then.
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.active().await;
    stage.look(&mut seller, &mut buyer, (200, 100)).await;
    stage.splice(1_000_000);
    let out = stage.look(&mut seller, &mut buyer, (4_426, 6)).await;
    assert_eq!(seller.state(), SellerState::Completing);
    let bill = to_instance(out);
    stage.to_buyer(&mut buyer, &bill).await.expect("the bill");
}

#[tokio::test]
async fn a_channel_that_was_spliced_and_then_closed_ends_the_lease() {
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.active().await;
    stage.look(&mut seller, &mut buyer, (200, 100)).await;
    stage.splice(3_000_000);
    stage.look(&mut seller, &mut buyer, (206, 6)).await;
    // The nodes know the close under the outpoint that the channel had last.
    {
        let mut world = stage.world.lock().expect("world");
        let channel = world.channels.remove(0);
        world.closed.insert(
            channel.outpoint,
            bipnip_ln::ClosedChannel {
                closer: bipnip_ln::Closer::Remote,
                close_height: Some(300),
                settling: false,
            },
        );
        world.height = Some(306);
    }
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(seller.state(), SellerState::Closed);
    assert_eq!(buyer.state(), BuyerState::Closed);
    let gone = seller.watch().gone.expect("gone");
    assert_eq!((gone.ending, gone.close_height), (Ending::Early, Some(300)));
}

#[tokio::test]
async fn a_lease_is_watched_by_its_outpoint_on_a_node_that_gives_no_channel_ids() {
    // LND: it gives no id, and it does not splice.
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.opened().await;
    stage.world.lock().expect("world").channels[0].channel_id = None;
    // Another channel of the two, without an id as well, is not the leased one.
    let other = OpenRequest {
        remote_pubkey: stage.buyer_node.id(),
        remote_addr: None,
        capacity_sat: 2_000_000,
        announce: true,
        feerate_sat_vb: 2,
    };
    stage.seller_node.open_channel(&other).await.expect("open");
    stage.world.lock().expect("world").channels[1].channel_id = None;
    stage.confirm(&seller);
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    let active = stage.peer_to_seller(&mut seller, &out[0]).await;
    let active = to_instance(active.expect("the preimage"));
    stage.to_buyer(&mut buyer, &active).await.expect("active");
    stage.look(&mut seller, &mut buyer, (200, 100)).await;
    for json in [seller.to_json(), buyer.to_json()] {
        let json = json.expect("json");
        // An agent from before splices were followed reads this file too.
        assert!(!json.contains("channel_id") && !json.contains("spliced_to"));
    }
    stage.close(&seller, bipnip_ln::Closer::Remote, Some(250));
    stage.look(&mut seller, &mut buyer, (256, 6)).await;
    assert_eq!(seller.state(), SellerState::Closed);
    assert_eq!(buyer.state(), BuyerState::Closed);
}

#[tokio::test]
async fn a_lease_closed_after_it_ran_still_pays_its_completion_share() {
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.active().await;
    stage.age(&seller, 4_320);
    let bill = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("tick"));
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert!(buyer.watch().ran(4_320));
    // The channel is closed before the bill arrives: our node saw the lease through.
    stage.close(&seller, bipnip_ln::Closer::Remote, None);
    let paid_before = stage.payments();
    stage.to_buyer(&mut buyer, &bill).await.expect("bill");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert_eq!(stage.payments(), paid_before + 1);
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert_eq!(seller.state(), SellerState::Complete);
}

#[tokio::test]
async fn the_buyer_pays_one_completion_invoice_per_lease() {
    let stage = Stage::new();
    let (seller, mut buyer) = stage.active().await;
    let contract = buyer.contract().clone();
    let completion_msat = contract.terms.completion_sat().expect("share") * 1000;
    stage.age(&seller, 4_320);
    let first = stage
        .bill(&stage.seller_node, &contract, completion_msat)
        .await;
    stage.to_buyer(&mut buyer, &first).await.expect("first");
    let kept = buyer.completion().expect("kept").clone();
    // Its payment is out and unresolved.
    stage.set_payment(&kept.payment_hash, PaymentState::InFlight);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert!(buyer.completion().is_some_and(|kept| kept.sent));
    assert_eq!(buyer.state(), BuyerState::Active);

    // A second invoice while the first can still be paid, and once it expired with its
    // payment still out: not taken either time, but looked at again, as that payment may fail.
    stage.set_clock(NOW + 3_600);
    let second = stage
        .bill(&stage.seller_node, &contract, completion_msat)
        .await;
    for at in [NOW + 10, NOW + 3_601] {
        let result = stage.to_buyer_at(&mut buyer, &second, at).await;
        assert!(matches!(result, Err(RunError::OutOfOrder(_))), "{result:?}");
        assert_eq!(buyer.completion().map(|k| &k.invoice), Some(&kept.invoice));
    }
    // The first payment failed: the second invoice, now that the first expired, is taken and
    // paid, once.
    stage.set_payment(
        &kept.payment_hash,
        PaymentState::Failed {
            reason: "no route".into(),
        },
    );
    let paid_before = stage.payments();
    stage
        .to_buyer_at(&mut buyer, &second, NOW + 3_601)
        .await
        .expect("second");
    buyer
        .tick(&stage.buyer_node, NOW + 3_601)
        .await
        .expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert_eq!(stage.payments(), paid_before + 1);
    // And nothing more.
    stage.set_clock(NOW + 7_200);
    let third = stage
        .bill(&stage.seller_node, &contract, completion_msat)
        .await;
    let result = stage.to_buyer_at(&mut buyer, &third, NOW + 7_201).await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(stage.payments(), paid_before + 1);
}

#[tokio::test]
async fn a_bill_for_another_lease_with_the_same_seller_is_not_paid() {
    // Two buyers lease on the same offer, so their completion shares are the same. The instance
    // hands one of them the other's bill, under the first lease's id.
    let stage = Stage::new();
    let mut other = stage.beside();
    other.buyer_node.secret = secret(9);
    other.buyer = Agent::new();
    let (mut seller, mut buyer) = stage.active().await;
    let (mut others_seller, _) = other.active().await;
    stage.age(&seller, 4_320);
    other.age(&others_seller, 4_320);
    let bill = to_instance(seller.tick(&stage.seller_node, NOW).await.expect("tick"));
    let others = others_seller.tick(&stage.seller_node, NOW).await;
    let others = lease_wire::read(&to_instance(others.expect("tick"))).expect("bill");
    let Incoming::CompletionInvoice { invoice, .. } = others else {
        panic!("not a completion invoice");
    };
    let swapped = lease_wire::completion_invoice(stage.order_id, buyer.contract(), invoice.invoice);
    let paid = stage.payments();
    let refused = stage.to_buyer(&mut buyer, &swapped).await;
    let Err(RunError::Step(LeaseStepError::Invoice(why))) = refused else {
        panic!("the other lease's bill was taken: {refused:?}");
    };
    assert!(why.contains("name this lease"), "{why}");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!((stage.payments(), buyer.completion()), (paid, None));

    // Its own is paid.
    stage.to_buyer(&mut buyer, &bill).await.expect("bill");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert_eq!(stage.payments(), paid + 1);
}

#[tokio::test]
async fn a_replacement_bill_waits_for_a_buyer_whose_clock_is_behind() {
    // The first bill never found a route, and the seller replaced it when it expired. By the
    // buyer's clock it is good for some seconds more: the new one is not refused for that.
    let stage = Stage::new();
    let (_seller, mut buyer) = stage.billed().await;
    let first = buyer.completion().expect("kept").clone();
    let paid_before = stage.payments();
    stage.no_route(true);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert!(!buyer.completion().expect("kept").sent);
    let second = stage.bill_again(&buyer, first.expires_at).await;
    let early = stage
        .to_buyer_at(&mut buyer, &second, first.expires_at - 5)
        .await;
    assert!(matches!(early, Err(RunError::OutOfOrder(_))), "{early:?}");
    assert_eq!(buyer.completion(), Some(&first));

    stage.no_route(false);
    let taken = stage
        .to_buyer_at(&mut buyer, &second, first.expires_at)
        .await;
    assert!(taken.expect("second").is_empty());
    assert_ne!(buyer.completion(), Some(&first));
    let at = first.expires_at;
    buyer.tick(&stage.buyer_node, at).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert_eq!(stage.payments(), paid_before + 1);

    // One that is looked at again and again ends with its own expiry, and one that comes after the
    // share was paid is refused for good.
    let stage = Stage::new();
    let (_seller, mut buyer) = stage.paying().await;
    let second = stage.bill_again(&buyer, NOW + 60).await;
    let late = stage.to_buyer_at(&mut buyer, &second, NOW + 3_660).await;
    let refused = |result: &Result<_, RunError>| {
        matches!(result, Err(RunError::Step(LeaseStepError::Invoice(_))))
    };
    assert!(refused(&late), "{late:?}");
    let hash = buyer.completion().expect("kept").payment_hash.clone();
    let preimage = "00".repeat(32);
    stage.set_payment(&hash, PaymentState::Succeeded { preimage });
    let paid = stage.to_buyer_at(&mut buyer, &second, NOW + 60).await;
    assert!(refused(&paid), "{paid:?}");
}

#[tokio::test]
async fn a_buyer_whose_last_bill_expired_unpaid_ends_unbilled() {
    const DAY: u64 = 86_400;
    let stage = Stage::new();
    let (_seller, mut buyer) = stage.billed().await;
    let expires_at = buyer.completion().expect("kept").expires_at;
    stage.no_route(true);
    for (at, state) in [
        (expires_at, BuyerState::Active),
        (NOW + 14 * DAY - 1, BuyerState::Active),
        (NOW + 14 * DAY, BuyerState::Unbilled),
    ] {
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
        assert_eq!(buyer.state(), state, "at {at}");
        let waits = buyer
            .waiting_on()
            .is_some_and(|why| why.contains("expired"));
        assert_eq!(waits, state == BuyerState::Active, "at {at}");
    }
    assert_eq!(stage.tries(), 0, "paid an invoice that had expired");

    // A reorganisation took the end back: the wait counts from the one that stands (#137).
    let stage = Stage::new();
    let (seller, mut buyer) = stage.billed().await;
    stage.no_route(true);
    for (confirmations, at, state) in [
        (2, NOW + 10 * DAY, BuyerState::Active),
        (4_320, NOW + 13 * DAY, BuyerState::Active),
        (4_320, NOW + 27 * DAY - 1, BuyerState::Active),
        (4_320, NOW + 27 * DAY, BuyerState::Unbilled),
    ] {
        stage.age(&seller, confirmations);
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
        assert_eq!(buyer.state(), state, "at {at}");
    }
}

#[tokio::test]
async fn a_share_that_was_being_paid_and_has_no_record_any_more_is_not_paid_again() {
    // Nobody can tell whether the payment that was out was made (#139).
    let stage = Stage::new();
    let (seller, mut buyer) = stage.paying().await;
    let kept = buyer.completion().expect("kept").clone();
    stage.forget_payment(&kept.payment_hash);
    let paid = stage.payments();
    let told = |buyer: &BuyerRun| {
        let why = buyer.waiting_on().unwrap_or_default();
        why.contains("no record") && why.contains("nothing more is paid")
    };
    // While the invoice is still good, and once it has expired.
    for at in [NOW + 60, kept.expires_at] {
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
        assert_eq!(stage.payments(), paid, "paid again");
        assert_eq!(buyer.completion(), Some(&kept));
        assert!(told(&buyer), "{:?}", buyer.waiting_on());
    }
    // Another bill is not taken, nor after a restart.
    let second = stage.bill_again(&buyer, kept.expires_at).await;
    let record = buyer.to_json().expect("json");
    let mut buyer = stage.stored(&buyer, &record);
    let at = kept.expires_at + 1;
    let result = stage.to_buyer_at(&mut buyer, &second, at).await;
    assert!(matches!(result, Err(RunError::OutOfOrder(_))), "{result:?}");
    // Nor while a reorganisation holds the lease below its length, or after it.
    for confirmations in [2, 4_320] {
        stage.age(&seller, confirmations);
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
        assert_eq!((buyer.completion(), stage.payments()), (Some(&kept), paid));
        assert_eq!(buyer.state(), BuyerState::Active);
    }
    // The lease ends two weeks after the end that stands, and says why, also after a restart.
    let over = at + 14 * 86_400;
    for (at, state) in [(over - 1, BuyerState::Active), (over, BuyerState::Unbilled)] {
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
        assert_eq!((buyer.state(), stage.payments()), (state, paid));
        assert!(told(&buyer), "{:?}", buyer.waiting_on());
    }
    let record = buyer.to_json().expect("json");
    let buyer = stage.stored(&buyer, &record);
    assert!(buyer.ended() && told(&buyer), "{:?}", buyer.waiting_on());
}

#[tokio::test]
async fn a_lease_that_closed_early_ends_closed_whatever_became_of_its_payment() {
    // As above (#139), and the channel goes while a reorganisation holds the lease below its
    // length: the share is not owed.
    let stage = Stage::new();
    let (seller, mut buyer) = stage.paying().await;
    let hash = buyer.completion().expect("kept").payment_hash.clone();
    stage.forget_payment(&hash);
    let paid = stage.payments();
    stage.age(&seller, 2);
    buyer.tick(&stage.buyer_node, NOW + 60).await.expect("tick");
    assert!(buyer.completion().is_some_and(|kept| kept.sent));
    stage.close(&seller, bipnip_ln::Closer::Remote, None);
    for at in [NOW + 120, NOW + 180] {
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
    }
    assert_eq!(buyer.state(), BuyerState::Closed);
    assert_eq!(stage.payments(), paid);
}

#[tokio::test]
async fn a_bill_whose_payment_failed_by_the_nodes_record_can_be_replaced() {
    // The record of a payment that was out is gone, and turns up again: it failed. Only that says
    // that the share was not paid (#139).
    let stage = Stage::new();
    let (_seller, mut buyer) = stage.paying().await;
    let kept = buyer.completion().expect("kept").clone();
    stage.forget_payment(&kept.payment_hash);
    stage.no_route(true);
    let second = stage.bill_again(&buyer, kept.expires_at).await;
    let at = kept.expires_at;
    buyer.tick(&stage.buyer_node, at).await.expect("tick");
    let waits = stage.to_buyer_at(&mut buyer, &second, at).await;
    assert!(matches!(waits, Err(RunError::OutOfOrder(_))), "{waits:?}");
    stage.set_payment(&kept.payment_hash, no_route());
    let taken = stage.to_buyer_at(&mut buyer, &second, at).await;
    assert!(taken.expect("second").is_empty());
    assert_ne!(buyer.completion().map(|k| &k.invoice), Some(&kept.invoice));
    stage.no_route(false);
    let paid = stage.payments();
    buyer.tick(&stage.buyer_node, at).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert_eq!(stage.payments(), paid + 1);

    // The same while the first bill is still good: it is that one that is paid again.
    let stage = Stage::new();
    let (_seller, mut buyer) = stage.paying().await;
    let hash = buyer.completion().expect("kept").payment_hash.clone();
    stage.set_payment(&hash, no_route());
    stage.no_route(true);
    buyer.tick(&stage.buyer_node, NOW + 60).await.expect("tick");
    assert!(buyer.completion().is_some_and(|kept| !kept.sent));
    assert_eq!(stage.tries(), 1);
    stage.no_route(false);
    buyer.tick(&stage.buyer_node, NOW + 90).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);

    // The record that says so is seen only as another bill is refused, and is gone after that.
    let stage = Stage::new();
    let (_seller, mut buyer) = stage.paying().await;
    let hash = buyer.completion().expect("kept").payment_hash.clone();
    stage.set_payment(&hash, no_route());
    let second = stage.bill_again(&buyer, NOW + 60).await;
    let waits = stage.to_buyer_at(&mut buyer, &second, NOW + 60).await;
    assert!(matches!(waits, Err(RunError::OutOfOrder(_))), "{waits:?}");
    stage.forget_payment(&hash);
    buyer.tick(&stage.buyer_node, NOW + 90).await.expect("tick");
    assert_eq!(buyer.completion().map(|k| &k.payment_hash), Some(&hash));
    assert_eq!(buyer.state(), BuyerState::Complete);
}

#[tokio::test]
async fn a_share_tried_again_without_an_answer_and_a_record_is_not_paid_again() {
    // The record said that the first try failed. The second may have gone out all the same: once
    // the record is gone, nobody can tell (#139).
    let stage = Stage::new();
    let (_seller, mut buyer) = stage.paying().await;
    let kept = buyer.completion().expect("kept").clone();
    stage.set_payment(&kept.payment_hash, no_route());
    let error = BackendError::Unavailable("no answer in time".into());
    stage.world.lock().expect("world").pays_nothing = Some(Err(error));
    let tried = buyer.tick(&stage.buyer_node, NOW + 60).await;
    assert!(tried.is_err() && stage.tries() == 1, "{tried:?}");
    stage.forget_payment(&kept.payment_hash);
    let paid = stage.payments();
    stage.no_route(false);
    let second = stage.bill_again(&buyer, kept.expires_at).await;
    for at in [NOW + 90, kept.expires_at] {
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
        assert_eq!(stage.payments(), paid, "paid again");
        assert_eq!(buyer.completion(), Some(&kept));
    }
    let at = kept.expires_at;
    let waits = stage.to_buyer_at(&mut buyer, &second, at).await;
    assert!(matches!(waits, Err(RunError::OutOfOrder(_))), "{waits:?}");
    let why = buyer.waiting_on().unwrap_or_default();
    assert!(why.contains("nothing more is paid"), "{why}");
}

#[tokio::test]
async fn a_payment_seen_out_only_as_another_bill_came_is_not_made_again() {
    // The try ended in an error although it went out, and another bill comes before the next look
    // at our node. Its record is gone after that (#139).
    let paid = PaymentState::Succeeded {
        preimage: "00".repeat(32),
    };
    for out in [PaymentState::InFlight, paid] {
        let stage = Stage::new();
        let (_seller, mut buyer) = stage.billed().await;
        let kept = buyer.completion().expect("kept").clone();
        let error = BackendError::Unavailable("no answer in time".into());
        stage.world.lock().expect("world").pays_nothing = Some(Err(error));
        assert!(buyer.tick(&stage.buyer_node, NOW).await.is_err());
        assert!(buyer.completion().is_some_and(|kept| !kept.sent));
        stage.no_route(false);

        stage.set_payment(&kept.payment_hash, out);
        let second = stage.bill_again(&buyer, NOW + 60).await;
        let refused = stage.to_buyer_at(&mut buyer, &second, NOW + 60).await;
        assert!(refused.is_err(), "{refused:?}");
        let mut buyer = stage.stored(&buyer, &buyer.to_json().expect("json"));
        stage.forget_payment(&kept.payment_hash);

        let paid = stage.payments();
        let at = kept.expires_at;
        let third = stage.bill_again(&buyer, at).await;
        let waits = stage.to_buyer_at(&mut buyer, &third, at).await;
        assert!(matches!(waits, Err(RunError::OutOfOrder(_))), "{waits:?}");
        for at in [NOW + 90, at] {
            buyer.tick(&stage.buyer_node, at).await.expect("tick");
            assert_eq!(stage.payments(), paid, "paid again");
        }
        assert_eq!(buyer.completion().map(|k| &k.invoice), Some(&kept.invoice));
    }
}

#[tokio::test]
async fn an_expired_completion_invoice_is_billed_again_until_the_seller_gives_up() {
    let stage = Stage::new();
    let (mut seller, _buyer) = stage.active().await;
    stage.age(&seller, 4_320);
    let mut bills = vec![seller.tick(&stage.seller_node, NOW).await.expect("tick")];
    assert_eq!(seller.state(), SellerState::Completing);
    let mut now = NOW;
    while seller.state() == SellerState::Completing {
        now += 86_401;
        stage.set_clock(now);
        let out = seller.tick(&stage.seller_node, now).await.expect("tick");
        if !out.is_empty() {
            assert_eq!(wire(&seller.pending().expect("pending")), wire(&out));
            bills.push(out);
        }
        assert!(bills.len() <= 8, "more invoices than the limit");
    }
    assert_eq!(seller.state(), SellerState::Unpaid);
    assert!(seller.ended());
    assert!(bills.len() > 1, "an expired invoice is replaced");
    let stored = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
    assert_eq!(stored.state(), SellerState::Unpaid);
}

#[tokio::test]
async fn a_completion_invoice_our_node_may_have_deleted_as_paid_ends_the_lease_unsaid() {
    // Billed again, the buyer could pay the share twice; called unpaid, a buyer who paid would be
    // blamed in public.
    let stage = Stage::new();
    let (mut seller, _buyer) = stage.active().await;
    let node = &stage.seller_node;
    stage.age(&seller, 4_320);
    let bill = seller.tick(node, NOW).await.expect("tick");
    assert!(!bill.is_empty());
    stage.world.lock().expect("world").forgets_old_invoices = true;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Completing, "still payable");

    let later = NOW + 86_401;
    stage.set_clock(later);
    assert!(seller.tick(node, later).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Closed);
    assert!(seller.outcome().is_none());
    assert!(seller.finished());
}

#[tokio::test]
async fn a_buyer_never_billed_ends_unbilled() {
    let stage = Stage::new();
    let (seller, mut buyer) = stage.active().await;
    stage.age(&seller, 4_320);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Active);
    assert!(buyer.waiting_on().is_some());
    buyer
        .tick(&stage.buyer_node, NOW + 13 * 86_400)
        .await
        .expect("tick");
    assert_eq!(buyer.state(), BuyerState::Active);
    buyer
        .tick(&stage.buyer_node, NOW + 14 * 86_400)
        .await
        .expect("tick");
    assert_eq!(buyer.state(), BuyerState::Unbilled);
    assert!(buyer.ended());
}

#[tokio::test]
async fn a_lease_paid_all_upfront_is_watched_to_its_end() {
    let stage = Stage::with_upfront(100);
    let (mut seller, mut buyer) = stage.active().await;
    // A command may stop here; the daemon keeps watching.
    assert!(seller.at_rest() && buyer.at_rest());
    assert!(!seller.finished() && !buyer.finished());
    assert!(seller.watching() && buyer.watching());
    let contract = buyer.contract().clone();
    assert_eq!(contract.terms.completion_sat(), Ok(0));

    // Nothing is owed, whatever is billed.
    stage.age(&seller, 4_320);
    let extra = stage.bill(&stage.seller_node, &contract, 1_000).await;
    let result = stage.to_buyer(&mut buyer, &extra).await;
    assert!(
        matches!(result, Err(RunError::Step(LeaseStepError::Invoice(_)))),
        "{result:?}"
    );
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Complete);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Complete);
    assert!(seller.ended() && buyer.ended());
}

/// An offer the instance never answered ends the run an hour after the offer expires (#83). One
/// that reached a relay while the instance was down is never read, and the run waited in
/// `Offering` for good. Nothing is locked while offering, so nothing is lost by it. The hour
/// leaves room for an answer sent in time that reaches us late; `tick` never ends it. An offer
/// the instance listed and nobody took ends the same way (#98).
#[tokio::test]
async fn a_seller_whose_offer_is_never_answered_ends_an_hour_after_the_offer_expires() {
    let stage = Stage::new();
    let (mut run, _offer) =
        SellerRun::offer(stage.instance_key(), stage.offer.clone(), 1, 7, SELLER);
    let given_up_at = stage.offer.expires_at + OFFER_ANSWER_GRACE_SECS;
    assert!(
        run.tick(&stage.seller_node, given_up_at)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(run.state(), SellerState::Offering);
    assert!(!run.expire_unanswered(given_up_at - 1));
    assert_eq!(run.state(), SellerState::Offering);
    assert!(run.expire_unanswered(given_up_at));
    assert_eq!(run.state(), SellerState::Canceled);
    assert!(run.finished());
    assert!(run.pending().expect("pending").is_empty());

    // An answered offer nobody took ends the same way: the instance marks it expired and tells
    // the seller nothing, and refuses a take after the expiry (#98). No invoice exists before a
    // take, so nothing is locked either.
    let mut open = stage.offered().await;
    assert!(!open.expire_unanswered(given_up_at - 1));
    assert_eq!(open.state(), SellerState::Open);
    assert!(open.expire_unanswered(given_up_at));
    assert_eq!(open.state(), SellerState::Canceled);
    assert!(open.finished());
    assert!(open.pending().expect("pending").is_empty());

    // Giving an open offer up loses no take: the instance takes none after the expiry, and one it
    // took before is stale to us by the time the grace is over (asserted where the grace is set).

    // A taken offer is past the point where the run may give it up.
    let (mut taken, _buyer, _invoice) = stage.taken().await;
    assert_eq!(taken.state(), SellerState::Invoiced);
    assert!(!taken.expire_unanswered(given_up_at));
    assert_eq!(taken.state(), SellerState::Invoiced);
}

/// A seller checks its offer's rules on its own node's graph when a take arrives: the instance
/// checked them on its graph, which the seller does not take on its word.
#[tokio::test]
async fn a_seller_checks_its_offers_rules_on_its_own_graph() {
    let mut stage = Stage::new();
    stage.offer.rules = mostro_core::rules::Rules {
        min_channels: 1,
        min_capacity_sat: 500_000,
    };
    let mut seller = stage.offered().await;
    let (_buyer, take) = stage.take(stage.take_request()).await;
    // The buyer's node is not in the seller's graph yet: no invoice, looked at again later.
    let result = stage.to_seller(&mut seller, &take).await;
    assert!(matches!(result, Err(RunError::OutOfOrder(_))), "{result:?}");
    assert_eq!(seller.state(), SellerState::Open);
    let buyer_node = stage.buyer_node.id();
    stage
        .world
        .lock()
        .expect("world")
        .graph
        .insert(buyer_node.clone(), (1, 499_999));
    let result = stage.to_seller(&mut seller, &take).await;
    assert!(matches!(result, Err(RunError::OutOfOrder(_))), "{result:?}");
    stage
        .world
        .lock()
        .expect("world")
        .graph
        .insert(buyer_node, (1, 500_000));
    let invoice = stage.to_seller(&mut seller, &take).await.expect("take");
    assert_eq!(invoice.len(), 1);
    assert_eq!(seller.state(), SellerState::Invoiced);
}

/// With `allowed_peers` set, a seller asks whether it may open to the buyer's node before it sends
/// an invoice: once the buyer has paid, a channel it is not allowed to open costs the buyer the
/// wait for its money. The instance hears at once, so the buyer has its bond back too.
#[tokio::test]
async fn a_seller_bills_only_a_buyer_it_may_open_to() {
    use nostr_sdk::prelude::Client;

    use crate::config::PolicyConfig;
    use crate::daemon::policy::{Ask, Grant, Guard, PolicyStore};
    use crate::lease::link::{Link, step_seller};
    use crate::lease::store::LeaseStore;

    let stage = Stage::new();
    let dir = std::env::temp_dir().join(format!("bipnip-seller-peers-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let grants = PolicyStore::open(&dir).expect("store");
    let only = |allowed_peers: Vec<String>| PolicyConfig {
        allowed_peers,
        ..Default::default()
    };
    let grant = || Grant::new("seller-01".into(), NOW, Ask::default(), false);
    let (_buyer, take) = stage.take(stage.take_request()).await;
    let (buyer, another) = (stage.buyer_node.id(), stage.seller_node.id());

    for policy in [only(vec![another.clone(), buyer.clone()]), only(vec![])] {
        let guard = Guard::new(&stage.seller_node, &grants, &policy, grant());
        let mut seller = stage.offered().await;
        let (incoming, sender) = Stage::sent(&take, &stage.instance, &stage.seller.trade);
        let out = seller.on_message(incoming, &sender, &guard, NOW).await;
        let bill = to_instance(out.expect("take"));
        assert_eq!(bill.get_inner_message_kind().action, Action::LeaseInvoice);
        assert_eq!(seller.state(), SellerState::Invoiced);
        assert_eq!(seller.take_note(), None);
    }

    let policy = only(vec![another]);
    let guard = Guard::new(&stage.seller_node, &grants, &policy, grant());
    let invoices = || stage.world.lock().expect("world").invoices.len();
    let before = invoices();
    let mut seller = stage.offered().await;
    let (incoming, sender) = Stage::sent(&take, &stage.instance, &stage.seller.trade);
    let out = seller.on_message(incoming, &sender, &guard, NOW).await;
    let answer = to_instance(out.expect("take"));
    let answer = answer.get_inner_message_kind();
    assert_eq!(
        (&answer.action, answer.id),
        (&Action::Cancel, Some(stage.order_id))
    );
    assert_eq!(seller.state(), SellerState::Canceled);
    assert!(!seller.finished(), "the instance was not told yet");
    assert_eq!(invoices(), before, "nothing to pay");

    // The step that reads the take tells the operator why, once.
    let mut seller = stage.offered().await;
    let take = lease_wire::seal_for_peer(&take, &stage.instance, stage.seller.trade.public_key());
    let mut link = Link::shared(
        Client::default(),
        stage.seller.identity.clone(),
        stage.seller.trade.clone(),
        stage.instance_key(),
        0,
    );
    link.deliver(vec![take.expect("seal")], true);
    let leases = LeaseStore::open(&dir).expect("store");
    let report = step_seller(&mut seller, &mut link, &guard, &leases, NOW).await;
    let problems = report.expect("step").problems;
    let told = |problem: &&String| problem.contains("allowed_peers") && problem.contains(&buyer);
    assert_eq!(problems.iter().filter(told).count(), 1, "{problems:?}");
    assert_eq!(seller.state(), SellerState::Canceled);
    assert_eq!(seller.take_note(), None);

    // That link has no relay, so the instance is still owed the cancel, after a restart too.
    let json = seller.to_json().expect("json");
    let owing = || SellerRun::from_json(&json).expect("stored");
    assert!(!owing().finished() && owing().send_again_due(NOW, Repeats::Once));
    let again = to_instance(owing().pending().expect("pending"));
    let again = again.get_inner_message_kind();
    assert_eq!(
        (&again.action, again.id, again.request_id),
        (&Action::Cancel, Some(stage.order_id), Some(NOW))
    );
    // Until a relay took it, or the instance canceled the lease itself, or 48 hours passed, when
    // it has: on a round that could not read the relays, too.
    let (mut sent, mut canceled, mut late) = (owing(), owing(), owing());
    sent.note_sent(NOW + 1);
    let word = Message::new_order(Some(stage.order_id), None, None, Action::Canceled, None);
    stage.to_seller(&mut canceled, &word).await.expect("word");
    link.deliver_failed("the relays could not be read this round".into());
    for (at, given_up) in [(48 * 3_600 - 1, false), (48 * 3_600, true)] {
        let step = step_seller(&mut late, &mut link, &guard, &leases, NOW + at).await;
        assert_eq!(step.expect("step").sent, 0);
        assert_eq!(late.finished(), given_up);
        assert_eq!(leases.load().expect("load").sellers[0].finished(), given_up);
    }
    let _ = std::fs::remove_dir_all(&dir);
    for run in [sent, canceled, late] {
        assert!(run.finished() && !run.send_again_due(NOW + 2, Repeats::Once));
        assert!(run.pending().expect("pending").is_empty());
    }
    // Only a run that ended owes one.
    let open = json.replace("\"state\":\"canceled\"", "\"state\":\"open\"");
    assert_ne!(open, json);
    assert!(SellerRun::from_json(&open).is_err());
}

/// A seller's run that ended by itself over a take at `since`, as it is stored while no relay took
/// its cancel, and the instance it is with.
pub(crate) async fn owing_a_cancel(since: u64) -> (PublicKey, SellerRun) {
    let stage = Stage::new();
    let open = stage.offered().await.to_json().expect("json");
    let mut stored: serde_json::Value = serde_json::from_str(&open).expect("a record");
    stored["state"] = "canceled".into();
    stored["cancel_owed"] = since.into();
    let run = SellerRun::from_json(&stored.to_string()).expect("stored");
    (stage.instance_key(), run)
}

#[tokio::test]
async fn a_finished_lease_owes_a_signed_outcome_its_author_can_be_checked_against() {
    use mostro_core::outcome::{ClosedBy as Closer, Outcome, OutcomeResult, Role};
    let stage = Stage::with_upfront(100);
    let (mut seller, mut buyer) = stage.active().await;
    let contract = buyer.contract().clone();
    // Nothing is owed while the lease runs.
    assert!(seller.outcome().is_none() && !seller.outcome_owed());
    stage.age(&seller, 4_320);
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    for (outcome, event_of, keys, role) in [
        (
            seller.outcome(),
            seller.outcome_event(),
            &stage.seller.identity,
            Role::Seller,
        ),
        (
            buyer.outcome(),
            buyer.outcome_event(),
            &stage.buyer.identity,
            Role::Buyer,
        ),
    ] {
        let outcome = outcome.expect("an outcome");
        assert_eq!(outcome.result, OutcomeResult::Kept);
        assert_eq!(outcome.subject, contract.id());
        assert_eq!(outcome.nodes, [contract.seller_node, contract.buyer_node]);
        assert!(
            outcome.outpoint.is_some(),
            "an announced channel names its outpoint"
        );
        let event = event_of
            .expect("owed")
            .expect("valid")
            .finalize(keys)
            .expect("signs");
        let read = Outcome::from_event(&event).expect("reads");
        assert_eq!(read, outcome);
        assert_eq!(read.author_node(&event, NOW), Ok(role));
    }
    // Owed until published; then finished, and still so when read back.
    assert!(seller.outcome_owed() && !seller.finished() && seller.ended());
    assert!(
        seller.watching(),
        "a run that owes its outcome takes no slot"
    );
    seller.set_outcome_sent();
    assert!(seller.finished());
    let stored = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
    assert!(stored.finished());

    // A lease the seller closed early: closed-early, and the seller as the closer.
    let stage = Stage::new();
    let (mut seller, _buyer) = stage.active().await;
    stage.age(&seller, 100);
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    stage.close(&seller, bipnip_ln::Closer::Local, Some(250));
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    let outcome = seller.outcome().expect("an outcome");
    assert_eq!(outcome.result, OutcomeResult::ClosedEarly);
    assert_eq!(outcome.closer, Some(Closer::Party(Role::Seller)));
    assert_eq!(
        (outcome.funding_height, outcome.close_height),
        (Some(101), Some(250))
    );
}

#[tokio::test]
async fn runs_stored_before_the_watch_still_load() {
    let stage = Stage::new();
    let (seller, buyer) = stage.active().await;
    let strip = |json: String, keys: &[&str]| {
        let mut value: serde_json::Value = serde_json::from_str(&json).expect("json");
        for key in keys {
            value.as_object_mut().expect("object").remove(*key);
        }
        value.to_string()
    };
    let old = strip(
        seller.to_json().expect("json"),
        &["watch", "ended_at", "completion_issued"],
    );
    let loaded = SellerRun::from_json(&old).expect("an older seller record");
    assert_eq!(loaded.state(), SellerState::Active);
    assert_eq!(loaded.watch(), &crate::lease::watch::Watch::default());
    let old = strip(
        buyer.to_json().expect("json"),
        &["watch", "ended_at", "completion"],
    );
    let loaded = BuyerRun::from_json(&old, stage.lease_of(&buyer)).expect("an older buyer record");
    assert_eq!(loaded.state(), BuyerState::Active);
    assert!(loaded.completion().is_none());
}

#[tokio::test]
async fn messages_from_the_wrong_sender_do_nothing() {
    let stage = Stage::new();
    let stranger = Keys::generate();
    let (mut seller, mut buyer, invoice) = stage.taken().await;

    // An invoice that does not come from the instance is not paid.
    let (incoming, sender) = Stage::sent(&invoice, &stranger, &stage.buyer.trade);
    let result = buyer
        .on_message(incoming, &sender, &stage.buyer_node, NOW)
        .await;
    assert!(matches!(result, Err(RunError::Sender)), "{result:?}");
    assert_eq!(buyer.state(), BuyerState::Taking);
    assert!(stage.world.lock().expect("world").payments.is_empty());

    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let report = stage.open(&mut seller).await;
    stage.to_buyer(&mut buyer, &report).await.expect("report");
    stage.confirm(&seller);
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    let [Outgoing::ToPeer { message, .. }] = out.as_slice() else {
        panic!("expected the preimage for the peer, got {out:?}");
    };

    // A preimage the instance relays, or a stranger sends, settles nothing.
    for from in [&stage.instance, &stranger] {
        let (incoming, sender) = Stage::sent(message, from, &stage.seller.trade);
        let result = seller
            .on_message(incoming, &sender, &stage.seller_node, NOW)
            .await;
        assert!(matches!(result, Err(RunError::Sender)), "{result:?}");
    }
    assert_eq!(seller.state(), SellerState::Opened);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);

    // And it is never wrapped for the instance.
    let misdirected = Outgoing::ToInstance(message.clone()).seal(
        &stage.buyer.identity,
        &stage.buyer.trade,
        stage.instance_key(),
        0,
    );
    assert!(matches!(misdirected, Err(WireError::Shape(_))));

    // A changed peer key is refused.
    let result = stage
        .to_seller(&mut seller, &stage.peer_key(&stranger))
        .await;
    assert!(matches!(result, Err(RunError::OutOfOrder(_))), "{result:?}");
    stage
        .peer_to_seller(&mut seller, &out[0])
        .await
        .expect("the buyer's own preimage still settles");
    assert_eq!(seller.state(), SellerState::Active);
}

#[tokio::test]
async fn a_take_that_is_not_the_offer_gets_no_invoice() {
    let stage = Stage::new();
    let mut seller = stage.offered().await;

    let mut cheaper = stage.take_request();
    cheaper.terms.fee_ppm = 1;
    let (_, take) = stage.take(cheaper).await;
    let result = stage.to_seller(&mut seller, &take).await;
    assert!(
        matches!(result, Err(RunError::Wire(WireError::Invalid(_)))),
        "{result:?}"
    );
    assert_eq!(seller.state(), SellerState::Open);
    assert!(stage.world.lock().expect("world").invoices.is_empty());

    // A message about another order is not ours.
    let other = Message::new_order(
        Some(Uuid::new_v4()),
        None,
        None,
        Action::TradePubkey,
        Some(Payload::Peer(Peer::new(
            stage.buyer.trade.public_key().to_hex(),
            None,
        ))),
    );
    let result = stage.to_seller(&mut seller, &other).await;
    assert!(matches!(result, Err(RunError::OtherOrder)), "{result:?}");

    // The offer is still open for a proper take.
    let (_, take) = stage.take(stage.take_request()).await;
    stage.to_seller(&mut seller, &take).await.expect("take");
    assert_eq!(seller.state(), SellerState::Invoiced);
}

#[tokio::test]
async fn an_invoice_for_another_lease_is_not_paid() {
    let stage = Stage::new();
    let (_seller, mut buyer, invoice) = stage.taken().await;
    let Incoming::UpfrontInvoice { invoice, .. } = lease_wire::read(&invoice).expect("invoice")
    else {
        panic!("not an invoice");
    };
    let mut other = buyer.contract().clone();
    other.created_at += 1;
    let wrong = lease_wire::upfront_invoice(stage.order_id, &other, invoice.invoice);
    let result = stage.to_buyer(&mut buyer, &wrong).await;
    assert!(
        matches!(result, Err(RunError::Wire(WireError::NotOurs(_)))),
        "{result:?}"
    );
    assert_eq!(buyer.state(), BuyerState::Taking);
    assert!(stage.world.lock().expect("world").payments.is_empty());
}

#[tokio::test]
async fn a_channel_that_existed_before_the_lease_is_not_paid_for() {
    let stage = Stage::new();
    // The seller opened a channel to the buyer some time ago, with the very terms on offer.
    let old = stage
        .seller_node
        .open_channel(&OpenRequest {
            remote_pubkey: stage.buyer_node.id(),
            remote_addr: None,
            capacity_sat: 2_000_000,
            announce: true,
            feerate_sat_vb: 2,
        })
        .await
        .expect("an earlier channel");
    confirm(&stage.world, &old, 500);

    let (seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    // It reports the old channel instead of opening one.
    let report =
        lease_wire::channel_opened(stage.order_id, buyer.contract(), &old).expect("report");
    let result = stage.to_buyer(&mut buyer, &report).await;
    assert!(
        matches!(result, Err(RunError::Step(LeaseStepError::Channel(_)))),
        "{result:?}"
    );
    assert_eq!(buyer.state(), BuyerState::Paid);
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(stage.payment(&buyer).await, PaymentState::InFlight);
    assert_eq!(seller.state(), SellerState::Invoiced);
}

/// The instance cancels, and our node fails at giving the payment back. The cancel is kept with the
/// run: it is not read again if the relays fail next, and no channel may be opened then.
#[tokio::test]
async fn a_cancel_is_kept_although_the_node_failed_at_giving_the_payment_back() {
    for paid in [true, false] {
        let stage = Stage::new();
        let (mut seller, mut buyer, invoice) = stage.taken().await;
        if paid {
            stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
            assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);
        }
        stage.world.lock().expect("world").fail_cancels = 1;
        let failed = stage.to_seller(&mut seller, &stage.canceled()).await;
        assert!(
            matches!(failed, Err(RunError::Step(LeaseStepError::Node(_)))),
            "{failed:?}"
        );
        assert_eq!(seller.state(), SellerState::Invoiced);
        let stored = seller.to_json().expect("stored");
        let mut seller = SellerRun::from_json(&stored).expect("loaded");
        let step = seller.tick(&stage.seller_node, NOW).await;
        assert!(step.expect("tick").is_empty());
        assert_eq!(seller.state(), SellerState::Canceled, "paid: {paid}");
        assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);
        assert_eq!(stage.world.lock().expect("world").opens_asked, 0);
    }
}

#[tokio::test]
async fn a_seller_ends_a_lease_whose_invoice_nobody_can_pay_any_more() {
    let stage = Stage::new();
    let (mut seller, buyer, _invoice) = stage.taken().await;
    // As long as it can be paid, the seller waits.
    let waits = seller.step(&stage.seller_node, NOW, &|_| Ok(())).await;
    assert!(waits.expect("step").is_empty());
    assert_eq!(seller.state(), SellerState::Invoiced);
    // A cancel that could not be saved leaves the invoice canceled at our node, and the lease on
    // disk as it was.
    seller.cancel(&stage.seller_node, 9).await.expect("cancel");
    seller.cancel_not_saved(SellerState::Invoiced);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);
    let stored = seller.to_json().expect("stored");
    let mut seller = SellerRun::from_json(&stored).expect("loaded");
    let notice = seller.step(&stage.seller_node, NOW, &|_| Ok(())).await;
    let notice = to_instance(notice.expect("step"));
    assert_eq!(notice.get_inner_message_kind().action, Action::Cancel);
    assert_eq!(seller.state(), SellerState::Canceled);
}

#[tokio::test]
async fn a_cancel_before_the_channel_gives_the_payment_back() {
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    assert_eq!(stage.payment(&buyer).await, PaymentState::InFlight);

    stage
        .to_seller(&mut seller, &stage.canceled())
        .await
        .expect("canceled");
    assert_eq!(seller.state(), SellerState::Canceled);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);
    stage
        .to_buyer(&mut buyer, &stage.canceled())
        .await
        .expect("canceled");
    assert_eq!(buyer.state(), BuyerState::Canceled);
    assert!(matches!(
        stage.payment(&buyer).await,
        PaymentState::Failed { .. }
    ));

    // Nothing more happens on either side.
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(stage.channels(), 0);
}

#[tokio::test]
async fn an_instance_cannot_cancel_a_lease_whose_payment_is_locked_and_channel_open() {
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.opened().await;

    stage
        .to_seller(&mut seller, &stage.canceled())
        .await
        .expect("canceled");
    stage
        .to_buyer(&mut buyer, &stage.canceled())
        .await
        .expect("canceled");
    // The seller keeps the payment locked and waits; the buyer's node still sees its payment
    // locked, so the buyer goes on checking the channel.
    assert_eq!(seller.state(), SellerState::Opened);
    assert!(seller.canceled_by_instance());
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);
    assert_eq!(buyer.state(), BuyerState::Verifying);

    stage.confirm(&seller);
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    stage
        .peer_to_seller(&mut seller, &out[0])
        .await
        .expect("preimage");
    assert_eq!(seller.state(), SellerState::Active);
    assert!(matches!(
        stage.payment(&buyer).await,
        PaymentState::Succeeded { .. }
    ));
}

#[tokio::test]
async fn no_preimage_is_released_for_a_payment_that_came_back() {
    let stage = Stage::new();
    let (seller, mut buyer) = stage.opened().await;

    // The seller's node gives the payment back; the channel then confirms anyway.
    stage
        .seller_node
        .cancel_hold_invoice(&buyer.contract().payment_hash)
        .await
        .expect("cancel");
    stage.confirm(&seller);
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Canceled);
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
}

#[tokio::test]
async fn a_seller_gives_the_payment_back_before_its_lock_runs_out() {
    // The funding transaction never confirms, so the buyer never releases the preimage (#67).
    // Waiting past the payment's expiry would only make the hop before the seller go on chain.
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.opened().await;
    let expiry = 400;
    stage.lock_expires_at(&buyer, expiry);

    // One block before the margin the seller still waits.
    stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS - 1);
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Opened);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);

    // Within it, the seller gives the payment back and the lease is over.
    stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS);
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Canceled);
    assert!(seller.ended());
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);

    // The buyer sees its payment back and is over too, with nothing released.
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Canceled);
}

#[tokio::test]
async fn a_seller_whose_channel_closed_before_the_preimage_gives_the_payment_back_at_once() {
    // Soak run 3 (#85): the buyer's node force-closed the channel on a reorganisation deeper than
    // its funding, before the buyer had verified it. Nothing can come of the lease, and the lock
    // was still far off.
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.opened().await;
    stage.lock_expires_at(&buyer, 400);
    stage.at_height(200);
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Opened);

    stage.close(&seller, bipnip_ln::Closer::Remote, None);
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Canceled);
    assert!(seller.ended());
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);

    // The buyer sees its payment back and ends, with nothing released.
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Canceled);
}

#[tokio::test]
async fn a_seller_whose_channel_was_spliced_and_closed_gives_the_payment_back_at_once() {
    // As above. The node knows the close under the outpoint that the channel had last.
    let stage = Stage::new();
    let (mut seller, buyer) = stage.opened().await;
    stage.lock_expires_at(&buyer, 400);
    stage.confirm(&seller);
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    stage.splice(2_000_000);
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Opened);

    let closed = bipnip_ln::ClosedChannel {
        closer: bipnip_ln::Closer::Remote,
        close_height: None,
        settling: false,
    };
    {
        let mut world = stage.world.lock().expect("world");
        let channel = world.channels.remove(0);
        world.closed.insert(channel.outpoint, closed);
    }
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Canceled);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);
}

#[tokio::test]
async fn a_seller_whose_node_cannot_list_closed_channels_still_gives_the_payment_back_in_time() {
    // The look for a closed channel (#85) must never hold up the one at the payment's lock (#67).
    let stage = Stage::new();
    let (mut seller, buyer) = stage.opened().await;
    stage.world.lock().expect("world").closed_lookup_fails = true;
    let expiry = 400;
    stage.lock_expires_at(&buyer, expiry);
    let node = &stage.seller_node;

    stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS - 1);
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Opened);

    stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS);
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Canceled);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Canceled);
}

#[tokio::test]
async fn a_buyer_whose_preimage_came_too_late_ends_when_its_payment_comes_back() {
    // The channel confirms in the last blocks of the lock: the buyer releases the preimage, but
    // the seller has already given the payment back (#67). The buyer's run must still end.
    let stage = Stage::new();
    let (mut seller, mut buyer) = stage.opened().await;
    let expiry = 400;
    stage.lock_expires_at(&buyer, expiry);
    stage.confirm(&seller);
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(out.len(), 1, "the preimage");
    assert_eq!(buyer.state(), BuyerState::Released);

    // The preimage has not reached the seller when its lock runs out.
    stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS);
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert_eq!(seller.state(), SellerState::Canceled);

    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Canceled);
    assert!(buyer.ended());
}

#[tokio::test]
async fn a_seller_that_stopped_after_giving_the_payment_back_ends_on_its_next_look() {
    // The run gave the payment back and stopped before `Canceled` was saved (#67). Its node now
    // reports no locked HTLC at all, so the expiry alone would keep the run `Opened` for good.
    let stage = Stage::new();
    let (mut seller, buyer) = stage.opened().await;
    stage.lock_expires_at(&buyer, 400);
    stage.at_height(100);
    stage
        .seller_node
        .cancel_hold_invoice(&buyer.contract().payment_hash)
        .await
        .expect("cancel");
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Canceled);
    assert!(seller.ended());
}

#[tokio::test]
async fn a_buyer_whose_payment_comes_back_before_the_channel_report_ends() {
    // The seller's channel report never reached the buyer, and the seller later gave the payment
    // back at the end of its lock (#67). No message is left to come: the buyer's own node ends it.
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    assert_eq!(buyer.state(), BuyerState::Paid);
    let _lost = stage.open(&mut seller).await;
    let expiry = 400;
    stage.lock_expires_at(&buyer, expiry);

    // While the payment is still locked, the buyer waits.
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Paid);

    stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS);
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert_eq!(seller.state(), SellerState::Canceled);

    // Once the invoice has expired: until then the buyer tries it again.
    assert!(
        buyer
            .tick(&stage.buyer_node, upfront_expiry(&invoice))
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Canceled);
    assert!(buyer.ended());
}

/// When the seller's upfront invoice in `message` expires.
fn upfront_expiry(message: &Message) -> u64 {
    let Ok(Incoming::UpfrontInvoice { invoice, .. }) = lease_wire::read(message) else {
        panic!("not the seller's invoice");
    };
    let parsed = Bolt11Invoice::from_str(&invoice.invoice).expect("invoice");
    parsed.expires_at().expect("a time").as_secs()
}

#[tokio::test]
async fn an_upfront_payment_the_node_gave_up_on_is_made_again() {
    // The node stopped looking for a route after the payment had counted as out, or has no record
    // of it: the seller's invoice is still good, and is paid again. The same for a run that found
    // its payment under way after a restart.
    for restarted in [false, true] {
        let stage = Stage::new();
        let (mut seller, mut buyer, invoice) = stage.taken().await;
        let hash = buyer.contract().payment_hash.clone();
        let before = buyer.to_json().expect("json");
        stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        if restarted {
            buyer = stage.stored(&buyer, &before);
            stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
        }
        assert_eq!(buyer.state(), BuyerState::Paid);

        stage.no_route(true);
        for (known, at) in [(Some(no_route()), NOW + 60), (None, NOW + 120)] {
            match known {
                Some(state) => stage.set_payment(&hash, state),
                None => stage.forget_payment(&hash),
            }
            let tries = stage.tries();
            buyer.tick(&stage.buyer_node, at).await.expect("tick");
            assert_eq!(
                (buyer.state(), stage.tries()),
                (BuyerState::Paid, tries + 1)
            );
            let why = buyer.waiting_on().expect("a reason");
            assert!(why.contains("upfront") && why.contains("no route"), "{why}");
            // The invoice is kept over a restart.
            let record = buyer.to_json().expect("json");
            buyer = stage.stored(&buyer, &record);
        }
        stage.no_route(false);
        buyer
            .tick(&stage.buyer_node, NOW + 180)
            .await
            .expect("tick");
        assert_eq!(
            (buyer.state(), buyer.waiting_on()),
            (BuyerState::Paid, None)
        );
        assert_eq!(stage.payment(&buyer).await, PaymentState::InFlight);

        // The lease goes on, and an agent from before the invoice was kept can read its record.
        let report = stage.open(&mut seller).await;
        assert!(buyer.to_json().expect("json").contains("upfront_invoice"));
        stage.to_buyer(&mut buyer, &report).await.expect("report");
        assert_eq!(buyer.state(), BuyerState::Verifying);
        assert!(!buyer.to_json().expect("json").contains("upfront_invoice"));
        // From here on a payment that failed is not made again.
        stage.set_payment(&hash, no_route());
        let out = buyer.tick(&stage.buyer_node, NOW + 180).await;
        assert!(out.expect("tick").is_empty());
        assert_eq!(stage.payment(&buyer).await, no_route());
    }
}

#[tokio::test]
async fn an_upfront_payment_that_keeps_failing_ends_with_its_invoice() {
    let stage = Stage::new();
    let (_seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    stage.set_payment(&buyer.contract().payment_hash, no_route());
    stage.no_route(true);
    let expires_at = upfront_expiry(&invoice);
    for (at, state, tries) in [
        (NOW + 60, BuyerState::Paid, 1),
        (expires_at - 1, BuyerState::Paid, 2),
        (expires_at, BuyerState::Canceled, 2),
    ] {
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
        assert_eq!((buyer.state(), stage.tries()), (state, tries), "at {at}");
    }
    assert_eq!(buyer.waiting_on(), None);
    assert!(!buyer.to_json().expect("json").contains("upfront_invoice"));
}

#[tokio::test]
async fn an_upfront_invoice_dated_ahead_is_not_paid_again_for_longer() {
    // The seller writes the date. An hour and 48 hours after the take no invoice made in time for
    // it is good any more, whatever this one says.
    let stage = Stage::new();
    stage.set_clock(NOW + 365 * 86_400);
    let (_seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    stage.set_payment(&buyer.contract().payment_hash, no_route());
    stage.no_route(true);
    let over = NOW + 49 * 3_600;
    assert!(upfront_expiry(&invoice) > over);
    for (at, state) in [(over - 1, BuyerState::Paid), (over, BuyerState::Canceled)] {
        buyer.tick(&stage.buyer_node, at).await.expect("tick");
        assert_eq!((buyer.state(), stage.tries()), (state, 1), "at {at}");
    }
}

#[tokio::test]
async fn an_upfront_invoice_dated_ahead_is_not_tried_for_longer() {
    // As above for a payment that failed at once: its invoice is read again on every step, and is
    // given up at the same time.
    for bond in [false, true] {
        let (stage, house) = bonded_stage();
        stage.set_clock(NOW + 365 * 86_400);
        let mut request = stage.take_request();
        request.bond = bond.then(|| BondTerms {
            instance_node: house.id(),
            bond_sat: BOND,
        });
        let (_seller, mut buyer, invoice) = stage.taken_with(request).await;
        stage.no_route(true);
        let over = NOW + 49 * 3_600;
        assert!(upfront_expiry(&invoice) > over);
        for (at, tries) in [(NOW, 1), (over - 1, 2), (over, 2), (over + 3_600, 2)] {
            let tried = stage.to_buyer_at(&mut buyer, &invoice, at).await;
            let given_up = matches!(tried, Err(RunError::Step(LeaseStepError::Invoice(_))));
            let failed = matches!(tried, Err(RunError::PaymentFailed(_)));
            assert_eq!(
                (given_up, failed),
                (at >= over, at < over),
                "at {at}: {tried:?}"
            );
            assert_eq!(
                (buyer.state(), stage.tries()),
                (BuyerState::Taking, tries),
                "at {at}"
            );
        }
        // While our node does not say whether one is out, nothing is paid either.
        stage.no_route(false);
        stage.world.lock().expect("world").fail_payment_lookups = 1;
        let unsaid = stage.to_buyer_at(&mut buyer, &invoice, over).await;
        assert!(
            matches!(unsaid, Err(RunError::Step(LeaseStepError::Node(_)))),
            "{unsaid:?}"
        );
        let why = buyer.waiting_on().expect("a reason");
        assert!(why.contains("our node gave an error"), "{why}");
        assert_eq!((buyer.state(), stage.payments()), (BuyerState::Taking, 0));
        // One that is out by then is still found, also at the second question.
        for unanswered in [0, 1] {
            let mut buyer = stage.stored(&buyer, &buyer.to_json().expect("json"));
            stage.set_payment(&buyer.contract().payment_hash, PaymentState::InFlight);
            stage.world.lock().expect("world").fail_payment_states = unanswered;
            stage.no_route(true);
            let found = stage.to_buyer_at(&mut buyer, &invoice, over).await;
            assert!(found.is_ok(), "{found:?}");
            assert_eq!((buyer.state(), stage.tries()), (BuyerState::Paid, 2));
            // Its invoice is kept with it.
            assert!(buyer.to_json().expect("json").contains("upfront_invoice"));
        }
    }
}

#[tokio::test]
async fn a_paid_run_stored_without_its_invoice_ends_when_its_payment_fails() {
    let stage = Stage::new();
    let (_seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let mut old: serde_json::Value =
        serde_json::from_str(&buyer.to_json().expect("json")).expect("json");
    let kept = old
        .as_object_mut()
        .expect("object")
        .remove("upfront_invoice");
    assert!(kept.is_some());
    let mut buyer = stage.stored(&buyer, &old.to_string());
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Paid);
    stage.set_payment(&buyer.contract().payment_hash, no_route());
    stage.no_route(true);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!((buyer.state(), stage.tries()), (BuyerState::Canceled, 0));
}

#[tokio::test]
async fn nothing_is_paid_again_for_a_lease_the_instance_canceled() {
    // The payment is out when the instance cancels, so the lease goes on with it. When that payment
    // comes back the lease is over, although the invoice is still good.
    let stage = Stage::new();
    let (_seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let canceled = stage.canceled();
    stage
        .to_buyer(&mut buyer, &canceled)
        .await
        .expect("canceled");
    assert_eq!(buyer.state(), BuyerState::Paid);
    let record = buyer.to_json().expect("json");
    let mut buyer = stage.stored(&buyer, &record);
    stage.set_payment(&buyer.contract().payment_hash, no_route());
    stage.no_route(true);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!((buyer.state(), stage.tries()), (BuyerState::Canceled, 0));

    // A payment that our node has no record of was not made: a cancel ends the lease at once.
    let stage = Stage::new();
    let (_seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    stage.forget_payment(&buyer.contract().payment_hash);
    stage
        .to_buyer(&mut buyer, &stage.canceled())
        .await
        .expect("canceled");
    assert_eq!(buyer.state(), BuyerState::Canceled);
}

#[tokio::test]
async fn a_buyer_that_never_learned_the_sellers_key_ends_when_its_payment_comes_back() {
    // The channel report reached the buyer, but the seller's trade key never did, so there is
    // nobody to release the preimage to. Once the seller gives the payment back at the end of its
    // lock (#67), the buyer's own node ends the run all the same. Only a run that an older agent
    // stored can be there: one of ours pays once the seller has shown its key.
    let stage = Stage::new();
    let (mut seller, buyer) = stage.opened().await;
    let mut older: serde_json::Value =
        serde_json::from_str(&buyer.to_json().expect("json")).expect("json");
    older["seller_trade"] = serde_json::Value::Null;
    let mut buyer = stage.stored(&buyer, &older.to_string());
    assert_eq!(buyer.state(), BuyerState::Verifying);
    let expiry = 400;
    stage.lock_expires_at(&buyer, expiry);

    stage.at_height(expiry - SELLER_CANCEL_MARGIN_BLOCKS);
    seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert_eq!(seller.state(), SellerState::Canceled);

    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(buyer.state(), BuyerState::Canceled);
    assert!(buyer.ended());
}

#[tokio::test]
async fn a_seller_whose_node_cannot_tell_the_expiry_keeps_waiting() {
    // No expiry from the node, no guess: the payment stays locked until the preimage or the
    // node's own timeout.
    let stage = Stage::new();
    let (mut seller, buyer) = stage.opened().await;
    stage.at_height(1_000_000);
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.state(), SellerState::Opened);
    assert_eq!(stage.hold_state(&buyer).await, HoldState::Accepted);
}

#[tokio::test]
async fn either_side_can_back_out_only_before_money_or_a_channel_is_at_stake() {
    let stage = Stage::new();

    // The seller withdraws an open offer.
    let mut seller = stage.offered().await;
    let cancel = to_instance(seller.cancel(&stage.seller_node, 9).await.expect("cancel"));
    assert_eq!(cancel.get_inner_message_kind().action, Action::Cancel);
    assert_eq!(seller.state(), SellerState::Canceled);
    assert!(seller.cancel(&stage.seller_node, 9).await.is_err());

    // The buyer backs out before paying.
    let (mut buyer, _) = stage.take(stage.take_request()).await;
    let cancel = to_instance(buyer.cancel(&stage.buyer_node, 9).await.expect("cancel"));
    assert_eq!(cancel.get_inner_message_kind().id, Some(stage.order_id));
    assert_eq!(buyer.state(), BuyerState::Canceled);

    // The seller backs out after the buyer paid and before opening: the payment goes back.
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let again = buyer.cancel(&stage.buyer_node, 9).await;
    assert!(again.is_err(), "nothing for the buyer to cancel");
    seller.cancel(&stage.seller_node, 9).await.expect("cancel");
    assert!(matches!(
        stage.payment(&buyer).await,
        PaymentState::Failed { .. }
    ));

    // Once the channel is opening the seller cannot back out.
    let (mut seller, _buyer) = stage.opened().await;
    assert!(seller.cancel(&stage.seller_node, 9).await.is_err());
    assert_eq!(seller.state(), SellerState::Opened);
}

#[tokio::test]
async fn a_refusal_from_the_instance_ends_what_it_refused() {
    let stage = Stage::new();
    let refusal = |order_id: Option<Uuid>, request_id: u64| {
        Message::cant_do(
            order_id,
            Some(request_id),
            Some(Payload::CantDo(Some(CantDoReason::TooManyRequests))),
        )
    };

    let (mut seller, _) = SellerRun::offer(stage.instance_key(), stage.offer.clone(), 1, 7, SELLER);
    // A refusal of someone else's request is not ours.
    let result = stage.to_seller(&mut seller, &refusal(None, 77)).await;
    assert!(matches!(result, Err(RunError::OtherOrder)), "{result:?}");
    assert_eq!(seller.state(), SellerState::Offering);
    let result = stage.to_seller(&mut seller, &refusal(None, 1)).await;
    assert!(
        matches!(
            result,
            Err(RunError::Refused(Some(CantDoReason::TooManyRequests)))
        ),
        "{result:?}"
    );
    assert_eq!(seller.state(), SellerState::Canceled);

    let (mut buyer, _) = stage.take(stage.take_request()).await;
    let result = stage
        .to_buyer(&mut buyer, &refusal(Some(stage.order_id), 2))
        .await;
    assert!(matches!(result, Err(RunError::Refused(_))), "{result:?}");
    assert_eq!(buyer.state(), BuyerState::Canceled);
}

// ---- the buyer's bond ----------------------------------------------------------------------

/// What the buyer of a bonded test lease locks.
const BOND: u64 = 50_000;

/// A stage whose offer asks its buyer for a bond, and the instance's own node.
fn bonded_stage() -> (Stage, Node) {
    let mut stage = Stage::new();
    stage.offer.bond_sat = BOND;
    let house = Node {
        world: stage.world.clone(),
        secret: secret(99),
        network: "regtest",
    };
    (stage, house)
}

/// A bond invoice as the instance would send it: a hold invoice from `node` for `amount_sat`.
async fn bond_invoice(
    stage: &Stage,
    node: &Node,
    lease_id: String,
    amount_sat: u64,
    cltv_delta: u32,
    n: u8,
) -> Message {
    let hash = format!("{n:02x}").repeat(32);
    bond_invoice_on(hash, stage, node, lease_id, amount_sat, cltv_delta).await
}

/// The same on this payment hash.
async fn bond_invoice_on(
    payment_hash: String,
    stage: &Stage,
    node: &Node,
    lease_id: String,
    amount_sat: u64,
    cltv_delta: u32,
) -> Message {
    let request = HoldInvoiceRequest {
        payment_hash,
        amount_msat: amount_sat * 1_000,
        expiry_secs: 3_600,
        cltv_delta,
        description: "bond".into(),
    };
    let invoice = node.add_hold_invoice(&request).await.expect("invoice");
    Message::new_order(
        Some(stage.order_id),
        None,
        None,
        Action::LeaseBondInvoice,
        Some(Payload::Lease(LeasePayload::Invoice(LeaseInvoice {
            lease_id,
            invoice,
        }))),
    )
}

#[tokio::test]
async fn the_buyer_pays_its_bond_once_and_only_to_the_instances_node_for_the_orders_amount() {
    let (stage, house) = bonded_stage();
    let mut request = stage.take_request();
    request.bond = Some(BondTerms {
        instance_node: house.id(),
        bond_sat: BOND,
    });
    let (mut buyer, take) = stage.take(request).await;
    let lease_id = buyer.contract().id();
    assert_eq!(buyer.bond_status(), "awaited");
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(stage.payments(), 0);

    // Invoices that are not the order's bond to the instance's node are never kept.
    let stranger = Node {
        world: stage.world.clone(),
        secret: secret(42),
        network: "regtest",
    };
    let wrong = [
        (
            "another node",
            bond_invoice(&stage, &stranger, lease_id.clone(), BOND, 300, 1).await,
        ),
        (
            "the seller's node",
            bond_invoice(&stage, &stage.seller_node, lease_id.clone(), BOND, 300, 2).await,
        ),
        (
            "a larger amount",
            bond_invoice(&stage, &house, lease_id.clone(), BOND + 1, 300, 3).await,
        ),
        (
            "too long a lock",
            bond_invoice(
                &stage,
                &house,
                lease_id.clone(),
                BOND,
                MAX_BOND_CLTV_DELTA + 1,
                4,
            )
            .await,
        ),
        (
            "another lease",
            bond_invoice(&stage, &house, "ef".repeat(32), BOND, 300, 5).await,
        ),
        // The buyer's own preimage would pay that one.
        (
            "the lease's own hash",
            bond_invoice_on(
                buyer.contract().payment_hash.clone(),
                &stage,
                &house,
                lease_id.clone(),
                BOND,
                300,
            )
            .await,
        ),
    ];
    for (what, message) in wrong {
        let refused = stage.to_buyer(&mut buyer, &message).await;
        assert!(refused.is_err(), "{what}: {refused:?}");
        assert!(buyer.bond().is_none(), "{what}");
    }
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(stage.payments(), 0);

    // The real one is kept, and paid only on the next look at the node, once.
    let good = bond_invoice(&stage, &house, lease_id.clone(), BOND, 300, 6).await;
    assert!(
        stage
            .to_buyer(&mut buyer, &good)
            .await
            .expect("bond")
            .is_empty()
    );
    assert_eq!(buyer.bond_status(), "checked");
    assert_eq!(stage.payments(), 0);
    let hash = "06".repeat(32);
    assert_eq!(buyer.bond().expect("bond").payment_hash, hash);
    for _ in 0..3 {
        assert!(
            buyer
                .tick(&stage.buyer_node, NOW)
                .await
                .expect("tick")
                .is_empty()
        );
        assert_eq!(buyer.bond_status(), "sent");
        assert_eq!(stage.payments(), 1);
    }
    {
        let world = stage.world.lock().expect("world");
        assert_eq!(world.invoices.get(&hash), Some(&HoldState::Accepted));
        assert_eq!(world.payments.get(&hash), Some(&PaymentState::InFlight));
    }
    // The same invoice again is fine; another one is not taken.
    assert!(
        stage
            .to_buyer(&mut buyer, &good)
            .await
            .expect("again")
            .is_empty()
    );
    let second = bond_invoice(&stage, &house, lease_id, BOND, 300, 7).await;
    let refused = stage.to_buyer(&mut buyer, &second).await;
    assert!(
        matches!(refused, Err(RunError::OutOfOrder(_))),
        "{refused:?}"
    );
    assert_eq!(stage.payments(), 1);

    // The instance accepted the take (it sent the bond invoice), so a later refusal, of a take
    // that went out twice, does not end the run.
    let refusal = Message::cant_do(
        Some(stage.order_id),
        Some(2),
        Some(Payload::CantDo(Some(CantDoReason::NotAllowedByStatus))),
    );
    let refused = stage.to_buyer(&mut buyer, &refusal).await;
    assert!(matches!(refused, Err(RunError::Refused(_))), "{refused:?}");
    assert_eq!(buyer.state(), BuyerState::Taking);

    // With the bond locked the take reaches the seller, and the lease runs as any other.
    let mut seller = stage.offered().await;
    let invoice = to_instance(stage.to_seller(&mut seller, &take).await.expect("take"));
    stage.introduce(&mut seller, &mut buyer).await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    assert_eq!(buyer.state(), BuyerState::Paid);
    assert_eq!(stage.payments(), 2);
}

/// A payment that gets through late can cost the buyer its bond; a lease that ends gives it back.
#[tokio::test]
async fn an_upfront_payment_the_node_gave_up_on_ends_a_lease_with_a_bond() {
    let (stage, house) = bonded_stage();
    let mut request = stage.take_request();
    request.bond = Some(BondTerms {
        instance_node: house.id(),
        bond_sat: BOND,
    });
    let (_seller, mut buyer, invoice) = stage.taken_with(request).await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!((buyer.state(), stage.payments()), (BuyerState::Paid, 1));

    stage.set_payment(&buyer.contract().payment_hash, no_route());
    stage.no_route(true);
    buyer.tick(&stage.buyer_node, NOW + 60).await.expect("tick");
    assert_eq!((buyer.state(), stage.tries()), (BuyerState::Canceled, 0));
}

/// A buyer whose node was given the upfront payment and cannot tell yet whether it goes out, as Core
/// Lightning answers while it looks for a route. After a restart; the invoice does not come again.
async fn undecided_upfront(bond: bool) -> (Stage, SellerRun, BuyerRun, Message) {
    let (stage, house) = bonded_stage();
    let mut request = stage.take_request();
    request.bond = bond.then(|| BondTerms {
        instance_node: house.id(),
        bond_sat: BOND,
    });
    let (seller, mut buyer, invoice) = stage.taken_with(request).await;
    let undecided = BackendError::Undecided("still looking for a route".into());
    stage.world.lock().expect("world").pays_nothing = Some(Err(undecided));
    let out = stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    assert!(out.is_empty());
    stage.no_route(false);
    assert_eq!((buyer.state(), stage.tries()), (BuyerState::Paid, 1));
    let why = buyer.waiting_on().expect("a reason");
    assert!(
        why.contains("upfront") && why.contains("still looking"),
        "{why}"
    );
    let buyer = stage.stored(&buyer, &buyer.to_json().expect("json"));
    (stage, seller, buyer, invoice)
}

#[tokio::test]
async fn an_undecided_upfront_payment_is_followed_without_its_invoice() {
    for bond in [true, false] {
        for found in [Some(no_route()), None] {
            let (stage, _seller, mut buyer, invoice) = undecided_upfront(bond).await;
            // While our node cannot say what came of it, nothing is paid and nothing ends.
            stage.world.lock().expect("world").fail_payment_lookups = 1;
            let looked = buyer.tick(&stage.buyer_node, NOW + 10).await;
            assert!(looked.is_err(), "{looked:?}");
            assert_eq!((buyer.state(), stage.payments()), (BuyerState::Paid, 0));
            // Nor can its owner back out of a payment that may be out. With a bond our node is not
            // even asked.
            stage.world.lock().expect("world").fail_payment_lookups = u32::from(!bond);
            assert!(buyer.cancel(&stage.buyer_node, 9).await.is_err());
            assert_eq!(buyer.state(), BuyerState::Paid);

            // It came to nothing: made again, unless a bond is at stake.
            let hash = buyer.contract().payment_hash.clone();
            if let Some(state) = &found {
                stage.set_payment(&hash, state.clone());
            }
            let tick = buyer.tick(&stage.buyer_node, NOW + 20).await;
            assert!(tick.expect("tick").is_empty());
            if bond && found.is_none() {
                // Without a record it may still go out after our restart, so the lease waits for as
                // long as the invoice can be paid.
                let expires_at = upfront_expiry(&invoice);
                buyer
                    .tick(&stage.buyer_node, expires_at - 1)
                    .await
                    .expect("tick");
                assert_eq!((buyer.state(), stage.payments()), (BuyerState::Paid, 0));
                let why = buyer.waiting_on().expect("a reason");
                assert!(why.contains("no record"), "{why}");
                buyer
                    .tick(&stage.buyer_node, expires_at)
                    .await
                    .expect("tick");
            }
            assert_eq!(buyer.waiting_on(), None);
            if bond {
                assert_eq!(buyer.state(), BuyerState::Canceled);
                assert_eq!(stage.payments(), usize::from(found.is_some()));
            } else {
                assert_eq!(buyer.state(), BuyerState::Paid);
                assert_eq!(stage.payment(&buyer).await, PaymentState::InFlight);
            }
        }
    }
}

#[tokio::test]
async fn a_buyer_can_back_out_while_its_upfront_payment_keeps_failing() {
    for (known, bond, ends) in [
        (Some(no_route()), false, true),
        (None, false, true),
        // Out, or a bond is at stake and it may be.
        (Some(PaymentState::InFlight), false, false),
        (None, true, false),
    ] {
        let (stage, _seller, mut buyer, _invoice) = undecided_upfront(bond).await;
        if let Some(state) = known {
            stage.set_payment(&buyer.contract().payment_hash, state);
        }
        let out = buyer.cancel(&stage.buyer_node, 9).await;
        if ends {
            // The instance is told, so the seller need not wait for a payment.
            let notice = to_instance(out.expect("cancel"));
            let action = &notice.get_inner_message_kind().action;
            assert_eq!(*action, Action::Cancel);
            stage.no_route(true);
            let tick = buyer.tick(&stage.buyer_node, NOW + 60).await;
            assert!(tick.expect("tick").is_empty());
            assert_eq!((buyer.state(), stage.tries()), (BuyerState::Canceled, 1));
        } else {
            assert!(matches!(out, Err(RunError::OutOfOrder(_))), "{out:?}");
            assert_eq!(buyer.state(), BuyerState::Paid);
        }
    }
}

#[tokio::test]
async fn an_undecided_upfront_payment_that_goes_out_carries_the_lease() {
    for bond in [true, false] {
        let (stage, mut seller, mut buyer, invoice) = undecided_upfront(bond).await;
        if bond {
            // A look before it goes out finds no record of it.
            buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
        }
        // It locks at the seller, who does not send the invoice again after that. The channel
        // report may come before the next look at our node.
        let Ok(Incoming::UpfrontInvoice { invoice, .. }) = lease_wire::read(&invoice) else {
            panic!("not the seller's invoice");
        };
        let out = stage.buyer_node.pay_invoice(&invoice.invoice, 0, 0).await;
        assert_eq!(out, Ok(PaymentState::InFlight));
        let report = stage.open(&mut seller).await;
        if bond {
            assert!(buyer.waiting_on().is_some());
            buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
            assert_eq!(
                (buyer.state(), buyer.waiting_on()),
                (BuyerState::Paid, None)
            );
        }
        stage.to_buyer(&mut buyer, &report).await.expect("report");
        assert_eq!(buyer.state(), BuyerState::Verifying);
        stage.confirm(&seller);
        let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
        assert_eq!((buyer.state(), out.len()), (BuyerState::Released, 1));
        assert_eq!(stage.payments(), 1);
    }
}

#[tokio::test]
async fn a_cancel_ends_an_undecided_upfront_payment_only_once_the_node_says_so() {
    for (found, state) in [
        (Some(PaymentState::InFlight), BuyerState::Paid),
        (Some(no_route()), BuyerState::Canceled),
        (None, BuyerState::Canceled),
    ] {
        let (stage, _seller, mut buyer, _invoice) = undecided_upfront(true).await;
        stage.world.lock().expect("world").fail_payment_lookups = 1;
        let unclear = stage.to_buyer(&mut buyer, &stage.canceled()).await;
        assert!(
            matches!(unclear, Err(RunError::Step(LeaseStepError::Node(_)))),
            "{unclear:?}"
        );
        assert_eq!(buyer.state(), BuyerState::Paid);
        if let Some(found) = found {
            stage.set_payment(&buyer.contract().payment_hash, found);
        }
        let out = stage.to_buyer(&mut buyer, &stage.canceled()).await;
        assert!(out.expect("canceled").is_empty());
        assert_eq!(buyer.state(), state);
    }
}

/// A buyer in `Taking` whose upfront try ended in an error: nobody knows whether it went out.
async fn unclear_upfront() -> (Stage, BuyerRun, Message) {
    let stage = Stage::new();
    let (_seller, mut buyer, invoice) = stage.taken().await;
    let lost = BackendError::Unavailable("the answer was lost".into());
    stage.world.lock().expect("world").pays_nothing = Some(Err(lost));
    let tried = stage.to_buyer(&mut buyer, &invoice).await;
    assert!(
        matches!(tried, Err(RunError::PaymentFailed(_))),
        "{tried:?}"
    );
    stage.no_route(false);
    assert_eq!((buyer.state(), stage.tries()), (BuyerState::Taking, 1));
    let buyer = stage.stored(&buyer, &buyer.to_json().expect("json"));
    (stage, buyer, invoice)
}

#[tokio::test]
async fn a_buyer_cancels_a_take_only_once_the_node_says_that_nothing_is_out() {
    let (stage, mut buyer, invoice) = unclear_upfront().await;
    stage.world.lock().expect("world").fail_payment_lookups = 1;
    let unsaid = buyer.cancel(&stage.buyer_node, 9).await;
    assert!(
        matches!(unsaid, Err(RunError::Step(LeaseStepError::Node(_)))),
        "{unsaid:?}"
    );
    assert_eq!(buyer.state(), BuyerState::Taking);
    // It went out: the lease goes on, and nothing is paid a second time.
    let hash = buyer.contract().payment_hash.clone();
    stage.set_payment(&hash, PaymentState::InFlight);
    let out = buyer.cancel(&stage.buyer_node, 9).await;
    assert!(matches!(out, Err(RunError::OutOfOrder(_))), "{out:?}");
    assert_eq!(buyer.state(), BuyerState::Taking);
    stage.to_buyer(&mut buyer, &invoice).await.expect("found");
    assert_eq!((buyer.state(), stage.tries()), (BuyerState::Paid, 1));

    for failed in [Some(no_route()), None] {
        let (stage, mut buyer, _invoice) = unclear_upfront().await;
        if let Some(failed) = failed {
            stage.set_payment(&buyer.contract().payment_hash, failed);
        }
        // One that could not be saved is asked for again.
        for saved in [false, true] {
            let notice = to_instance(buyer.cancel(&stage.buyer_node, 9).await.expect("cancel"));
            assert_eq!(notice.get_inner_message_kind().action, Action::Cancel);
            assert_eq!(buyer.state(), BuyerState::Canceled);
            if !saved {
                buyer.cancel_not_saved(BuyerState::Taking, Some("a reason".into()));
                let back = (buyer.state(), buyer.waiting_on());
                assert_eq!(back, (BuyerState::Taking, Some("a reason")));
            }
        }
    }
}

#[tokio::test]
async fn a_take_the_instance_ends_is_followed_while_its_payment_may_be_out() {
    for refused in [false, true] {
        for (found, state) in [
            (Some(PaymentState::InFlight), BuyerState::Paid),
            (Some(no_route()), BuyerState::Canceled),
            (None, BuyerState::Canceled),
        ] {
            let (stage, mut buyer, invoice) = unclear_upfront().await;
            let end = if refused {
                let reason = Some(Payload::CantDo(Some(CantDoReason::PendingOrderExists)));
                Message::cant_do(Some(stage.order_id), None, reason)
            } else {
                stage.canceled()
            };
            // Our node gives an error at first. Nothing is over yet, and the seller's invoice,
            // which is read again, is not paid any more.
            stage.world.lock().expect("world").fail_payment_lookups = 1;
            let unsaid = stage.to_buyer(&mut buyer, &end).await;
            // What was refused is told all the same.
            let told = match &unsaid {
                Err(RunError::Refused(_)) => refused,
                Err(RunError::Step(LeaseStepError::Node(_))) => !refused,
                _ => false,
            };
            assert!(told, "{unsaid:?}");
            let mut buyer = stage.stored(&buyer, &buyer.to_json().expect("json"));
            assert_eq!(buyer.state(), BuyerState::Paid);
            let again = stage.to_buyer(&mut buyer, &invoice).await;
            assert!(matches!(again, Err(RunError::OutOfOrder(_))), "{again:?}");
            // Then it says where the payment stands.
            let hash = buyer.contract().payment_hash.clone();
            if let Some(found) = found {
                stage.set_payment(&hash, found);
            }
            let _ = stage.to_buyer(&mut buyer, &end).await;
            buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
            assert_eq!((buyer.state(), stage.tries()), (state, 1));
            // One that was out ends the lease when it comes back.
            stage.set_payment(&hash, no_route());
            buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
            assert_eq!((buyer.state(), stage.tries()), (BuyerState::Canceled, 1));
        }
    }
}

#[tokio::test]
async fn a_channel_reported_for_a_payment_the_node_does_not_know_does_not_hold_the_lease() {
    for bond in [true, false] {
        let report = |buyer: &BuyerRun, stage: &Stage| {
            let outpoint = format!("{}:0", "ab".repeat(32));
            lease_wire::channel_opened(stage.order_id, buyer.contract(), &outpoint).expect("report")
        };
        // It ends once no invoice for it can be good any more, and not before: the node may still
        // be looking for a route.
        let (stage, _seller, mut buyer, _invoice) = undecided_upfront(bond).await;
        let message = report(&buyer, &stage);
        stage.to_buyer(&mut buyer, &message).await.expect("report");
        assert_eq!(buyer.state(), BuyerState::Verifying);
        let over = NOW + 49 * 3_600;
        for (at, state) in [
            (NOW, BuyerState::Verifying),
            (over - 1, BuyerState::Verifying),
            (over, BuyerState::Canceled),
        ] {
            let mut buyer = stage.stored(&buyer, &buyer.to_json().expect("json"));
            let out = buyer.tick(&stage.buyer_node, at).await.expect("tick");
            assert!(out.is_empty());
            assert_eq!((buyer.state(), stage.tries()), (state, 1));
            assert_eq!(buyer.waiting_on().is_some(), state == BuyerState::Verifying);
        }
        // Until then the instance can end it, and without a bond its owner.
        let mut owned = stage.stored(&buyer, &buyer.to_json().expect("json"));
        let canceled = owned.cancel(&stage.buyer_node, 9).await;
        assert_eq!(canceled.is_ok(), !bond, "{canceled:?}");
        stage
            .to_buyer(&mut buyer, &stage.canceled())
            .await
            .expect("canceled");
        assert_eq!(buyer.state(), BuyerState::Canceled);
        // One that comes back ends it, and nothing is waited for then.
        let (stage, _seller, mut buyer, _invoice) = undecided_upfront(bond).await;
        let message = report(&buyer, &stage);
        stage.to_buyer(&mut buyer, &message).await.expect("report");
        buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
        assert!(buyer.waiting_on().is_some());
        stage.set_payment(&buyer.contract().payment_hash, no_route());
        buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
        let ended = (buyer.state(), buyer.waiting_on());
        assert_eq!(ended, (BuyerState::Canceled, None));
        // Once the payment is out there is nothing to cancel.
        let (stage, _seller, mut buyer, _invoice) = undecided_upfront(bond).await;
        let message = report(&buyer, &stage);
        stage.to_buyer(&mut buyer, &message).await.expect("report");
        stage.set_payment(&buyer.contract().payment_hash, PaymentState::InFlight);
        let out = buyer.cancel(&stage.buyer_node, 9).await;
        assert!(matches!(out, Err(RunError::OutOfOrder(_))), "{out:?}");
        assert_eq!(buyer.state(), BuyerState::Verifying);
    }
}

#[tokio::test]
async fn an_upfront_try_that_ended_in_another_error_is_made_again() {
    for error in [
        BackendError::Rejected("not now".into()),
        BackendError::Unavailable("no answer".into()),
    ] {
        let stage = Stage::new();
        let (_seller, mut buyer, invoice) = stage.taken().await;
        stage.world.lock().expect("world").pays_nothing = Some(Err(error));
        let tried = stage.to_buyer(&mut buyer, &invoice).await;
        assert!(
            matches!(tried, Err(RunError::PaymentFailed(_))),
            "{tried:?}"
        );
        assert_eq!((buyer.state(), stage.tries()), (BuyerState::Taking, 1));
        stage.no_route(false);
        stage.to_buyer(&mut buyer, &invoice).await.expect("paid");
        assert_eq!((buyer.state(), stage.payments()), (BuyerState::Paid, 1));
    }
}

#[tokio::test]
async fn a_bond_whose_payment_failed_after_it_was_out_is_paid_again() {
    // The node answered that the payment was under way, and then found no route.
    let (stage, house) = bonded_stage();
    let mut request = stage.take_request();
    request.bond = Some(BondTerms {
        instance_node: house.id(),
        bond_sat: BOND,
    });
    let (mut buyer, _take) = stage.take(request).await;
    let invoice = bond_invoice(&stage, &house, buyer.contract().id(), BOND, 300, 6).await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("bond");
    let hash = "06".repeat(32);
    buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!((buyer.bond_status(), buyer.waiting_on()), ("sent", None));

    stage.set_payment(&hash, no_route());
    stage.no_route(true);
    buyer.tick(&stage.buyer_node, NOW + 60).await.expect("tick");
    assert_eq!((buyer.bond_status(), stage.tries()), ("checked", 1));
    let why = buyer.waiting_on().expect("a reason");
    assert!(why.contains("bond") && why.contains("no route"), "{why}");
    stage.no_route(false);
    buyer.tick(&stage.buyer_node, NOW + 90).await.expect("tick");
    assert_eq!((buyer.bond_status(), buyer.waiting_on()), ("sent", None));
    assert_eq!(stage.payments(), 1);

    // The same after a try that ended in an error: that one may have gone out.
    stage.set_payment(&hash, no_route());
    let stopped = BackendError::Unavailable("the node stopped".into());
    stage.world.lock().expect("world").pays_nothing = Some(Err(stopped));
    let tried = buyer.tick(&stage.buyer_node, NOW + 100).await;
    assert!(tried.is_err(), "{tried:?}");
    assert_eq!(buyer.bond_status(), "sent");
    stage.no_route(false);

    // A bond that is out and that the node has no record of may have been paid.
    stage.forget_payment(&hash);
    buyer
        .tick(&stage.buyer_node, NOW + 120)
        .await
        .expect("tick");
    assert_eq!((buyer.bond_status(), stage.payments()), ("sent", 0));
}

#[tokio::test]
async fn a_lease_without_a_bond_takes_no_bond_invoice() {
    let stage = Stage::new();
    let house = Node {
        world: stage.world.clone(),
        secret: secret(99),
        network: "regtest",
    };
    let (mut buyer, _) = stage.take(stage.take_request()).await;
    let lease_id = buyer.contract().id();
    let message = bond_invoice(&stage, &house, lease_id, BOND, 300, 1).await;
    let refused = stage.to_buyer(&mut buyer, &message).await;
    assert!(
        matches!(refused, Err(RunError::OutOfOrder(_))),
        "{refused:?}"
    );
    assert_eq!(buyer.bond_status(), "-");
    assert!(
        buyer
            .tick(&stage.buyer_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(stage.payments(), 0);
}

/// The invoice in a bond claim the seller sent.
fn claimed(out: Vec<Outgoing>, lease_id: &str) -> String {
    let message = to_instance(out);
    assert!(message.verify());
    let kind = message.get_inner_message_kind();
    assert_eq!(kind.action, Action::LeaseBondClaim);
    let Some(Payload::Lease(LeasePayload::Invoice(claim))) = &kind.payload else {
        panic!("not a claim");
    };
    assert_eq!(claim.lease_id, lease_id);
    // It goes under a request id of its own, so the instance's refusal can name it.
    assert_eq!(kind.request_id, Some(claim_request_id(&claim.invoice)));
    claim.invoice.clone()
}

#[tokio::test]
async fn a_seller_owed_the_buyers_bond_claims_it_and_then_gives_the_upfront_payment_back() {
    let (stage, house) = bonded_stage();
    let (mut seller, _buyer) = stage.opened().await;
    let contract = seller.contract().expect("contract").clone();
    let node = &stage.seller_node;
    let owed = Message::new_order(
        Some(stage.order_id),
        None,
        None,
        Action::LeaseBondClaim,
        None,
    );

    // The buyer never releases the preimage. The instance says the lease is canceled; the
    // seller keeps the payment locked and claims nothing it was not told it is owed.
    stage
        .to_seller(&mut seller, &stage.canceled())
        .await
        .expect("canceled");
    assert_eq!(seller.state(), SellerState::Opened);
    assert_eq!(seller.bond_status(), "-");
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());

    // The instance took the buyer's bond for us.
    assert!(
        stage
            .to_seller(&mut seller, &owed)
            .await
            .expect("owed")
            .is_empty()
    );
    assert_eq!(seller.bond_status(), "owed");
    let first = claimed(seller.tick(node, NOW).await.expect("tick"), &contract.id());
    let parsed = Bolt11Invoice::from_str(&first).expect("an invoice");
    assert_eq!(
        parsed.amount_milli_satoshis(),
        Some(payout_sat(BOND) * 1_000)
    );
    assert_eq!(parsed.get_payee_pub_key().to_string(), node.id());
    assert_eq!(seller.bond_status(), "claimed");
    // Not paid yet: nothing more is sent, also after a restart.
    let mut seller = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.bond_status(), "claimed");

    // The instance refuses the claim (the bond is not settled yet): a new one goes out, but
    // only after a while.
    let refusal = refusal_of(&stage, &first);
    let refused = stage.to_seller(&mut seller, &refusal).await;
    assert!(matches!(refused, Err(RunError::Refused(_))), "{refused:?}");
    assert_eq!(seller.bond_status(), "owed");
    let mut waited = 0;
    let second = loop {
        let out = seller.tick(node, NOW).await.expect("tick");
        if !out.is_empty() {
            break claimed(out, &contract.id());
        }
        waited += 1;
        assert!(waited < 100, "the claim was never made again");
    };
    assert!(waited >= 10, "claimed again after only {waited} looks");
    assert_ne!(second, first);

    // Until it is paid, the buyer's upfront payment stays locked at our node.
    let locked = |world: &Arc<Mutex<World>>| {
        world
            .lock()
            .expect("world")
            .invoices
            .get(&contract.payment_hash)
            .copied()
    };
    assert_eq!(locked(&stage.world), Some(HoldState::Accepted));
    house.pay_invoice(&second, 0, 0).await.expect("the payout");
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.bond_status(), "paid");
    assert_eq!(locked(&stage.world), Some(HoldState::Accepted));
    // Paid the bond, and that is on file: the upfront payment goes back, and the lease is over.
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(locked(&stage.world), Some(HoldState::Canceled));
    assert_eq!(seller.state(), SellerState::Canceled);
    assert!(seller.ended());
    let again = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
    assert_eq!(again.bond_status(), "paid");
}

/// A seller owed the buyer's bond, its first look at the node done: the claim it sent, and the
/// refusal the instance sends for a claim it does not take.
async fn owed_a_bond(stage: &Stage, seller: &mut SellerRun) -> (String, Message) {
    let contract = seller.contract().expect("contract").clone();
    let owed = Message::new_order(
        Some(stage.order_id),
        None,
        None,
        Action::LeaseBondClaim,
        None,
    );
    stage
        .to_seller(seller, &stage.canceled())
        .await
        .expect("canceled");
    stage.to_seller(seller, &owed).await.expect("owed");
    let first = claimed(
        seller.tick(&stage.seller_node, NOW).await.expect("tick"),
        &contract.id(),
    );
    let refusal = refusal_of(stage, &first);
    (first, refusal)
}

/// The request id a bond claim for `invoice` went under.
fn claim_request_id(invoice: &str) -> u64 {
    let hash = crate::ring::bond::payment_hash_of(invoice).expect("payment hash");
    u64::from_str_radix(&hash[..13], 16).expect("hex")
}

/// The instance's refusal of the bond claim for `invoice`, naming the claim's request id.
fn refusal_of(stage: &Stage, invoice: &str) -> Message {
    Message::cant_do(
        Some(stage.order_id),
        Some(claim_request_id(invoice)),
        Some(Payload::CantDo(Some(CantDoReason::NotAllowedByStatus))),
    )
}

#[tokio::test]
async fn a_refusal_of_another_message_leaves_the_bond_claim_alone() {
    // A refusal that names another request, or none (a step sent again, or a refusal read
    // again once its event left the done set), is not about the claim: it stays as it is, and
    // no second claim goes out.
    let (stage, _house) = bonded_stage();
    let (mut seller, _buyer) = stage.opened().await;
    let (first, _) = owed_a_bond(&stage, &mut seller).await;
    for request_id in [None, Some(claim_request_id(&first) ^ 1)] {
        let other = Message::cant_do(
            Some(stage.order_id),
            request_id,
            Some(Payload::CantDo(Some(CantDoReason::NotAllowedByStatus))),
        );
        let refused = stage.to_seller(&mut seller, &other).await;
        assert!(matches!(refused, Err(RunError::Refused(_))), "{refused:?}");
        assert_eq!(seller.bond_status(), "claimed");
    }
    assert!(next_claim(&mut seller, &stage.seller_node).await.is_none());
}

#[tokio::test]
async fn a_claim_set_aside_on_a_refusal_is_still_watched_and_its_payment_ends_the_lease() {
    // The instance can refuse a claim (the bond not settled yet) and pay it all the same, or a
    // refusal can cross the payment (#75): dropping the claim would leave the seller paid and
    // still claiming.
    let (stage, house) = bonded_stage();
    let (mut seller, _buyer) = stage.opened().await;
    let contract = seller.contract().expect("contract").clone();
    let (first, refusal) = owed_a_bond(&stage, &mut seller).await;
    let refused = stage.to_seller(&mut seller, &refusal).await;
    assert!(matches!(refused, Err(RunError::Refused(_))), "{refused:?}");
    assert_eq!(seller.bond_status(), "owed");

    // Set aside and still watched, also across a restart; the instance pays it.
    let mut seller = SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
    house.pay_invoice(&first, 0, 0).await.expect("the payout");
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(seller.bond_status(), "paid");
    // Paid the bond: the buyer's upfront payment goes back.
    let out = seller.tick(&stage.seller_node, NOW).await.expect("tick");
    assert!(out.is_empty());
    assert_eq!(seller.state(), SellerState::Canceled);
    let held = stage
        .world
        .lock()
        .expect("world")
        .invoices
        .get(&contract.payment_hash)
        .copied();
    assert_eq!(held, Some(HoldState::Canceled));
}

#[tokio::test]
async fn a_claim_the_node_gives_no_answer_about_does_not_hold_up_the_others() {
    // Our node may give no answer about one old invoice. That one stays watched, and the claims
    // after it go on.
    for refused_again in [false, true] {
        let (stage, house) = bonded_stage();
        let (mut seller, _buyer) = stage.opened().await;
        let contract = seller.contract().expect("contract").clone();
        let node = &stage.seller_node;
        let (first, refusal) = owed_a_bond(&stage, &mut seller).await;
        let _ = stage.to_seller(&mut seller, &refusal).await;
        {
            let mut world = stage.world.lock().expect("world");
            world.unanswered_invoices.insert(first.clone());
        }

        let mut out = Vec::new();
        for _ in 0..100 {
            // While there is nothing to send, the owner hears that the node gave no answer.
            if let Ok(claim) = seller.tick(node, NOW).await {
                out = claim;
                break;
            }
        }
        let payout = claimed(out, &contract.id());
        if refused_again {
            let refusal = refusal_of(&stage, &payout);
            let _ = stage.to_seller(&mut seller, &refusal).await;
        }
        assert!(seller.tick(node, NOW).await.is_err());
        assert!(seller.to_json().expect("json").contains(&first));
        if refused_again {
            // After its wait a third claim goes out, for an invoice and under a request id of its
            // own.
            let mut out = Vec::new();
            for _ in 0..100 {
                if let Ok(claim) = seller.tick(node, NOW).await {
                    out = claim;
                    break;
                }
            }
            let third = claimed(out, &contract.id());
            assert!(third != first && third != payout);
        }

        house.pay_invoice(&payout, 0, 0).await.expect("the payout");
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        assert_eq!(seller.bond_status(), "paid");
        assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
        assert_eq!(seller.state(), SellerState::Canceled);
    }
}

#[tokio::test]
async fn a_preimage_after_the_bond_was_taken_is_not_settled_and_the_bond_ends_the_lease() {
    // Once the instance gave us the buyer's bond, settling a late preimage would take the fee as
    // well, once one of our claims is paid (#75): the preimage is declined, the claims stay
    // watched, and the bond ends the lease.
    let (stage, house) = bonded_stage();
    let (mut seller, mut buyer) = stage.opened().await;
    let contract = seller.contract().expect("contract").clone();
    let (first, _refusal) = owed_a_bond(&stage, &mut seller).await;
    stage.confirm(&seller);
    let released = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert_eq!(buyer.state(), BuyerState::Released);
    let late = stage.peer_to_seller(&mut seller, &released[0]).await;
    assert!(matches!(late, Err(RunError::BondTaken)), "{late:?}");
    assert_eq!(seller.state(), SellerState::Opened);
    let held = |stage: &Stage| {
        stage
            .world
            .lock()
            .expect("world")
            .invoices
            .get(&contract.payment_hash)
            .copied()
    };
    assert_eq!(held(&stage), Some(HoldState::Accepted), "not settled");

    // The instance pays the claim: the lease ends with the bond, and the payment goes back.
    house.pay_invoice(&first, 0, 0).await.expect("the payout");
    for _ in 0..2 {
        let out = seller.tick(&stage.seller_node, NOW).await.expect("tick");
        assert!(out.is_empty());
    }
    assert_eq!(
        (seller.state(), seller.bond_status()),
        (SellerState::Canceled, "paid")
    );
    assert_eq!(held(&stage), Some(HoldState::Canceled));
}

#[tokio::test]
async fn a_seller_claims_no_more_than_it_can_watch_until_a_claim_set_aside_expires() {
    // An old claim our node deleted may have been paid. Claimed again, it is for the instance to
    // refuse: it pays a bond once.
    for forgets_old_invoices in [false, true] {
        let (stage, _house) = bonded_stage();
        let (mut seller, _buyer) = stage.opened().await;
        stage.world.lock().expect("world").forgets_old_invoices = forgets_old_invoices;
        let contract = seller.contract().expect("contract").clone();
        let node = &stage.seller_node;
        let (mut latest, _) = owed_a_bond(&stage, &mut seller).await;
        // Eight claims refused one after another: each is set aside, and a new one goes out.
        for _ in 0..7 {
            let _ = stage
                .to_seller(&mut seller, &refusal_of(&stage, &latest))
                .await;
            let out = next_claim(&mut seller, node).await.expect("claimed again");
            latest = claimed(out, &contract.id());
        }
        let _ = stage
            .to_seller(&mut seller, &refusal_of(&stage, &latest))
            .await;
        // Eight set aside, each still payable: no ninth claim, however long the seller waits.
        assert!(next_claim(&mut seller, node).await.is_none());
        // Once they expire, they are forgotten and the seller claims again; and again once that
        // claim expired.
        for hours in 1..3 {
            stage.set_clock(NOW + hours * 3_601);
            let out = next_claim(&mut seller, node)
                .await
                .expect("claimed once they expired");
            claimed(out, &contract.id());
        }
    }
}

#[tokio::test]
async fn a_seller_stops_claiming_a_bond_after_the_claim_window() {
    // The instance keeps a bond nobody claimed in time, and refuses every claim after that. Also on
    // a node that deletes old invoices, which cannot say whether a claim was paid.
    for forgets_old_invoices in [false, true] {
        for refused in [false, true] {
            let (stage, _house) = bonded_stage();
            let (mut seller, _buyer) = stage.opened().await;
            stage.world.lock().expect("world").forgets_old_invoices = forgets_old_invoices;
            let contract = seller.contract().expect("contract").clone();
            let node = &stage.seller_node;
            owed_a_bond(&stage, &mut seller).await;

            // The first claim expires. While there is time another one goes out.
            let end = NOW + BOND_CLAIM_WINDOW_SECS;
            stage.set_clock(end - 60);
            assert!(seller.tick(node, end - 60).await.expect("tick").is_empty());
            let out = seller.tick(node, end - 60).await.expect("tick");
            let last = claimed(out, &contract.id());
            if refused {
                let _ = stage
                    .to_seller(&mut seller, &refusal_of(&stage, &last))
                    .await;
            }

            // The time passes while that one may still be paid: the seller waits for it, also across
            // a restart, and makes no other.
            stage.set_clock(end + 60);
            let mut seller =
                SellerRun::from_json(&seller.to_json().expect("json")).expect("stored");
            for _ in 0..100 {
                assert!(seller.tick(node, end + 60).await.expect("tick").is_empty());
            }
            assert!(!seller.finished());
            stage.set_clock(end + 3_600);
            for _ in 0..2 {
                let out = seller.tick(node, end + 3_600).await.expect("tick");
                assert!(out.is_empty(), "no claim after the time for it");
            }
            assert_eq!(
                (seller.state(), seller.bond_status()),
                (SellerState::Canceled, "owed")
            );
            // An older agent reads the finished run again.
            assert!(!seller.to_json().expect("json").contains("bond_owed_at"));
            // The lease is over without its fee: the buyer's upfront payment goes back.
            let world = stage.world.lock().expect("world");
            assert_eq!(
                world.invoices.get(&contract.payment_hash),
                Some(&HoldState::Canceled)
            );
        }
    }
}

/// The seller's next bond claim within a hundred looks at its node, if it makes one.
async fn next_claim(seller: &mut SellerRun, node: &Node) -> Option<Vec<Outgoing>> {
    for _ in 0..100 {
        let out = seller.tick(node, NOW).await.expect("tick");
        if !out.is_empty() {
            return Some(out);
        }
    }
    None
}

#[tokio::test]
async fn a_seller_takes_no_word_that_it_is_owed_a_bond_it_never_asked_for() {
    let owed = |stage: &Stage| {
        Message::new_order(
            Some(stage.order_id),
            None,
            None,
            Action::LeaseBondClaim,
            None,
        )
    };
    // An offer without a bond.
    let stage = Stage::new();
    let (mut seller, _) = stage.opened().await;
    let refused = stage.to_seller(&mut seller, &owed(&stage)).await;
    assert!(
        matches!(refused, Err(RunError::OutOfOrder(_))),
        "{refused:?}"
    );
    assert_eq!(seller.bond_status(), "-");
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );

    // An offer with a bond, before any channel was opened.
    let (stage, _) = bonded_stage();
    let mut seller = stage.offered().await;
    let refused = stage.to_seller(&mut seller, &owed(&stage)).await;
    assert!(
        matches!(refused, Err(RunError::OutOfOrder(_))),
        "{refused:?}"
    );
    assert_eq!(seller.bond_status(), "-");

    // And not from anyone but the instance.
    let (stage, _) = bonded_stage();
    let (mut seller, _) = stage.opened().await;
    let (incoming, _) = Stage::sent(&owed(&stage), &stage.instance, &stage.seller.trade);
    let forged = seller
        .on_message(
            incoming,
            &Keys::generate().public_key(),
            &stage.seller_node,
            NOW,
        )
        .await;
    assert!(matches!(forged, Err(RunError::Sender)), "{forged:?}");
    assert_eq!(seller.bond_status(), "-");
}

#[tokio::test]
async fn a_seller_never_takes_another_runs_channel_to_the_same_buyer_for_its_own() {
    // #124: two leases of one capacity, from one seller to one buyer, whose payments lock in one
    // round. Both runs note their channels with the buyer before either is open. Then the first
    // opens, and the second looks after it: the first one's channel is new to it, ours, and of
    // its capacity, but it is not its own.
    let first = Stage::new();
    let second = first.beside();
    let held = HeldChannels::default();
    let (mut one, mut one_buyer, one_invoice) = first.taken().await;
    let (mut two, mut two_buyer, two_invoice) = second.taken().await;
    one.set_held(held.clone());
    two.set_held(held.clone());
    first
        .to_buyer(&mut one_buyer, &one_invoice)
        .await
        .expect("invoice");
    second
        .to_buyer(&mut two_buyer, &two_invoice)
        .await
        .expect("invoice");
    let node = &first.seller_node;
    assert!(one.tick(node, NOW).await.expect("tick").is_empty());
    assert!(two.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(
        (one.state(), two.state()),
        (SellerState::Opening, SellerState::Opening)
    );

    assert_eq!(one.tick(node, NOW).await.expect("tick").len(), 1);
    assert_eq!(two.tick(node, NOW).await.expect("tick").len(), 1);
    assert_eq!(
        (one.state(), two.state()),
        (SellerState::Opened, SellerState::Opened)
    );
    assert_eq!(first.channels(), 2, "each run opened a channel of its own");
    assert_ne!(one.funding_outpoint(), two.funding_outpoint());
}

#[tokio::test]
async fn a_seller_never_takes_another_runs_channel_for_its_own_after_a_splice() {
    // As above, with the first one's channel at another outpoint by the time the second looks.
    // Also when the agent was restarted in between, and before the first lease is active.
    for (active, restart) in [(true, false), (true, true), (false, false), (false, true)] {
        let first = Stage::new();
        let second = first.beside();
        let held = HeldChannels::default();
        let (mut one, mut one_buyer, one_invoice) = first.taken().await;
        let (mut two, mut two_buyer, two_invoice) = second.taken().await;
        one.set_held(held.clone());
        two.set_held(held.clone());
        let paid = first.to_buyer(&mut one_buyer, &one_invoice).await;
        paid.expect("invoice");
        let paid = second.to_buyer(&mut two_buyer, &two_invoice).await;
        paid.expect("invoice");
        let node = &first.seller_node;
        assert!(two.tick(node, NOW).await.expect("tick").is_empty());
        assert_eq!(two.state(), SellerState::Opening);

        // The first lease's seller has looked at the channel once.
        let report = first.open(&mut one).await;
        let read = first.to_buyer(&mut one_buyer, &report).await;
        read.expect("report");
        first.confirm(&one);
        if active {
            let out = one_buyer.tick(&first.buyer_node, NOW).await.expect("tick");
            let active = first.peer_to_seller(&mut one, &out[0]).await;
            active.expect("the preimage");
            assert_eq!(one.state(), SellerState::Active);
        }
        assert!(one.tick(node, NOW).await.expect("tick").is_empty());
        if restart {
            let held = HeldChannels::default();
            one = SellerRun::from_json(&one.to_json().expect("json")).expect("stored");
            one.take_up_held(held.clone());
            two.set_held(held);
        }

        let old = one.funding_outpoint().expect("opened");
        let spliced = splice(&first.world, old, 2_000_000);
        to_instance(two.tick(node, NOW).await.expect("tick"));
        assert_eq!(two.state(), SellerState::Opened);
        assert_eq!(first.channels(), 2, "each run opened a channel of its own");
        assert_ne!(two.funding_outpoint(), Some(spliced.as_str()));
    }
}

#[tokio::test]
async fn a_seller_that_finds_its_channel_again_has_both_its_names_on_file() {
    // The open funded the channel and its answer was lost. The agent stops right after the look
    // that found the channel, and starts again once that has been spliced.
    let stage = Stage::new();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    stage.world.lock().expect("world").lose_open_answers = 1;
    assert!(seller.tick(node, NOW).await.is_err());
    to_instance(seller.tick(node, NOW).await.expect("tick"));
    assert_eq!(seller.state(), SellerState::Opened);
    let json = seller.to_json().expect("json");
    stage.splice(2_000_000);

    let held = HeldChannels::default();
    let mut seller = SellerRun::from_json(&json).expect("stored");
    seller.take_up_held(held.clone());
    let channels = node.channels_with(&stage.buyer_node.id()).await;
    let channels = channels.expect("the list");
    assert!(channels[0].names().any(|name| held.opened_held(name)));
}

#[tokio::test]
async fn a_seller_looks_for_its_channel_only_once_no_other_open_to_the_buyer_is_under_way() {
    // #124: while another run's open to the same buyer is under way, a channel of ours to it
    // that no run holds yet may be that open's. The run looks again later, and opens nothing
    // beside it.
    let stage = Stage::new();
    let held = HeldChannels::default();
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    seller.set_held(held.clone());
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    let node = &stage.seller_node;
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    let theirs = stage
        .seller_node
        .open_channel(&OpenRequest {
            remote_pubkey: stage.buyer_node.id(),
            remote_addr: None,
            capacity_sat: 2_000_000,
            announce: true,
            feerate_sat_vb: 2,
        })
        .await
        .expect("another run's channel");
    let under_way = held.opening(&stage.buyer_node.id());
    assert!(seller.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(seller.state(), SellerState::Opening);
    assert_eq!(stage.channels(), 1, "nothing opened beside the other open");

    // The other open ends and its run holds the channel: this run opens its own.
    held.hold_opened(&theirs);
    drop(under_way);
    assert_eq!(seller.tick(node, NOW).await.expect("tick").len(), 1);
    assert_eq!(stage.channels(), 2);
    assert_ne!(seller.funding_outpoint(), Some(theirs.as_str()));
}

#[tokio::test]
async fn a_buyer_never_pays_for_a_channel_another_of_its_leases_holds() {
    // #124: a seller reports one channel for two leases from the same buyer. The buyer pays for
    // it once: the lease that verifies it first holds it, and the other waits for a channel of
    // its own.
    let first = Stage::new();
    let second = first.beside();
    let held = HeldChannels::default();
    let (mut one, mut one_buyer, one_invoice) = first.taken().await;
    let (two, mut two_buyer, two_invoice) = second.taken().await;
    one_buyer.set_held(held.clone());
    two_buyer.set_held(held.clone());
    first
        .to_buyer(&mut one_buyer, &one_invoice)
        .await
        .expect("invoice");
    second
        .to_buyer(&mut two_buyer, &two_invoice)
        .await
        .expect("invoice");
    let report = first.open(&mut one).await;
    first
        .to_buyer(&mut one_buyer, &report)
        .await
        .expect("report");
    let outpoint = one.funding_outpoint().expect("opened").to_string();
    let contract = two.contract().expect("taken");
    let again = lease_wire::channel_opened(second.order_id, contract, &outpoint).expect("report");
    second
        .to_buyer(&mut two_buyer, &again)
        .await
        .expect("a report alone holds nothing");
    assert_eq!(two_buyer.state(), BuyerState::Verifying);

    first.confirm(&one);
    let out = one_buyer.tick(&first.buyer_node, NOW).await.expect("tick");
    assert_eq!(out.len(), 1, "the preimage");
    assert_eq!(one_buyer.state(), BuyerState::Released);
    let out = two_buyer.tick(&second.buyer_node, NOW).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(two_buyer.state(), BuyerState::Verifying);
    assert_eq!(
        two_buyer.waiting_on(),
        Some("another run of ours holds that channel")
    );
}

#[tokio::test]
async fn a_buyer_never_pays_for_a_channel_its_other_lease_holds_that_was_spliced_since() {
    // As above, with the first lease's channel at another outpoint by the time it is reported for
    // the second. Also when the agent was restarted in between, and when a block that came in during
    // the first lease's look left it to the check to tell the channel's id.
    for (restart, block_meanwhile) in [(false, false), (true, false), (false, true), (true, true)] {
        let first = Stage::new();
        let second = first.beside();
        let held = HeldChannels::default();
        let (mut one, mut one_buyer, one_invoice) = first.taken().await;
        let (two, mut two_buyer, two_invoice) = second.taken().await;
        one_buyer.set_held(held.clone());
        two_buyer.set_held(held.clone());
        let paid = first.to_buyer(&mut one_buyer, &one_invoice).await;
        paid.expect("invoice");
        let paid = second.to_buyer(&mut two_buyer, &two_invoice).await;
        paid.expect("invoice");
        let report = first.open(&mut one).await;
        let read = first.to_buyer(&mut one_buyer, &report).await;
        read.expect("report");
        first.confirm(&one);
        if block_meanwhile {
            first.world.lock().expect("world").next_heights = [200, 201].into();
        }
        let out = one_buyer.tick(&first.buyer_node, NOW).await.expect("tick");
        assert_eq!(out.len(), 1, "the preimage");
        assert_eq!(one_buyer.watch().funding_height.is_none(), block_meanwhile);
        if restart {
            let held = HeldChannels::default();
            let lease = first.lease_of(&one_buyer);
            let json = one_buyer.to_json().expect("json");
            one_buyer = BuyerRun::from_json(&json, lease).expect("stored");
            one_buyer.take_up_held(held.clone());
            two_buyer.set_held(held);
        }

        let old = one.funding_outpoint().expect("opened");
        let spliced = splice(&first.world, old, 2_000_000);
        let contract = two.contract().expect("taken");
        let again =
            lease_wire::channel_opened(second.order_id, contract, &spliced).expect("report");
        let read = second.to_buyer(&mut two_buyer, &again).await;
        read.expect("no channel of ours is known at that outpoint");
        let out = two_buyer.tick(&second.buyer_node, NOW).await.expect("tick");
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(two_buyer.state(), BuyerState::Verifying);
        assert_eq!(
            two_buyer.waiting_on(),
            Some("another run of ours holds that channel")
        );
    }
}

#[tokio::test]
async fn a_buyer_holds_a_channel_by_the_id_that_it_learns_later() {
    // As above, with a first lease that an agent saved which noted no ids and made no look before
    // the lease was active. The next look learns the id, and the channel is spliced after that.
    for active in [false, true] {
        let first = Stage::new();
        let second = first.beside();
        let (mut one, mut one_buyer, one_invoice) = first.taken().await;
        let (two, mut two_buyer, two_invoice) = second.taken().await;
        let paid = first.to_buyer(&mut one_buyer, &one_invoice).await;
        paid.expect("invoice");
        let paid = second.to_buyer(&mut two_buyer, &two_invoice).await;
        paid.expect("invoice");
        let report = first.open(&mut one).await;
        let read = first.to_buyer(&mut one_buyer, &report).await;
        read.expect("report");
        first.confirm(&one);
        let out = one_buyer.tick(&first.buyer_node, NOW).await.expect("tick");
        if active {
            let active = first.peer_to_seller(&mut one, &out[0]).await;
            let active = to_instance(active.expect("the preimage"));
            let read = first.to_buyer(&mut one_buyer, &active).await;
            read.expect("active");
        }
        let mut old: serde_json::Value =
            serde_json::from_str(&one_buyer.to_json().expect("json")).expect("json");
        old["watch"] = serde_json::json!({});
        let lease = first.lease_of(&one_buyer);
        let mut one_buyer = BuyerRun::from_json(&old.to_string(), lease).expect("stored");
        let held = HeldChannels::default();
        one_buyer.take_up_held(held.clone());
        two_buyer.set_held(held);
        let out = one_buyer.tick(&first.buyer_node, NOW).await.expect("tick");
        assert!(out.is_empty(), "{out:?}");

        let old = one.funding_outpoint().expect("opened");
        let spliced = splice(&first.world, old, 2_000_000);
        let contract = two.contract().expect("taken");
        let again =
            lease_wire::channel_opened(second.order_id, contract, &spliced).expect("report");
        let read = second.to_buyer(&mut two_buyer, &again).await;
        read.expect("no channel of ours is known at that outpoint");
        let out = two_buyer.tick(&second.buyer_node, NOW).await.expect("tick");
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(
            two_buyer.waiting_on(),
            Some("another run of ours holds that channel")
        );
    }
}

#[tokio::test]
async fn an_old_channel_is_not_passed_off_as_the_leased_one_by_splicing_it() {
    let stage = Stage::new();
    let old = stage
        .seller_node
        .open_channel(&OpenRequest {
            remote_pubkey: stage.buyer_node.id(),
            remote_addr: None,
            capacity_sat: 1_000_000,
            announce: true,
            feerate_sat_vb: 2,
        })
        .await
        .expect("a channel from before the lease");
    let (mut seller, mut buyer, invoice) = stage.taken().await;
    stage.to_buyer(&mut buyer, &invoice).await.expect("invoice");
    assert!(
        seller
            .tick(&stage.seller_node, NOW)
            .await
            .expect("tick")
            .is_empty()
    );
    let spliced = splice(&stage.world, &old, 2_000_000);

    // The buyer pays nothing for it, however well it matches the terms.
    let contract = buyer.contract().clone();
    let report = lease_wire::channel_opened(stage.order_id, &contract, &spliced).expect("report");
    stage.to_buyer(&mut buyer, &report).await.expect("report");
    let out = buyer.tick(&stage.buyer_node, NOW).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(buyer.state(), BuyerState::Verifying);
    assert_eq!(
        buyer.waiting_on(),
        Some("the channel existed before this lease")
    );
    // Nor does the seller take it for the one it was to open.
    to_instance(seller.tick(&stage.seller_node, NOW).await.expect("tick"));
    assert_eq!(stage.channels(), 2);
    assert_ne!(seller.funding_outpoint(), Some(spliced.as_str()));
}

#[tokio::test]
async fn a_report_that_fails_the_buyers_check_holds_no_channel() {
    // #124 (CodeRabbit on #123): for one lease, an instance reports the channel of another lease
    // of ours that does not fit it. The buyer's check refuses it, and the report leaves nothing
    // held: the lease the channel is for still verifies it and pays for it.
    let first = Stage::new();
    let second = first.beside();
    let held = HeldChannels::default();
    // The first lease is for more capacity than the second's channel has.
    let mut request = first.take_request();
    request.terms = first.offer.terms_for(3_000_000).expect("terms");
    let (one, mut one_buyer, one_invoice) = first.taken_with(request).await;
    let (mut two, mut two_buyer, two_invoice) = second.taken().await;
    one_buyer.set_held(held.clone());
    two_buyer.set_held(held.clone());
    first
        .to_buyer(&mut one_buyer, &one_invoice)
        .await
        .expect("invoice");
    second
        .to_buyer(&mut two_buyer, &two_invoice)
        .await
        .expect("invoice");
    let report = second.open(&mut two).await;
    let outpoint = two.funding_outpoint().expect("opened").to_string();
    second.confirm(&two);

    let wrong =
        lease_wire::channel_opened(first.order_id, one.contract().expect("taken"), &outpoint)
            .expect("report");
    first
        .to_buyer(&mut one_buyer, &wrong)
        .await
        .expect("report");
    let out = one_buyer.tick(&first.buyer_node, NOW).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(one_buyer.state(), BuyerState::Verifying);
    assert!(
        one_buyer
            .waiting_on()
            .is_some_and(|why| why.contains("below the agreed")),
        "{:?}",
        one_buyer.waiting_on()
    );
    assert!(!held.taken_held(&outpoint));

    second
        .to_buyer(&mut two_buyer, &report)
        .await
        .expect("the channel's own report");
    let out = two_buyer.tick(&second.buyer_node, NOW).await.expect("tick");
    assert_eq!(out.len(), 1, "the preimage");
    assert_eq!(two_buyer.state(), BuyerState::Released);
    assert!(held.taken_held(&outpoint));
}

#[tokio::test]
async fn a_halted_seller_settles_its_lost_open_by_a_look_alone() {
    // #124 (CodeRabbit on #123): a run the engine halted (it could not be saved) moves nothing
    // more, but an open of its own that lost its answer must not keep other runs off the buyer's
    // node until a restart. A look at our node alone settles it: the channel is held as that
    // run's, and nothing is recorded, sent or opened.
    let first = Stage::new();
    let second = first.beside();
    let held = HeldChannels::default();
    let (mut one, mut one_buyer, one_invoice) = first.taken().await;
    let (mut two, mut two_buyer, two_invoice) = second.taken().await;
    one.set_held(held.clone());
    two.set_held(held.clone());
    first
        .to_buyer(&mut one_buyer, &one_invoice)
        .await
        .expect("invoice");
    second
        .to_buyer(&mut two_buyer, &two_invoice)
        .await
        .expect("invoice");
    for (seller, stage) in [(&mut one, &first), (&mut two, &second)] {
        let out = seller.tick(&stage.seller_node, NOW).await.expect("tick");
        assert!(out.is_empty());
    }
    first.world.lock().expect("world").lose_open_answers = 1;
    assert!(one.tick(&first.seller_node, NOW).await.is_err(), "lost");
    let lost = first.world.lock().expect("world").channels[0]
        .outpoint
        .clone();
    let buyer = first.buyer_node.id();
    assert!(held.opening_to(&buyer));

    one.settle_open(&first.seller_node).await;
    assert!(!held.opening_to(&buyer), "settled");
    assert!(held.opened_held(&lost), "and its channel held");
    assert_eq!(one.state(), SellerState::Opening);
    assert_eq!(one.funding_outpoint(), None);
    assert_eq!(first.channels(), 1);

    to_instance(two.tick(&second.seller_node, NOW).await.expect("tick"));
    assert_eq!(first.channels(), 2);
    assert_ne!(two.funding_outpoint(), Some(lost.as_str()));
}

#[tokio::test]
async fn a_seller_whose_open_lost_its_answer_keeps_its_channel_from_other_runs() {
    // #124 (CodeRabbit on #123): an open funds the channel and comes back as an error. Until that
    // run looks again, the channel stays its own: another run to the same buyer neither takes it
    // nor opens beside it.
    let first = Stage::new();
    let second = first.beside();
    let held = HeldChannels::default();
    let (mut one, mut one_buyer, one_invoice) = first.taken().await;
    let (mut two, mut two_buyer, two_invoice) = second.taken().await;
    one.set_held(held.clone());
    two.set_held(held.clone());
    first
        .to_buyer(&mut one_buyer, &one_invoice)
        .await
        .expect("invoice");
    second
        .to_buyer(&mut two_buyer, &two_invoice)
        .await
        .expect("invoice");
    for (seller, stage) in [(&mut one, &first), (&mut two, &second)] {
        let out = seller.tick(&stage.seller_node, NOW).await.expect("tick");
        assert!(out.is_empty());
        assert_eq!(seller.state(), SellerState::Opening);
    }
    first.world.lock().expect("world").lose_open_answers = 1;
    assert!(one.tick(&first.seller_node, NOW).await.is_err(), "lost");
    assert_eq!(first.channels(), 1, "the open funded the channel");

    let out = two.tick(&second.seller_node, NOW).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(two.state(), SellerState::Opening);
    assert_eq!(first.channels(), 1);

    to_instance(one.tick(&first.seller_node, NOW).await.expect("tick"));
    assert_eq!(one.state(), SellerState::Opened);
    to_instance(two.tick(&second.seller_node, NOW).await.expect("tick"));
    assert_eq!(two.state(), SellerState::Opened);
    assert_eq!(first.channels(), 2);
    assert_ne!(one.funding_outpoint(), two.funding_outpoint());
}
