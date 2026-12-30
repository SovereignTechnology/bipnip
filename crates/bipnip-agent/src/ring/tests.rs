//! Ring runs on the node simulator: several nodes share one table of channels, each member has a
//! run, and the test plays the instance.

use std::sync::{Arc, Mutex};

use bipnip_ln::{
    BackendError, HoldInvoiceRequest, HoldState, LightningBackend, OpenRequest, PaymentState,
};
use lightning_invoice::Bolt11Invoice;
use mostro_core::bond::{BOND_CLAIM_WINDOW_SECS, MAX_BOND_CLTV_DELTA, payout_sat};
use mostro_core::node_binding::{
    Action as BindingAction, Network, SignedStatement, Statement, sign_ln_message,
};
use mostro_core::prelude::{Action, CantDoReason, Message, Payload};
use mostro_core::ring::{Ring, RingTerms};
use mostro_core::ring_message::{
    RingClosed, RingCommit, RingCommitment, RingEdge, RingInvoice, RingMessageError, RingOffer,
    RingOpen, RingPayload, RingRoster, RingSeat,
};
use nostr_sdk::prelude::{FinalizeEvent, Keys, PublicKey};
use uuid::Uuid;

use crate::config::Repeats;
use crate::held::HeldChannels;
use crate::lease::store::StoreError;
use crate::lease::tests::{NOW, NoHold, Node, World, confirm, secret, splice};
use crate::lease_wire;
use crate::ring::run::{
    JoinRequest, RING_ANSWER_GRACE_SECS, RING_ENDING_GRACE_SECS, RING_OF_TWO_WAIT_SECS,
    RING_SEND_AGAIN_FIRST_SECS, RingRun, RingRunError, RingState, open_retry_secs,
};
use crate::ring_wire::{self, RingIncoming, RingWireError};

const CAPACITY: u64 = 2_000_000;
/// What every member of a bonded test ring locks.
const BOND: u64 = 50_000;

/// A node runner: a node and the keys its agent uses.
struct Member {
    node: Node,
    identity: Keys,
    trade: Keys,
}

impl Member {
    fn node_key(&self) -> secp256k1::PublicKey {
        self.node.id().parse().expect("node key")
    }

    /// This node's binding of `identity`.
    fn binding_of(&self, identity: &Keys) -> String {
        let secret =
            secp256k1::SecretKey::from_slice(&self.node.secret.secret_bytes()).expect("key");
        let statement = Statement::new(
            BindingAction::Bind,
            Network::Regtest,
            &identity.public_key().to_hex(),
            self.node_key(),
            NOW - 60,
        )
        .expect("statement");
        let node_signature = sign_ln_message(statement.text().as_bytes(), &secret);
        SignedStatement {
            statement,
            node_signature,
        }
        .to_event_builder()
        .finalize(identity)
        .expect("event")
        .as_json()
    }

    fn seat(&self) -> RingSeat {
        RingSeat {
            node: self.node.id(),
            binding: self.binding_of(&self.identity),
            node_address: Some("203.0.113.7:9735".into()),
        }
    }
}

/// Some node runners around one instance, played by the test. Member 0 creates the ring.
struct Table {
    world: Arc<Mutex<World>>,
    members: Vec<Member>,
    instance: Keys,
    order_id: Uuid,
    /// The bond the ring asks of every member; 0 for none.
    bond_sat: u64,
    /// How long the members have to open their channels.
    window_secs: u64,
    /// The instance's own node, which bond invoices come from.
    house: Node,
    /// Whether the members were given the instance's node when they joined.
    know_house: bool,
    /// What every member's node must show in the public graph.
    rules: mostro_core::rules::Rules,
}

impl Table {
    fn new(size: u8) -> Self {
        let world = Arc::new(Mutex::new(World::default()));
        let members = (1..=size)
            .map(|n| Member {
                node: Node {
                    world: world.clone(),
                    secret: secret(n),
                    network: "regtest",
                },
                identity: Keys::generate(),
                trade: Keys::generate(),
            })
            .collect();
        let house = Node {
            world: world.clone(),
            secret: secret(99),
            network: "regtest",
        };
        Table {
            world,
            members,
            instance: Keys::generate(),
            order_id: Uuid::new_v4(),
            bond_sat: 0,
            window_secs: 48 * 3_600,
            house,
            know_house: true,
            rules: Default::default(),
        }
    }

    /// Another ring among the same nodes.
    fn beside(&self) -> Self {
        let mut other = Table::new(self.members.len() as u8);
        other.world = self.world.clone();
        other.house.world = self.world.clone();
        for member in &mut other.members {
            member.node.world = self.world.clone();
        }
        other
    }

    /// A table whose ring asks every member for a bond.
    fn bonded(size: u8) -> Self {
        Table {
            bond_sat: BOND,
            ..Table::new(size)
        }
    }

    /// What a member is told about the instance's node: only for a ring with a bond.
    fn instance_node(&self) -> Option<String> {
        (self.bond_sat > 0 && self.know_house).then(|| self.house.id())
    }

    fn terms(&self) -> RingTerms {
        RingTerms {
            network: Network::Regtest,
            capacity_sat: CAPACITY,
            announce: true,
            open_window_secs: self.window_secs,
            bond_sat: self.bond_sat,
            rules: self.rules,
        }
    }

    /// A bond invoice for `ring` as the instance would send it: a hold invoice from `node` for
    /// `amount_sat`, on a hash only the instance has the preimage of.
    async fn bond_invoice(
        &self,
        ring: &Ring,
        node: &Node,
        amount_sat: u64,
        cltv_delta: u32,
        n: u8,
    ) -> RingIncoming {
        let request = HoldInvoiceRequest {
            payment_hash: format!("{n:02x}").repeat(32),
            amount_msat: amount_sat * 1_000,
            expiry_secs: 3_600,
            cltv_delta,
            description: "bond".into(),
        };
        RingIncoming::BondInvoice {
            order_id: self.order_id,
            invoice: RingInvoice {
                ring_id: ring.id(),
                invoice: node.add_hold_invoice(&request).await.expect("invoice"),
            },
        }
    }

    fn payments(&self) -> usize {
        self.world.lock().expect("world").payments.len()
    }

    fn offer(&self, slots: u8) -> RingOffer {
        RingOffer {
            network: Network::Regtest,
            capacity_sat: CAPACITY,
            slots,
            announce: true,
            open_window_secs: self.window_secs,
            bond_sat: self.bond_sat,
            expires_at: NOW + 86_400,
            seat: self.members[0].seat(),
            rules: self.rules,
        }
    }

    /// The roster of the members at `order`, in that opening order.
    fn roster(&self, order: &[usize]) -> RingRoster {
        let seats = order.iter().map(|i| self.members[*i].seat()).collect();
        RingRoster::from_seats(self.terms(), seats, NOW).expect("roster")
    }

    /// Every member of `order`'s commit to `ring`.
    fn open(&self, order: &[usize], ring: &Ring) -> RingOpen {
        RingOpen {
            ring_id: ring.id(),
            commits: order
                .iter()
                .map(|i| RingCommitment {
                    nostr_pubkey: self.members[*i].identity.public_key().to_hex(),
                    signature: RingCommit::sign(ring, &self.members[*i].identity).signature,
                })
                .collect(),
        }
    }

    /// The instance sends `incoming` to member `i`.
    async fn deliver(
        &self,
        run: &mut RingRun,
        i: usize,
        incoming: RingIncoming,
    ) -> Result<Vec<Message>, RingRunError> {
        self.deliver_at(run, i, incoming, NOW).await
    }

    /// The instance sends `incoming` to member `i`, which reads it at `now`.
    async fn deliver_at(
        &self,
        run: &mut RingRun,
        i: usize,
        incoming: RingIncoming,
        now: u64,
    ) -> Result<Vec<Message>, RingRunError> {
        let member = &self.members[i];
        run.on_message(
            incoming,
            &self.instance.public_key(),
            &member.identity,
            &member.node,
            now,
        )
        .await
    }

    /// The instance's word that every member of `order` committed to `ring`.
    fn opens(&self, order: &[usize], ring: &Ring) -> RingIncoming {
        RingIncoming::Open {
            order_id: self.order_id,
            open: self.open(order, ring),
        }
    }

    /// The instance's report of how `ring` ended.
    fn closes(&self, ring: &Ring, verified: Vec<u8>, slashed: Vec<u8>) -> RingIncoming {
        RingIncoming::Closed {
            order_id: self.order_id,
            closed: RingClosed {
                ring_id: ring.id(),
                verified,
                slashed,
            },
        }
    }

    /// What member `i` sent, as the instance passes it on.
    fn relayed(message: &Message) -> RingIncoming {
        assert!(message.verify(), "runs only send well-formed messages");
        ring_wire::read(message).expect("a ring message")
    }

    /// One run per member, each holding a slot of a ring as large as the table.
    async fn seated(&self) -> Vec<RingRun> {
        let slots = self.members.len() as u8;
        let offer = self.offer(slots);
        let instance = self.instance.public_key();
        let mut runs = Vec::new();
        let (mut creator, first) =
            RingRun::create(instance, offer.clone(), 1, 7, 2, self.instance_node());
        assert!(first.verify());
        assert_eq!(creator.state(), RingState::Offering);
        let echo = RingIncoming::Offered {
            order_id: self.order_id,
            request_id: Some(1),
            offer,
        };
        assert!(
            self.deliver(&mut creator, 0, echo)
                .await
                .expect("echo")
                .is_empty()
        );
        runs.push(creator);
        for (i, member) in self.members.iter().enumerate().skip(1) {
            let request = JoinRequest {
                order_id: self.order_id,
                request_id: 10 + i as u64,
                trade_index: 8,
                terms: self.terms(),
                slots,
                seat: member.seat(),
                feerate_sat_vb: 2,
                instance_node: self.instance_node(),
                expires_at: NOW + 86_400,
            };
            let seat = request.seat.clone();
            let (mut run, take) = RingRun::join(instance, request);
            assert!(take.verify());
            assert_eq!(run.state(), RingState::Joining);
            let ack = RingIncoming::SeatTaken {
                order_id: self.order_id,
                request_id: Some(10 + i as u64),
                seat,
            };
            assert!(
                self.deliver(&mut run, i, ack)
                    .await
                    .expect("ack")
                    .is_empty()
            );
            runs.push(run);
        }
        for run in &runs {
            assert_eq!(run.state(), RingState::Seated);
        }
        runs
    }

    /// Every run with the roster of `order` accepted and its commit made.
    async fn committed(&self, order: &[usize]) -> (Vec<RingRun>, Ring) {
        let mut runs = self.seated().await;
        let roster = self.roster(order);
        let ring = roster.validate().expect("ring");
        for (i, run) in runs.iter_mut().enumerate() {
            let incoming = RingIncoming::Roster {
                order_id: self.order_id,
                roster: roster.clone(),
            };
            let out = self.deliver(run, i, incoming).await.expect("roster");
            // The answer is our own signature of this ring's id.
            let [commit] = out.as_slice() else {
                panic!("expected one commit, got {out:?}");
            };
            let Some(Payload::Ring(RingPayload::Commit(commit))) =
                &commit.get_inner_message_kind().payload
            else {
                panic!("not a commit");
            };
            commit
                .verify(&ring, &self.members[i].identity.public_key())
                .expect("our commit verifies");
            assert_eq!(run.state(), RingState::Committed);
        }
        (runs, ring)
    }

    /// Every run with every commit seen: the ring is open.
    async fn opened(&self, order: &[usize]) -> (Vec<RingRun>, Ring) {
        let (mut runs, ring) = self.committed(order).await;
        for (i, run) in runs.iter_mut().enumerate() {
            let incoming = RingIncoming::Open {
                order_id: self.order_id,
                open: self.open(order, &ring),
            };
            assert!(
                self.deliver(run, i, incoming)
                    .await
                    .expect("open")
                    .is_empty()
            );
            assert_eq!(run.state(), RingState::Open);
        }
        (runs, ring)
    }

    fn channels(&self) -> Vec<(String, String)> {
        let world = self.world.lock().expect("world");
        world
            .channels
            .iter()
            .map(|c| (c.opener.clone(), c.peer.clone()))
            .collect()
    }

    fn confirm_all(&self) {
        let outpoints: Vec<String> = {
            let world = self.world.lock().expect("world");
            world.channels.iter().map(|c| c.outpoint.clone()).collect()
        };
        for outpoint in outpoints {
            confirm(&self.world, &outpoint, 1);
        }
    }

    /// A channel of `capacity` from member `from` to member `to`, outside any ring.
    async fn channel(&self, from: usize, to: usize, capacity: u64) -> String {
        self.members[from]
            .node
            .open_channel(&OpenRequest {
                remote_pubkey: self.members[to].node.id(),
                remote_addr: None,
                capacity_sat: capacity,
                announce: true,
                feerate_sat_vb: 2,
            })
            .await
            .expect("channel")
    }

    fn edge_report(&self, ring: &Ring, outpoint: &str) -> RingIncoming {
        let (txid, index) = outpoint.split_once(':').expect("outpoint");
        RingIncoming::EdgeOpened {
            order_id: self.order_id,
            edge: RingEdge {
                ring_id: ring.id(),
                funding_txid: txid.to_string(),
                output_index: index.parse().expect("index"),
            },
        }
    }
}

/// Saves the run, forgets it and reads it back: a restart.
fn restarted(run: RingRun) -> RingRun {
    let json = run.to_json().expect("json");
    let state = run.state();
    drop(run);
    let back = RingRun::from_json(&json).expect("the stored run");
    assert_eq!(back.state(), state);
    back
}

#[tokio::test]
async fn a_ring_of_three_completes_and_survives_restarts_on_the_way() {
    let table = Table::new(3);
    // Not the order the members joined in.
    let order = [2, 0, 1];
    let (runs, ring) = table.opened(&order).await;
    let mut runs: Vec<RingRun> = runs.into_iter().map(restarted).collect();
    assert!(
        table.channels().is_empty(),
        "nothing is opened before every commit is in"
    );

    // Each member opens one channel, to the next in the ring, and reports it.
    let mut reports = Vec::new();
    for (i, run) in runs.iter_mut().enumerate() {
        let out = run
            .tick(&table.members[i].node, NOW + 10)
            .await
            .expect("tick");
        let [report] = out.as_slice() else {
            panic!("expected one channel report, got {out:?}");
        };
        reports.push(report.clone());
        // Opened once, however often the member looks.
        assert!(
            run.tick(&table.members[i].node, NOW + 20)
                .await
                .expect("tick")
                .is_empty()
        );
    }
    let mut opened = table.channels();
    opened.sort();
    let mut expected: Vec<(String, String)> = (0..3)
        .map(|k| {
            (
                table.members[order[k]].node.id(),
                table.members[order[(k + 1) % 3]].node.id(),
            )
        })
        .collect();
    expected.sort();
    assert_eq!(opened, expected);
    let mut runs: Vec<RingRun> = runs.into_iter().map(restarted).collect();

    // The instance passes each report to the member the channel was opened to.
    for (i, report) in reports.iter().enumerate() {
        let position = ring.position(&table.members[i].node_key()).expect("member");
        let next = order[(position + 1) % 3];
        let incoming = Table::relayed(report);
        assert!(matches!(incoming, RingIncoming::EdgeOpened { .. }));
        table
            .deliver(&mut runs[next], next, incoming)
            .await
            .expect("report");
    }
    // Unconfirmed channels are not confirmed to anyone.
    for (i, run) in runs.iter_mut().enumerate() {
        assert!(
            run.tick(&table.members[i].node, NOW + 30)
                .await
                .expect("tick")
                .is_empty()
        );
        assert_eq!(run.waiting_on(), Some("it is not confirmed yet"));
        assert!(!run.incoming_confirmed());
    }
    table.confirm_all();
    let mut runs: Vec<RingRun> = runs.into_iter().map(restarted).collect();

    let mut confirmations = Vec::new();
    for (i, run) in runs.iter_mut().enumerate() {
        let out = run
            .tick(&table.members[i].node, NOW + 40)
            .await
            .expect("tick");
        let [confirmation] = out.as_slice() else {
            panic!("expected one confirmation, got {out:?}");
        };
        assert!(run.incoming_confirmed());
        assert!(run.waiting_on().is_none());
        confirmations.push(confirmation.clone());
        // Confirmed once.
        assert!(
            run.tick(&table.members[i].node, NOW + 50)
                .await
                .expect("tick")
                .is_empty()
        );
    }
    // The instance passes each confirmation to the member that opened the channel.
    for (i, confirmation) in confirmations.iter().enumerate() {
        let position = ring.position(&table.members[i].node_key()).expect("member");
        let previous = order[(position + 2) % 3];
        let incoming = Table::relayed(confirmation);
        assert!(matches!(incoming, RingIncoming::EdgeVerified { .. }));
        table
            .deliver(&mut runs[previous], previous, incoming)
            .await
            .expect("confirmation");
    }
    for (i, run) in runs.iter_mut().enumerate() {
        assert!(run.our_channel_confirmed());
        assert!(!run.finished());
        let closed = RingIncoming::Closed {
            order_id: table.order_id,
            closed: RingClosed {
                ring_id: ring.id(),
                verified: vec![0, 1, 2],
                slashed: vec![],
            },
        };
        table.deliver(run, i, closed).await.expect("closed");
        assert_eq!(run.state(), RingState::Success);
        assert!(run.ended());
        assert_eq!(run.reported_confirmed(), &[0, 1, 2]);
    }
    assert_eq!(table.channels().len(), 3);
}

#[tokio::test]
async fn a_roster_that_is_not_the_ring_we_joined_gets_no_commit() {
    let table = Table::new(4);
    let mut runs = table.seated().await;
    // The ring was offered with four slots; member 1 is the one under test.
    let good = table.roster(&[3, 1, 0, 2]);
    let roster = |roster: RingRoster| RingIncoming::Roster {
        order_id: table.order_id,
        roster,
    };

    // Not from the instance.
    let stranger = Keys::generate();
    let result = runs[1]
        .on_message(
            roster(good.clone()),
            &stranger.public_key(),
            &table.members[1].identity,
            &table.members[1].node,
            NOW,
        )
        .await;
    assert!(matches!(result, Err(RingRunError::Sender)), "{result:?}");

    // A ring of the right size that leaves us out.
    let outsider = Member {
        node: Node {
            world: table.world.clone(),
            secret: secret(9),
            network: "regtest",
        },
        identity: Keys::generate(),
        trade: Keys::generate(),
    };
    let seats = vec![
        table.members[0].seat(),
        table.members[2].seat(),
        table.members[3].seat(),
        outsider.seat(),
    ];
    let without_us = RingRoster::from_seats(table.terms(), seats, NOW).expect("roster");
    let result = table.deliver(&mut runs[1], 1, roster(without_us)).await;
    assert!(
        matches!(
            result,
            Err(RingRunError::NotOurRing("our node is not in the roster"))
        ),
        "{result:?}"
    );

    // Our node, bound to someone else's key.
    let mut seized = good.clone();
    seized.seats[1].binding = table.members[1].binding_of(&stranger);
    let result = table.deliver(&mut runs[1], 1, roster(seized)).await;
    assert!(
        matches!(
            result,
            Err(RingRunError::NotOurRing(
                "our seat is bound to someone else's key"
            ))
        ),
        "{result:?}"
    );

    // Another capacity, and a smaller ring, than the order we joined showed.
    let mut terms = table.terms();
    terms.capacity_sat += 1;
    let seats = [3, 1, 0, 2]
        .iter()
        .map(|i| table.members[*i].seat())
        .collect();
    let bigger = RingRoster::from_seats(terms, seats, NOW).expect("roster");
    let smaller = table.roster(&[1, 0, 2]);
    for wrong in [bigger.clone(), smaller] {
        let result = table.deliver(&mut runs[1], 1, roster(wrong)).await;
        assert!(
            matches!(
                result,
                Err(RingRunError::NotOurRing(
                    "the roster is not the ring we joined"
                ))
            ),
            "{result:?}"
        );
    }
    // The creator compares with its own offer.
    let result = table.deliver(&mut runs[0], 0, roster(bigger)).await;
    assert!(
        matches!(
            result,
            Err(RingRunError::Wire(RingWireError::Invalid(
                RingMessageError::Mismatch(_)
            )))
        ),
        "{result:?}"
    );

    // Another member's binding is not a binding at all, or is another node's.
    let mut broken = good.clone();
    broken.seats[0].binding = "{}".to_string();
    let mut unbound = good.clone();
    unbound.seats[0].binding = table.members[2].seat().binding;
    for wrong in [broken, unbound] {
        let result = table.deliver(&mut runs[1], 1, roster(wrong)).await;
        assert!(
            matches!(result, Err(RingRunError::Wire(RingWireError::Invalid(_)))),
            "{result:?}"
        );
    }

    assert_eq!(runs[1].state(), RingState::Seated);
    assert_eq!(runs[0].state(), RingState::Seated);
    // The real roster is accepted after all that.
    let out = table
        .deliver(&mut runs[1], 1, roster(good))
        .await
        .expect("roster");
    assert_eq!(out.len(), 1);
    assert_eq!(runs[1].state(), RingState::Committed);
}

#[tokio::test]
async fn no_channel_is_opened_until_every_member_has_committed() {
    let table = Table::new(3);
    let order = [0, 1, 2];
    let (mut runs, ring) = table.committed(&order).await;
    let open = |open: RingOpen| RingIncoming::Open {
        order_id: table.order_id,
        open,
    };
    let good = table.open(&order, &ring);

    let mut missing = good.clone();
    missing.commits.pop();
    let stranger = Keys::generate();
    let mut swapped = good.clone();
    swapped.commits[2] = RingCommitment {
        nostr_pubkey: stranger.public_key().to_hex(),
        signature: RingCommit::sign(&ring, &stranger).signature,
    };
    let mut forged = good.clone();
    forged.commits[2].signature = good.commits[0].signature.clone();
    for wrong in [missing, swapped, forged] {
        let result = table.deliver(&mut runs[0], 0, open(wrong)).await;
        assert!(
            matches!(
                result,
                Err(RingRunError::Wire(RingWireError::Invalid(
                    RingMessageError::Commit(_)
                )))
            ),
            "{result:?}"
        );
        assert_eq!(runs[0].state(), RingState::Committed);
        assert!(
            runs[0]
                .tick(&table.members[0].node, NOW + 10)
                .await
                .expect("tick")
                .is_empty()
        );
    }
    // A channel report before the ring is open is out of order.
    let early = table.edge_report(&ring, &format!("{}:0", "cd".repeat(32)));
    let result = table.deliver(&mut runs[0], 0, early).await;
    assert!(
        matches!(result, Err(RingRunError::OutOfOrder(_))),
        "{result:?}"
    );
    assert!(table.channels().is_empty());

    table
        .deliver(&mut runs[0], 0, open(good))
        .await
        .expect("open");
    assert_eq!(runs[0].state(), RingState::Open);
    let out = runs[0]
        .tick(&table.members[0].node, NOW + 10)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(table.channels().len(), 1);
}

/// The positions of the member of a ring of two whose node key sorts first, and of the other.
fn first_and_second(table: &Table) -> (usize, usize) {
    if table.members[0].node.id() < table.members[1].node.id() {
        (0, 1)
    } else {
        (1, 0)
    }
}

/// In a ring of two, each member's next member is also its previous one. Both opening at once can
/// cross: Core Lightning refuses the other's open, drops the connection, and with it its own open
/// that the other node had already signed and stored as pending (#116). The member whose node key
/// sorts first opens at once; the other only once its node shows that channel.
#[tokio::test]
async fn in_a_ring_of_two_the_second_member_opens_once_its_node_shows_the_first_channel() {
    let table = Table::new(2);
    let (mut runs, _ring) = table.opened(&[0, 1]).await;
    let (first, second) = first_and_second(&table);

    // The second member waits, however often it looks, up to the end of its wait.
    for at in [NOW + 10, NOW + 20, NOW + 10 + RING_OF_TWO_WAIT_SECS - 1] {
        let out = runs[second]
            .tick(&table.members[second].node, at)
            .await
            .expect("tick");
        assert!(out.is_empty(), "{out:?}");
    }
    assert!(table.channels().is_empty());
    assert_eq!(runs[second].opened_outpoint(), None);
    assert_eq!(
        runs[second].waiting_on(),
        Some("the other member opens its channel first")
    );

    // The first opens at once.
    let out = runs[first]
        .tick(&table.members[first].node, NOW + 30)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    let first_id = table.members[first].node.id();
    let second_id = table.members[second].node.id();
    assert_eq!(
        table.channels(),
        vec![(first_id.clone(), second_id.clone())]
    );

    // Its channel is still pending, and the second member's node shows it: the second opens.
    let out = runs[second]
        .tick(&table.members[second].node, NOW + 40)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(
        table.channels(),
        vec![(first_id.clone(), second_id.clone()), (second_id, first_id)]
    );
    assert!(runs[second].opened_outpoint().is_some());
    assert_eq!(runs[second].waiting_on(), None);
}

/// The second member of a ring of two whose first member never opens still opens, once its wait
/// is over: the ring needs its channel, and in a ring with a bond its bond depends on it (#116).
#[tokio::test]
async fn in_a_ring_of_two_the_second_member_opens_after_its_wait_when_the_first_never_does() {
    let table = Table::new(2);
    let (mut runs, _ring) = table.opened(&[0, 1]).await;
    let (_, second) = first_and_second(&table);
    let node = &table.members[second].node;

    let out = runs[second].tick(node, NOW + 10).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert!(table.channels().is_empty());

    let out = runs[second]
        .tick(node, NOW + 10 + RING_OF_TWO_WAIT_SECS)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(table.channels().len(), 1);
    assert!(runs[second].opened_outpoint().is_some());
    assert_eq!(runs[second].waiting_on(), None);
}

/// A run that comes back late waits only while its next look still comes in the first half of the
/// window, and opens with half the window left: its wait is not stored (#116).
#[tokio::test]
async fn in_a_ring_of_two_the_second_member_never_waits_into_the_second_half_of_the_window() {
    let table = Table::new(2);
    let (mut runs, ring) = table.opened(&[0, 1]).await;
    let (_, second) = first_and_second(&table);
    let node = &table.members[second].node;
    // The middle of the window.
    let cutoff = ring.created_at + ring.terms.open_window_secs / 2;

    let out = runs[second].tick(node, NOW + 10).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");

    // It comes back half a minute before the cutoff, and waits again, as long as there is time to.
    let run = restarted(runs.remove(second));
    runs.insert(second, run);
    let out = runs[second].tick(node, cutoff - 30).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        runs[second].waiting_on(),
        Some("the other member opens its channel first")
    );

    // At the cutoff it opens, well before a full wait has passed.
    let out = runs[second].tick(node, cutoff).await.expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(table.channels().len(), 1);
    assert_eq!(runs[second].waiting_on(), None);
}

/// A run that looks seldom waits only while its next look still comes in the first half of the
/// window: otherwise that look could come too late, or after the window, and the run would never
/// open (#116).
#[tokio::test]
async fn in_a_ring_of_two_the_second_member_does_not_wait_when_its_next_look_comes_too_late() {
    const POLL: u64 = 600;
    let table = Table::new(2);
    let (mut runs, ring) = table.opened(&[0, 1]).await;
    let (_, second) = first_and_second(&table);
    let node = &table.members[second].node;
    // The middle of the window.
    let cutoff = ring.created_at + ring.terms.open_window_secs / 2;

    // Early in the window it waits, though its next look is ten minutes away.
    runs[second].set_poll_secs(POLL);
    let out = runs[second].tick(node, NOW + 10).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");

    // Come back five minutes before the cutoff, it opens at once: its next look would be past it.
    let mut run = restarted(runs.remove(second));
    run.set_poll_secs(POLL);
    runs.insert(second, run);
    let out = runs[second].tick(node, cutoff - 300).await.expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(table.channels().len(), 1);
    assert_eq!(runs[second].waiting_on(), None);
}

/// The caller's round can take longer than its poll: a run times its next look by how far apart
/// its last two looks were, when that is more (#116).
#[tokio::test]
async fn in_a_ring_of_two_the_second_member_times_its_next_look_by_the_gap_between_its_looks() {
    let table = Table::new(2);
    let (mut runs, ring) = table.opened(&[0, 1]).await;
    let (_, second) = first_and_second(&table);
    let node = &table.members[second].node;
    // The middle of the window.
    let cutoff = ring.created_at + ring.terms.open_window_secs / 2;
    runs[second].set_poll_secs(5);

    let out = runs[second].tick(node, cutoff - 200).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");

    // Its looks came 100 s apart, not 5: the next would come at the cutoff, so it opens now.
    let out = runs[second].tick(node, cutoff - 100).await.expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(table.channels().len(), 1);
    assert_eq!(runs[second].waiting_on(), None);
}

/// While the second member of a ring of two waits to open, that is what its run says holds it,
/// even when an edge report names a channel its node does not have (#116).
#[tokio::test]
async fn in_a_ring_of_two_the_wait_is_what_holds_the_second_member_until_it_opens() {
    let table = Table::new(2);
    let (mut runs, ring) = table.opened(&[0, 1]).await;
    let (_, second) = first_and_second(&table);
    // A channel point no node has, made up afresh.
    let nowhere = format!("{}:7", Keys::generate().public_key().to_hex());
    table
        .deliver(
            &mut runs[second],
            second,
            table.edge_report(&ring, &nowhere),
        )
        .await
        .expect("report");
    let node = &table.members[second].node;

    let out = runs[second].tick(node, NOW + 10).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        runs[second].waiting_on(),
        Some("the other member opens its channel first")
    );

    // Once it has opened, the report is what holds it.
    let out = runs[second]
        .tick(node, NOW + 10 + RING_OF_TWO_WAIT_SECS)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(
        runs[second].waiting_on(),
        Some("our node has no channel at that outpoint")
    );
}

/// The report of the channel a member opened goes out, even if its node then gives no answer about
/// the channel opened to it: that one is looked at again.
#[tokio::test]
async fn a_member_reports_its_channel_when_the_look_at_the_incoming_one_fails() {
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let previous = table.members[2].node.id();
    let incoming = table.channel(2, 0, ring.terms.capacity_sat).await;
    table.confirm_all();
    table
        .deliver(&mut runs[0], 0, table.edge_report(&ring, &incoming))
        .await
        .expect("report");
    let node = &table.members[0].node;

    let silent = |on: bool| {
        let mut world = table.world.lock().expect("world");
        world.unanswered_peers.clear();
        if on {
            world.unanswered_peers.insert(previous.clone());
        }
    };
    silent(true);
    let out = runs[0].tick(node, NOW + 10).await.expect("our own report");
    let [report] = out.as_slice() else {
        panic!("expected one channel report, got {out:?}");
    };
    assert!(matches!(
        Table::relayed(report),
        RingIncoming::EdgeOpened { .. }
    ));
    // With nothing to send, the owner hears of the node.
    assert!(runs[0].tick(node, NOW + 20).await.is_err());
    assert!(!runs[0].incoming_confirmed());

    silent(false);
    let out = runs[0].tick(node, NOW + 30).await.expect("tick");
    assert_eq!(out.len(), 1, "{out:?}");
    assert!(runs[0].incoming_confirmed());
}

/// The wait counts from the first look at the open ring, even one at which the node did not
/// answer: a look that fails does not start the wait over (#116).
#[tokio::test]
async fn in_a_ring_of_two_the_wait_counts_from_the_first_look_even_one_that_failed() {
    let table = Table::new(2);
    let (mut runs, _ring) = table.opened(&[0, 1]).await;
    let (_, second) = first_and_second(&table);
    let node = &table.members[second].node;

    table.world.lock().expect("world").fail_channel_lists = 1;
    assert!(runs[second].tick(node, NOW + 10).await.is_err());
    let out = runs[second].tick(node, NOW + 20).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");

    // A full wait after the look that failed, it opens.
    let out = runs[second]
        .tick(node, NOW + 10 + RING_OF_TWO_WAIT_SECS)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(table.channels().len(), 1);
}

/// A look whose node does not answer leaves the wait as what holds the second member of a ring
/// of two: nothing has changed, and the next look that works decides (#116).
#[tokio::test]
async fn in_a_ring_of_two_a_look_that_fails_keeps_the_wait_holding_the_second_member() {
    let table = Table::new(2);
    let (mut runs, _ring) = table.opened(&[0, 1]).await;
    let (_, second) = first_and_second(&table);
    let node = &table.members[second].node;

    let out = runs[second].tick(node, NOW + 10).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    table.world.lock().expect("world").fail_channel_lists = 1;
    assert!(runs[second].tick(node, NOW + 20).await.is_err());
    assert_eq!(
        runs[second].waiting_on(),
        Some("the other member opens its channel first")
    );

    let out = runs[second]
        .tick(node, NOW + 10 + RING_OF_TWO_WAIT_SECS)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    assert_eq!(runs[second].waiting_on(), None);
}

/// While the second member of a ring of two waits to open, the edge reported to it can confirm
/// between its two looks at its node's channels: the wait still holds it until it opens (#116).
#[tokio::test]
async fn in_a_ring_of_two_a_confirmed_edge_leaves_the_wait_holding_the_second_member() {
    let table = Table::new(2);
    let (mut runs, ring) = table.opened(&[0, 1]).await;
    let (first, second) = first_and_second(&table);

    // The first opens, its channel confirms, and its report reaches the second.
    let out = runs[first]
        .tick(&table.members[first].node, NOW + 10)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    table.confirm_all();
    let outpoint = runs[first].opened_outpoint().expect("opened").to_string();
    table
        .deliver(
            &mut runs[second],
            second,
            table.edge_report(&ring, &outpoint),
        )
        .await
        .expect("report");

    // The second's node shows no channel at its first look, and the confirmed one at its second.
    table.world.lock().expect("world").hide_channel_lists = 1;
    let node = &table.members[second].node;
    let out = runs[second].tick(node, NOW + 20).await.expect("tick");
    assert_eq!(out.len(), 1, "the edge is verified: {out:?}");
    assert_eq!(runs[second].opened_outpoint(), None);
    assert_eq!(
        runs[second].waiting_on(),
        Some("the other member opens its channel first")
    );

    // At its next look it opens.
    let out = runs[second].tick(node, NOW + 30).await.expect("tick");
    assert_eq!(out.len(), 1);
    assert!(runs[second].opened_outpoint().is_some());
    assert_eq!(runs[second].waiting_on(), None);
}

#[tokio::test]
async fn a_channel_reported_to_us_is_confirmed_only_as_our_node_sees_it() {
    // An old channel from the previous member, with the ring's very capacity.
    let table = Table::new(3);
    let order = [0, 1, 2];
    let old = table.channel(0, 1, CAPACITY).await;
    confirm(&table.world, &old, 500);
    let (mut runs, ring) = table.opened(&order).await;
    let result = table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &old))
        .await;
    assert!(
        matches!(
            result,
            Err(RingRunError::NotOurRing(
                "the channel existed before the ring"
            ))
        ),
        "{result:?}"
    );

    // An outpoint our node does not have.
    let nowhere = format!("{}:7", "ee".repeat(32));
    table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &nowhere))
        .await
        .expect("report");
    let out = runs[1]
        .tick(&table.members[1].node, NOW + 10)
        .await
        .expect("tick");
    // It still opens its own channel; it confirms nothing.
    assert_eq!(out.len(), 1);
    assert!(!runs[1].incoming_confirmed());
    assert_eq!(
        runs[1].waiting_on(),
        Some("our node has no channel at that outpoint")
    );
    // The report cannot be swapped for another.
    let other = format!("{}:8", "ee".repeat(32));
    let result = table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &other))
        .await;
    assert!(
        matches!(result, Err(RingRunError::OutOfOrder(_))),
        "{result:?}"
    );

    // A channel of another capacity, and one that we opened ourselves.
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&order).await;
    let small = table.channel(0, 1, CAPACITY / 2).await;
    confirm(&table.world, &small, 3);
    table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &small))
        .await
        .expect("report");
    runs[1]
        .tick(&table.members[1].node, NOW + 10)
        .await
        .expect("tick");
    assert_eq!(runs[1].waiting_on(), Some("its capacity is not the ring's"));
    assert!(!runs[1].incoming_confirmed());

    let ours = table.channel(2, 1, CAPACITY).await;
    confirm(&table.world, &ours, 3);
    // Member 2 is told that member 1 opened a channel to it, and is pointed at one it opened.
    table
        .deliver(&mut runs[2], 2, table.edge_report(&ring, &ours))
        .await
        .expect("report");
    runs[2]
        .tick(&table.members[2].node, NOW + 10)
        .await
        .expect("tick");
    assert_eq!(runs[2].waiting_on(), Some("our node opened that channel"));
    assert!(!runs[2].incoming_confirmed());

    // A confirmation of a channel that is not the one we opened.
    let out = runs[0]
        .tick(&table.members[0].node, NOW + 10)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1);
    let not_ours = RingIncoming::EdgeVerified {
        order_id: table.order_id,
        edge: RingEdge {
            ring_id: ring.id(),
            funding_txid: "ee".repeat(32),
            output_index: 0,
        },
    };
    let result = table.deliver(&mut runs[0], 0, not_ours).await;
    assert!(
        matches!(
            result,
            Err(RingRunError::NotOurRing(
                "that is not the channel we opened"
            ))
        ),
        "{result:?}"
    );
    assert!(!runs[0].our_channel_confirmed());
}

#[tokio::test]
async fn nothing_is_opened_after_the_window_and_a_crash_after_opening_opens_nothing_more() {
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;

    // Past the window nothing is opened.
    let late = ring.window_ends_at();
    assert!(
        runs[2]
            .tick(&table.members[2].node, late)
            .await
            .expect("tick")
            .is_empty()
    );
    assert!(table.channels().is_empty());

    // The channel is opened, and the agent dies before the run is saved.
    let before = runs[0].to_json().expect("json");
    let lost = runs[0]
        .tick(&table.members[0].node, NOW + 10)
        .await
        .expect("tick");
    assert_eq!(table.channels().len(), 1);
    let mut again = RingRun::from_json(&before).expect("the run as it was saved");
    assert!(again.opened_outpoint().is_none());
    let found = again
        .tick(&table.members[0].node, NOW + 20)
        .await
        .expect("tick");
    assert_eq!(table.channels().len(), 1, "no second channel");
    assert_eq!(again.opened_outpoint(), runs[0].opened_outpoint());
    assert_eq!(
        found[0].as_json().expect("json"),
        lost[0].as_json().expect("json"),
        "the same channel is reported"
    );

    // The window ends with channels missing: the instance's report ends the run.
    let closed = RingIncoming::Closed {
        order_id: table.order_id,
        closed: RingClosed {
            ring_id: ring.id(),
            verified: vec![],
            slashed: vec![],
        },
    };
    table.deliver(&mut again, 0, closed).await.expect("closed");
    assert_eq!(again.state(), RingState::Partial);
    assert!(again.ended());
    assert!(
        again
            .tick(&table.members[0].node, NOW + 30)
            .await
            .expect("tick")
            .is_empty()
    );
}

#[tokio::test]
async fn a_ring_can_be_left_while_it_fills_and_refusals_end_what_they_refuse() {
    let table = Table::new(3);
    let instance = table.instance.public_key();

    // The echo of someone else's offer is not ours.
    let offer = table.offer(3);
    let (mut creator, _) = RingRun::create(instance, offer.clone(), 1, 7, 2, None);
    let mut other = offer.clone();
    other.capacity_sat += 1;
    let echo = |offer: RingOffer, request_id: u64| RingIncoming::Offered {
        order_id: table.order_id,
        request_id: Some(request_id),
        offer,
    };
    for wrong in [echo(other, 1), echo(offer.clone(), 2)] {
        let result = table.deliver(&mut creator, 0, wrong).await;
        assert!(
            matches!(result, Err(RingRunError::OtherOrder)),
            "{result:?}"
        );
    }
    assert_eq!(creator.state(), RingState::Offering);
    assert!(
        creator.cancel(9, NOW).is_err(),
        "nothing to cancel without an order id"
    );
    table
        .deliver(&mut creator, 0, echo(offer, 1))
        .await
        .expect("echo");
    let cancel = creator.cancel(9, NOW).expect("cancel");
    assert_eq!(cancel[0].get_inner_message_kind().action, Action::Cancel);
    assert_eq!(creator.state(), RingState::Canceled);
    assert!(creator.ended());

    // A take the instance refuses, and a ring the instance cancels while it fills.
    let request = |request_id: u64| JoinRequest {
        order_id: table.order_id,
        request_id,
        trade_index: 8,
        terms: table.terms(),
        slots: 3,
        seat: table.members[1].seat(),
        feerate_sat_vb: 2,
        instance_node: None,
        expires_at: NOW + 86_400,
    };
    let (mut refused, _) = RingRun::join(instance, request(5));
    let refusal = |request_id: u64| RingIncoming::Refused {
        order_id: Some(table.order_id),
        request_id: Some(request_id),
        reason: Some(CantDoReason::NotAllowedByStatus),
    };
    let result = table.deliver(&mut refused, 1, refusal(5)).await;
    assert!(
        matches!(
            result,
            Err(RingRunError::Refused(Some(
                CantDoReason::NotAllowedByStatus
            )))
        ),
        "{result:?}"
    );
    assert_eq!(refused.state(), RingState::Canceled);

    let mut runs = table.seated().await;
    let canceled = RingIncoming::Canceled {
        order_id: table.order_id,
    };
    table
        .deliver(&mut runs[1], 1, canceled.clone())
        .await
        .expect("canceled");
    assert_eq!(runs[1].state(), RingState::Canceled);
    // Once the roster is accepted an instance's cancel is out of order.
    let (mut runs, _) = table.committed(&[0, 1, 2]).await;
    let result = table.deliver(&mut runs[1], 1, canceled).await;
    assert!(
        matches!(result, Err(RingRunError::OutOfOrder(_))),
        "{result:?}"
    );
    assert_eq!(runs[1].state(), RingState::Committed);
    assert!(
        runs[1].cancel(9, NOW).is_err(),
        "no backing out after the roster"
    );
}

#[tokio::test]
async fn ring_messages_travel_sealed_and_only_the_instance_is_heard() {
    let table = Table::new(2);
    let roster = table.roster(&[0, 1]);
    let ring = roster.validate().expect("ring");
    let member = &table.members[1];

    // What an agent builds reads back as what it is.
    let take = ring_wire::take(table.order_id, 3, member.seat());
    assert!(matches!(
        ring_wire::read(&take),
        Ok(RingIncoming::SeatTaken {
            request_id: Some(3),
            ..
        })
    ));
    let outpoint = format!("{}:1", "cd".repeat(32));
    let opened = ring_wire::edge_opened(table.order_id, &ring, &outpoint).expect("edge");
    let verified = ring_wire::edge_verified(table.order_id, &ring, &outpoint).expect("edge");
    assert!(matches!(
        ring_wire::read(&opened),
        Ok(RingIncoming::EdgeOpened { .. })
    ));
    assert!(matches!(
        ring_wire::read(&verified),
        Ok(RingIncoming::EdgeVerified { .. })
    ));
    for bad in ["", "cd:1", "cd"] {
        assert!(
            ring_wire::edge_opened(table.order_id, &ring, bad).is_err(),
            "{bad}"
        );
    }
    assert!(ring_wire::cancel(table.order_id, 1).verify());
    // A new offer has no id yet; a fiat action is not a ring message.
    let offer = ring_wire::offer(1, table.offer(2));
    assert!(offer.verify());
    assert_eq!(
        ring_wire::read(&offer),
        Err(RingWireError::Shape("no order id"))
    );
    let fiat = Message::new_order(Some(table.order_id), None, None, Action::FiatSent, None);
    assert_eq!(
        ring_wire::read(&fiat),
        Err(RingWireError::Shape("not a ring message"))
    );

    // The instance's roster, sealed for the member's trade key.
    let message = Message::new_order(
        Some(table.order_id),
        None,
        None,
        Action::RingRoster,
        Some(Payload::Ring(RingPayload::Roster(roster))),
    );
    let event = lease_wire::seal_for_peer(&message, &table.instance, member.trade.public_key())
        .expect("seal");
    let (incoming, sender) = ring_wire::open(&event, &member.trade)
        .expect("open")
        .expect("for the member");
    assert!(matches!(incoming, RingIncoming::Roster { .. }));
    assert!(ring_wire::from_instance(
        &sender,
        &table.instance.public_key()
    ));
    assert_eq!(ring_wire::open(&event, &table.members[0].trade), Ok(None));
    // The same message from anyone else is not heard.
    let stranger = Keys::generate();
    let event =
        lease_wire::seal_for_peer(&message, &stranger, member.trade.public_key()).expect("seal");
    let (_, sender) = ring_wire::open(&event, &member.trade)
        .expect("open")
        .expect("for the member");
    assert!(!ring_wire::from_instance(
        &sender,
        &table.instance.public_key()
    ));
    // And our own messages go to the instance sealed like any other.
    let sealed = lease_wire::seal_for_instance(
        &take,
        &member.identity,
        &member.trade,
        table.instance.public_key(),
        0,
    )
    .expect("seal");
    assert_eq!(sealed.pubkey, member.trade.public_key());
}

#[tokio::test]
async fn ring_runs_are_stored_owner_only_and_refused_when_opened_up() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    use crate::ring::store::RingStore;
    use crate::secretfile::SecretFileError;

    let dir = std::env::temp_dir().join(format!("bipnip-rings-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    assert_eq!(std::fs::metadata(&dir).expect("meta").mode() & 0o777, 0o700);

    let table = Table::new(3);
    let (runs, _) = table.committed(&[1, 2, 0]).await;
    for run in &runs {
        store.save(run).expect("save");
        store.save(run).expect("saving again replaces the file");
    }
    let loaded = store.load().expect("load");
    assert!(loaded.problems.is_empty(), "{:?}", loaded.problems);
    assert_eq!(loaded.runs.len(), 3);
    let mut keys: Vec<String> = loaded.runs.iter().map(RingRun::store_key).collect();
    let mut expected: Vec<String> = runs.iter().map(RingRun::store_key).collect();
    keys.sort();
    expected.sort();
    assert_eq!(keys, expected, "one file per run, each under its own key");
    for run in &loaded.runs {
        assert_eq!(run.state(), RingState::Committed);
    }

    // A file others can read is refused; the other runs still load.
    let file = dir.join(format!("ring-{}.json", runs[0].store_key()));
    assert_eq!(
        std::fs::metadata(&file).expect("meta").mode() & 0o777,
        0o600
    );
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).expect("chmod");
    let loaded = store.load().expect("load");
    assert_eq!(loaded.runs.len(), 2);
    assert_eq!(
        loaded.problems,
        vec![(
            format!("ring-{}.json", runs[0].store_key()),
            StoreError::File(SecretFileError::TooOpen(0o644))
        )]
    );
    // A record with a field added, or whose state needs a roster it lacks.
    let good = runs[0].to_json().expect("json");
    assert!(RingRun::from_json(&good).is_ok());
    assert!(RingRun::from_json(&good.replacen('{', "{\"extra\":1,", 1)).is_err());
    let mut value: serde_json::Value = serde_json::from_str(&good).expect("json");
    value["roster"] = serde_json::Value::Null;
    assert!(RingRun::from_json(&value.to_string()).is_err());
}

// ---- bonds ---------------------------------------------------------------------------------

#[tokio::test]
async fn a_bond_is_paid_once_and_only_to_the_instances_node_for_the_rings_amount() {
    let table = Table::bonded(3);
    let (mut runs, ring) = table.committed(&[0, 1, 2]).await;
    assert_eq!(ring.terms.bond_sat, BOND);
    let node = &table.members[0].node;
    let mut run = runs.remove(0);
    assert_eq!(run.bond_status(), "awaited");
    // No invoice yet: a look at the node pays nothing.
    assert!(run.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(table.payments(), 0);

    // Invoices that are not the ring's bond to the instance's node are never kept, so never paid.
    let stranger = Node {
        world: table.world.clone(),
        secret: secret(42),
        network: "regtest",
    };
    let house = &table.house;
    let wrong = [
        (
            "another node",
            table.bond_invoice(&ring, &stranger, BOND, 300, 1).await,
        ),
        (
            "a larger amount",
            table.bond_invoice(&ring, house, BOND + 1, 300, 2).await,
        ),
        (
            "a smaller amount",
            table.bond_invoice(&ring, house, BOND - 1, 300, 3).await,
        ),
        (
            "too long a lock",
            table
                .bond_invoice(&ring, house, BOND, MAX_BOND_CLTV_DELTA + 1, 4)
                .await,
        ),
    ];
    for (what, incoming) in wrong {
        let refused = table.deliver(&mut run, 0, incoming).await;
        assert!(
            matches!(refused, Err(RingRunError::Bond(_))),
            "{what}: {refused:?}"
        );
        assert!(run.bond().is_none(), "{what}");
    }
    let good = table.bond_invoice(&ring, house, BOND, 300, 5).await;
    let RingIncoming::BondInvoice { invoice, .. } = &good else {
        panic!("not a bond invoice");
    };
    // For another ring, and after it expired.
    let elsewhere = RingIncoming::BondInvoice {
        order_id: table.order_id,
        invoice: RingInvoice {
            ring_id: "ef".repeat(32),
            invoice: invoice.invoice.clone(),
        },
    };
    let refused = table.deliver(&mut run, 0, elsewhere).await;
    assert!(matches!(refused, Err(RingRunError::NotOurRing(_))));
    let late = run
        .on_message(
            good.clone(),
            &table.instance.public_key(),
            &table.members[0].identity,
            node,
            NOW + 3_600,
        )
        .await;
    assert!(matches!(late, Err(RingRunError::Bond(_))), "{late:?}");
    // From someone who is not the instance.
    let forged = run
        .on_message(
            good.clone(),
            &Keys::generate().public_key(),
            &table.members[0].identity,
            node,
            NOW,
        )
        .await;
    assert!(matches!(forged, Err(RingRunError::Sender)));
    assert!(run.bond().is_none());
    assert!(run.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(table.payments(), 0);

    // The real one is kept, and paid only on the next look at the node.
    assert!(
        table
            .deliver(&mut run, 0, good.clone())
            .await
            .expect("bond invoice")
            .is_empty()
    );
    assert_eq!(run.bond_status(), "checked");
    assert_eq!(table.payments(), 0);
    let hash = run.bond().expect("bond").payment_hash.clone();
    assert_eq!(hash, "05".repeat(32));
    let before_paying = run.to_json().expect("json");
    let mut run = restarted(run);
    assert!(run.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(run.bond_status(), "sent");
    {
        let world = table.world.lock().expect("world");
        assert_eq!(world.invoices.get(&hash), Some(&HoldState::Accepted));
        assert_eq!(world.payments.get(&hash), Some(&PaymentState::InFlight));
        assert_eq!(world.payments.len(), 1);
    }
    // More looks, the same invoice again, a restart: one payment.
    assert!(run.tick(node, NOW).await.expect("tick").is_empty());
    assert!(
        table
            .deliver(&mut run, 0, good.clone())
            .await
            .expect("again")
            .is_empty()
    );
    let mut run = restarted(run);
    assert!(run.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(table.payments(), 1);
    // A second, different invoice is not taken.
    let second = table.bond_invoice(&ring, house, BOND, 300, 6).await;
    let refused = table.deliver(&mut run, 0, second).await;
    assert!(matches!(refused, Err(RingRunError::OutOfOrder(_))));
    assert_eq!(table.payments(), 1);

    // A run that stopped after paying and before it was saved finds its payment on the node.
    let mut crashed = RingRun::from_json(&before_paying).expect("the stored run");
    assert_eq!(crashed.bond_status(), "checked");
    assert!(crashed.tick(node, NOW).await.expect("tick").is_empty());
    assert_eq!(crashed.bond_status(), "sent");
    assert_eq!(table.payments(), 1);

    // With every bond locked the instance sends the commits, and the ring goes on as any other.
    let open = RingIncoming::Open {
        order_id: table.order_id,
        open: table.open(&[0, 1, 2], &ring),
    };
    assert!(
        table
            .deliver(&mut run, 0, open)
            .await
            .expect("open")
            .is_empty()
    );
    assert_eq!(run.state(), RingState::Open);
}

/// The node answered that the bond's payment was under way, and then found no route.
#[tokio::test]
async fn a_bond_whose_payment_failed_after_it_was_out_is_paid_again() {
    let table = Table::bonded(3);
    let (mut runs, ring) = table.committed(&[0, 1, 2]).await;
    let node = &table.members[0].node;
    let run = &mut runs[0];
    let invoice = table.bond_invoice(&ring, &table.house, BOND, 300, 5).await;
    table.deliver(run, 0, invoice).await.expect("bond invoice");
    run.tick(node, NOW).await.expect("tick");
    assert_eq!(run.bond_status(), "sent");
    let hash = "05".repeat(32);
    let failed = PaymentState::Failed {
        reason: "no route".into(),
    };
    {
        let mut world = table.world.lock().expect("world");
        world.payments.insert(hash.clone(), failed.clone());
        world.pays_nothing = Some(Ok(failed));
    }
    run.tick(node, NOW + 60).await.expect("tick");
    assert_eq!(run.bond_status(), "checked");
    let why = run.waiting_on().expect("a reason");
    assert!(why.contains("no route"), "{why}");
    table.world.lock().expect("world").pays_nothing = None;
    run.tick(node, NOW + 90).await.expect("tick");
    assert_eq!((run.bond_status(), run.waiting_on()), ("sent", None));

    // Out, and without a record: it may have been paid.
    table.world.lock().expect("world").payments.remove(&hash);
    run.tick(node, NOW + 120).await.expect("tick");
    assert_eq!((run.bond_status(), table.payments()), ("sent", 0));
}

/// A member's node gives an error while it handles the roster. The instance sends that once, so it
/// is looked at again, and the error is told.
#[tokio::test]
async fn a_roster_the_node_failed_at_is_looked_at_again() {
    use nostr_sdk::prelude::Client;

    use crate::lease::link::Link;
    use crate::ring::link::step;
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-roster-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(3);
    let mut run = table.seated().await.remove(0);
    let member = &table.members[0];
    let roster = Message::new_order(
        Some(table.order_id),
        None,
        None,
        Action::RingRoster,
        Some(Payload::Ring(RingPayload::Roster(table.roster(&[0, 1, 2])))),
    );
    let to = member.trade.public_key();
    let event = lease_wire::seal_for_peer(&roster, &table.instance, to).expect("seal");
    let mut link = Link::shared(
        Client::default(),
        member.identity.clone(),
        member.trade.clone(),
        table.instance.public_key(),
        0,
    );
    link.deliver(vec![event], true);
    table.world.lock().expect("world").fail_channel_lists = 1;
    let report = step(&mut run, &mut link, &member.node, &store, NOW).await;
    let told = report.expect("step").problems;
    assert!(told.len() == 1 && told[0].starts_with("node: "), "{told:?}");
    assert_eq!(run.state(), RingState::Seated);
    let report = step(&mut run, &mut link, &member.node, &store, NOW).await;
    assert_eq!(report.expect("step").handled, 1);
    assert_eq!(run.state(), RingState::Committed);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A ring's bond waits while the instance's node is revoked or bound to another key, says why, and
/// goes out once that node is bound to the instance again.
#[tokio::test(flavor = "multi_thread")]
async fn a_bond_waits_for_the_binding_of_the_instances_node() {
    use BindingAction::{Bind, Revoke};
    use nostr_sdk::local_relay::MockRelay;

    use crate::lease::link::Link;
    use crate::payee::HOLD_SECS;
    use crate::relay::{connected, publish};
    use crate::ring::link::step;
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-payee-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let relay = MockRelay::run().await.expect("relay");
    let relays = vec![relay.url().await.to_string()];
    let table = Table::bonded(3);
    let (mut runs, ring) = table.committed(&[0, 1, 2]).await;
    let (run, member) = (&mut runs[0], &table.members[0]);
    let invoice = table.bond_invoice(&ring, &table.house, BOND, 300, 1).await;
    table.deliver(run, 0, invoice).await.expect("bond invoice");
    let mut link = Link::shared(
        connected(&relays).await.expect("connect"),
        member.identity.clone(),
        member.trade.clone(),
        table.instance.public_key(),
        0,
    );
    let says = async |action, key: &Keys, at| {
        let event = table.house.says(action, Network::Regtest, key, at);
        let event = event.finalize(key).expect("sign");
        publish(&event, &relays).await.expect("publish");
    };

    let another = Keys::generate();
    says(Bind, &table.instance, NOW - 60).await;
    let mut now = NOW;
    for (action, key, at, why) in [
        (Revoke, &table.instance, NOW - 50, "revoked"),
        (Bind, &another, NOW - 40, "another key"),
    ] {
        says(action, key, at).await;
        let report = step(run, &mut link, &member.node, &store, now).await;
        let said = report.expect("step").problems;
        assert!(said.iter().any(|line| line.contains(why)), "{said:?}");
        assert!(run.waiting_on().is_some_and(|line| line.contains(why)));
        assert_eq!((run.bond_status(), table.payments()), ("checked", 0));
        now += 2 * HOLD_SECS + 20;
    }
    says(Bind, &table.instance, NOW - 30).await;
    // An error of our own node is told once, with when the bond is tried again. The ring waits on
    // that then, and no longer on the binding.
    let error = BackendError::Unavailable("no answer".into());
    table.world.lock().expect("world").pays_nothing = Some(Err(error));
    let report = step(run, &mut link, &member.node, &store, now).await;
    let said = report.expect("step").problems;
    let once = said.len() == 1 && said[0].contains("no answer; next try in 5 s");
    assert!(once && table.payments() == 0, "{said:?}");
    let why = run.waiting_on().expect("a reason");
    assert!(why.contains("bond") && why.contains("no answer"), "{why}");
    // The payment may be out all the same. A ring that opens then waits on it no longer.
    let mut opened = RingRun::from_json(&run.to_json().expect("json")).expect("the stored run");
    assert!(opened.tick(&member.node, now).await.is_err() && opened.waiting_on().is_some());
    let open = RingIncoming::Open {
        order_id: table.order_id,
        open: table.open(&[0, 1, 2], &ring),
    };
    table.deliver(&mut opened, 0, open).await.expect("open");
    assert_eq!(
        (opened.state(), opened.waiting_on()),
        (RingState::Open, None)
    );
    table.world.lock().expect("world").pays_nothing = None;
    now += 20;
    let report = step(run, &mut link, &member.node, &store, now).await;
    assert_eq!(report.expect("step").problems, Vec::<String>::new());
    assert_eq!((run.bond_status(), table.payments()), ("sent", 1));
    assert_eq!(run.waiting_on(), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_ring_with_a_bond_gets_no_commit_when_the_instances_node_is_not_known() {
    let mut table = Table::bonded(3);
    table.know_house = false;
    let mut runs = table.seated().await;
    let roster = RingIncoming::Roster {
        order_id: table.order_id,
        roster: table.roster(&[0, 1, 2]),
    };
    let refused = table.deliver(&mut runs[0], 0, roster).await;
    assert!(
        matches!(refused, Err(RingRunError::NotOurRing(_))),
        "{refused:?}"
    );
    assert_eq!(runs[0].state(), RingState::Seated);

    // A bond the roster names that the order did not: the terms differ, so no commit either.
    let plain = Table::new(3);
    let mut runs = plain.seated().await;
    let mut terms = plain.terms();
    terms.bond_sat = BOND;
    let seats = plain.members.iter().map(Member::seat).collect();
    let roster = RingIncoming::Roster {
        order_id: plain.order_id,
        roster: RingRoster::from_seats(terms, seats, NOW).expect("roster"),
    };
    for (i, run) in runs.iter_mut().enumerate() {
        let refused = plain.deliver(run, i, roster.clone()).await;
        assert!(refused.is_err(), "member {i}: {refused:?}");
        assert_eq!(run.state(), RingState::Seated);
    }
}

#[tokio::test]
async fn a_bonded_ring_canceled_after_the_commits_ends_the_run_and_a_plain_one_is_not() {
    let table = Table::bonded(3);
    let (mut runs, _) = table.committed(&[0, 1, 2]).await;
    let canceled = RingIncoming::Canceled {
        order_id: table.order_id,
    };
    assert!(
        table
            .deliver(&mut runs[0], 0, canceled.clone())
            .await
            .expect("canceled")
            .is_empty()
    );
    assert_eq!(runs[0].state(), RingState::Canceled);
    assert!(runs[0].ended());

    // Without a bond nothing can cancel a ring once its roster is fixed.
    let plain = Table::new(3);
    let (mut runs, _) = plain.committed(&[0, 1, 2]).await;
    let canceled = RingIncoming::Canceled {
        order_id: plain.order_id,
    };
    let refused = plain.deliver(&mut runs[0], 0, canceled).await;
    assert!(matches!(refused, Err(RingRunError::OutOfOrder(_))));
    assert_eq!(runs[0].state(), RingState::Committed);
}

/// The invoice in a bond claim a run sent.
fn claimed_invoice(out: &[Message], ring: &Ring) -> String {
    let [message] = out else {
        panic!("expected one claim, got {out:?}");
    };
    assert!(message.verify());
    let kind = message.get_inner_message_kind();
    assert_eq!(kind.action, Action::RingBondClaim);
    let Some(Payload::Ring(RingPayload::Invoice(claim))) = &kind.payload else {
        panic!("not a claim");
    };
    assert_eq!(claim.ring_id, ring.id());
    claim.invoice.clone()
}

#[tokio::test]
async fn a_member_owed_a_bond_claims_the_exact_payout_and_sees_it_paid_on_its_own_node() {
    let table = Table::bonded(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    // The window ended; member 2 never opened to member 0 and lost its bond.
    let closed = RingIncoming::Closed {
        order_id: table.order_id,
        closed: RingClosed {
            ring_id: ring.id(),
            verified: vec![0],
            slashed: vec![2],
        },
    };
    for (i, run) in runs.iter_mut().enumerate() {
        table.deliver(run, i, closed.clone()).await.expect("closed");
        assert_eq!(run.state(), RingState::Partial);
        assert_eq!(run.reported_slashed(), &[2]);
    }
    // Only member 0 is owed, and only its run has more to do.
    assert_eq!(runs[0].owed_status(), "owed");
    assert!(!runs[0].finished());
    for (i, run) in runs.iter_mut().enumerate().skip(1) {
        assert_eq!(run.owed_status(), "-");
        assert!(run.ended());
        let node = &table.members[i].node;
        assert!(run.tick(node, NOW).await.expect("tick").is_empty());
    }

    let node = &table.members[0].node;
    let mut run = restarted(runs.remove(0));
    let out = run.tick(node, NOW).await.expect("tick");
    let invoice = claimed_invoice(&out, &ring);
    let parsed: Bolt11Invoice = invoice.parse().expect("an invoice");
    assert_eq!(
        parsed.amount_milli_satoshis(),
        Some(payout_sat(BOND) * 1_000)
    );
    assert_eq!(parsed.get_payee_pub_key().to_string(), node.id());
    assert_eq!(run.owed_status(), "claimed");
    // Not paid yet: nothing more is sent, also after a restart.
    let mut run = restarted(run);
    assert!(run.tick(node, NOW + 30).await.expect("tick").is_empty());
    assert!(!run.finished());

    // A late refusal of another message of the ring (a repeated channel report carries no
    // request id) leaves the claim alone: the instance may be paying it (CodeRabbit on #89).
    let claim_request = out[0].get_inner_message_kind().request_id;
    assert!(claim_request.is_some(), "the claim goes under a request id");
    let refusal = |request_id| RingIncoming::Refused {
        order_id: Some(table.order_id),
        request_id,
        reason: Some(CantDoReason::NotAllowedByStatus),
    };
    let refused = table.deliver(&mut run, 0, refusal(None)).await;
    assert!(matches!(refused, Err(RingRunError::Refused(_))));
    assert_eq!(run.owed_status(), "claimed");
    // The instance refuses the claim (it has not settled the bond yet): a new one goes out, but
    // not at once.
    let refused = table.deliver(&mut run, 0, refusal(claim_request)).await;
    assert!(matches!(refused, Err(RingRunError::Refused(_))));
    assert_eq!(run.owed_status(), "owed");
    assert!(run.tick(node, NOW + 30).await.expect("tick").is_empty());
    let out = run.tick(node, NOW + 61).await.expect("tick");
    let second = claimed_invoice(&out, &ring);
    assert_ne!(second, invoice);

    // Our count starts before the node makes the invoice, so it ends first. While the node still
    // calls it payable the instance may be paying it: the claim stays, and stays watched.
    assert!(
        run.tick(node, NOW + 61 + 3_600)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(run.owed_status(), "claimed");
    // An invoice the node let expire unpaid is replaced too.
    table.world.lock().expect("world").clock = Some(NOW + 61 + 3_600);
    assert!(
        run.tick(node, NOW + 61 + 3_600)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(run.owed_status(), "owed");
    let out = run.tick(node, NOW + 61 + 3_601).await.expect("tick");
    let third = claimed_invoice(&out, &ring);
    assert_ne!(third, second);

    // The instance pays it: our own node says so, and the run is done.
    table
        .house
        .pay_invoice(&third, 0, 0)
        .await
        .expect("the payout");
    assert!(
        run.tick(node, NOW + 61 + 3_700)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(run.owed_status(), "paid");
    assert!(run.ended());
    let mut run = restarted(run);
    assert!(
        run.tick(node, NOW + 61 + 3_800)
            .await
            .expect("tick")
            .is_empty()
    );
    assert!(run.ended());
}

/// On a node that keeps no hold invoices (an LDK Server, or Core Lightning's `hold` plugin, which
/// knows only its own), a bond claim is still seen paid: it is a plain invoice, asked about as one.
#[tokio::test]
async fn a_bond_claim_is_seen_paid_on_a_node_that_keeps_no_hold_invoices() {
    let table = Table::bonded(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let closed = RingIncoming::Closed {
        order_id: table.order_id,
        closed: RingClosed {
            ring_id: ring.id(),
            verified: vec![0],
            slashed: vec![2],
        },
    };
    table
        .deliver(&mut runs[0], 0, closed)
        .await
        .expect("closed");
    let inner = &table.members[0].node;
    let node = NoHold(Node {
        world: inner.world.clone(),
        secret: inner.secret,
        network: inner.network,
    });
    let mut run = runs.remove(0);
    let out = run.tick(&node, NOW).await.expect("tick");
    let invoice = claimed_invoice(&out, &ring);
    assert!(run.tick(&node, NOW + 30).await.expect("tick").is_empty());
    assert_eq!(run.owed_status(), "claimed");
    table
        .house
        .pay_invoice(&invoice, 0, 0)
        .await
        .expect("the payout");
    assert!(run.tick(&node, NOW + 60).await.expect("tick").is_empty());
    assert_eq!(run.owed_status(), "paid");
    assert!(run.ended());
}

/// When a ring ends, each member writes up the edge opened to it: the member before it is the
/// opener, and the result is what its own node confirmed.
#[tokio::test]
async fn a_member_owes_the_outcome_of_the_edge_opened_to_it() {
    use mostro_core::outcome::{Deal, OutcomeResult};
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    assert!(runs.iter().all(|run| run.outcome().is_none()));
    let closed = RingIncoming::Closed {
        order_id: table.order_id,
        closed: RingClosed {
            ring_id: ring.id(),
            verified: vec![0, 1, 2],
            slashed: vec![],
        },
    };
    for (i, run) in runs.iter_mut().enumerate() {
        table.deliver(run, i, closed.clone()).await.expect("closed");
        assert!(run.ended());
        let outcome = run.outcome().expect("an outcome");
        let own = table.members[i].node_key();
        assert_eq!(outcome.deal, Deal::Ring);
        assert_eq!(outcome.subject, ring.id());
        assert_eq!(
            outcome.nodes,
            [ring.receives_from(&own).expect("in it"), own]
        );
        assert!(matches!(
            outcome.result,
            OutcomeResult::Opened | OutcomeResult::Missing
        ));
        assert!(run.outcome_owed() && !run.finished());
        run.set_outcome_sent();
        assert!(run.finished());
    }
}

/// For the daemon's tests, which run on the real clock: the instance's key and two runs of member
/// 0 (the node of `secret(1)`). One holds a slot in a ring that is still filling at `now`; the
/// other committed to a ring whose window ended a minute before, and never heard how that ended.
pub(crate) async fn filling_and_over(now: u64) -> (PublicKey, [RingRun; 2]) {
    let table = Table::new(3);
    let instance = table.instance.public_key();
    let begun = now - table.window_secs - 60;
    // One seat for both runs and their answers: each one made has another signature.
    let seat = table.members[0].seat();
    let mut runs = [1, 2].map(|request_id| {
        let request = JoinRequest {
            order_id: table.order_id,
            request_id,
            trade_index: 8,
            terms: table.terms(),
            slots: 3,
            seat: seat.clone(),
            feerate_sat_vb: 2,
            instance_node: None,
            expires_at: now + 3_600,
        };
        RingRun::join(instance, request).0
    });
    for (run, request_id) in runs.iter_mut().zip([1, 2]) {
        let seated = RingIncoming::SeatTaken {
            order_id: table.order_id,
            request_id: Some(request_id),
            seat: seat.clone(),
        };
        let out = table.deliver_at(run, 0, seated, begun).await;
        assert!(out.expect("a slot").is_empty());
    }
    let seats = table.members.iter().map(Member::seat).collect();
    let roster = RingIncoming::Roster {
        order_id: table.order_id,
        roster: RingRoster::from_seats(table.terms(), seats, begun).expect("roster"),
    };
    let out = table.deliver_at(&mut runs[1], 0, roster, begun).await;
    assert_eq!(out.expect("roster").len(), 1, "our commit");
    (instance, runs)
}

/// What a member's listing says holds its roster back is what held it back at the last look: a
/// clock that is right again is no reason any more.
#[tokio::test]
async fn a_member_says_what_holds_its_roster_back_now() {
    let table = Table {
        rules: mostro_core::rules::Rules {
            min_channels: 2,
            ..Default::default()
        },
        ..Table::new(3)
    };
    let mut run = table.seated().await.remove(0);
    let ahead = NOW + mostro_core::node_binding::MAX_FUTURE_SKEW_SECS + 1;
    let seats = table.members.iter().map(Member::seat).collect();
    let roster = RingIncoming::Roster {
        order_id: table.order_id,
        roster: RingRoster::from_seats(table.terms(), seats, ahead).expect("roster"),
    };
    // First our clock, then our node's graph.
    for (at, why) in [(NOW, "clock"), (NOW + 1, "graph")] {
        let refused = table.deliver_at(&mut run, 0, roster.clone(), at).await;
        assert!(
            matches!(refused, Err(RingRunError::OutOfOrder(_))),
            "{refused:?}"
        );
        assert!(run.waiting_on().expect("a reason").contains(why), "{run:?}");
    }
    {
        let mut world = table.world.lock().expect("world");
        for member in &table.members[1..] {
            let node = member.node_key().to_string();
            world.graph.insert(node, (2, 2_000_000));
        }
    }
    let out = table.deliver_at(&mut run, 0, roster, NOW + 2).await;
    assert_eq!(out.expect("roster").len(), 1, "our commit");
    assert_eq!(run.waiting_on(), None);
}

/// A member checks the ring's rules on its own node's graph before it commits: the instance
/// checked them on its own graph, which a member does not take on its word.
#[tokio::test]
async fn a_member_checks_the_rings_rules_on_its_own_graph_before_it_commits() {
    let table = Table {
        rules: mostro_core::rules::Rules {
            min_channels: 2,
            ..Default::default()
        },
        ..Table::new(3)
    };
    let mut runs = table.seated().await;
    let roster = table.roster(&[0, 1, 2]);
    let ring = roster.validate().expect("ring");
    assert!(ring.text().starts_with("bipnip-ring:v2:"));
    let incoming = || RingIncoming::Roster {
        order_id: table.order_id,
        roster: roster.clone(),
    };
    // Member 0's node does not see the others with two channels yet: no commit, looked at again.
    let result = table.deliver(&mut runs[0], 0, incoming()).await;
    assert!(
        matches!(result, Err(RingRunError::OutOfOrder(_))),
        "{result:?}"
    );
    assert_eq!(runs[0].state(), RingState::Seated);
    {
        let mut world = table.world.lock().expect("world");
        for member in &table.members[1..] {
            world
                .graph
                .insert(member.node_key().to_string(), (2, 2_000_000));
        }
    }
    let out = table
        .deliver(&mut runs[0], 0, incoming())
        .await
        .expect("roster");
    assert_eq!(out.len(), 1, "our commit");
    assert_eq!(runs[0].state(), RingState::Committed);
    // The rules are kept with the run.
    let stored = RingRun::from_json(&runs[0].to_json().expect("json")).expect("stored");
    assert_eq!(stored.terms().rules, table.rules);
}

/// The run of a member that is owed the other member's bond, and its ring: a ring of two that
/// closed without the other's channel.
async fn owed_run(table: &Table) -> (RingRun, Ring) {
    let (mut runs, ring) = table.opened(&[0, 1]).await;
    let closed = RingIncoming::Closed {
        order_id: table.order_id,
        closed: RingClosed {
            ring_id: ring.id(),
            verified: vec![0],
            slashed: vec![1],
        },
    };
    let mut run = runs.remove(0);
    table.deliver(&mut run, 0, closed).await.expect("closed");
    assert_eq!(run.owed_status(), "owed");
    (run, ring)
}

/// The instance's refusal of a claim a run sent, which names the claim's request id.
fn refusal_of(table: &Table, claim: &[Message]) -> RingIncoming {
    let request_id = claim[0].get_inner_message_kind().request_id;
    assert!(request_id.is_some(), "the claim goes under a request id");
    RingIncoming::Refused {
        order_id: Some(table.order_id),
        request_id,
        reason: Some(CantDoReason::NotAllowedByStatus),
    }
}

/// A claim goes out twice when no relay confirms the first in time: the instance refuses the copy
/// while it pays the first. The refused claim stays watched, also across a restart, and its
/// payment ends the run.
#[tokio::test]
async fn a_refused_claim_that_is_paid_all_the_same_ends_the_run() {
    let table = Table::bonded(2);
    let (mut run, ring) = owed_run(&table).await;
    let node = &table.members[0].node;
    let first = run.tick(node, NOW).await.expect("tick");
    let refused = table.deliver(&mut run, 0, refusal_of(&table, &first)).await;
    assert!(matches!(refused, Err(RingRunError::Refused(_))));
    assert_eq!(run.owed_status(), "owed");

    // A new claim goes out after a while. The instance pays the first.
    let mut run = restarted(run);
    let second = run.tick(node, NOW + 61).await.expect("tick");
    let first = claimed_invoice(&first, &ring);
    assert_ne!(claimed_invoice(&second, &ring), first);
    table
        .house
        .pay_invoice(&first, 0, 0)
        .await
        .expect("the payout");
    let mut run = restarted(run);
    assert!(run.tick(node, NOW + 90).await.expect("tick").is_empty());
    assert_eq!(run.owed_status(), "paid");
    assert_eq!(run.claim().expect("a claim").invoice, first);
    assert!(run.ended());
}

/// The instance pays a bond once, so the claims refused before the one it paid are over. An older
/// agent does not know them, and reads the run again without them.
#[tokio::test]
async fn a_paid_claim_ends_the_claims_that_were_set_aside() {
    let table = Table::bonded(2);
    let (mut run, ring) = owed_run(&table).await;
    let node = &table.members[0].node;
    let first = run.tick(node, NOW).await.expect("tick");
    let _ = table.deliver(&mut run, 0, refusal_of(&table, &first)).await;
    let second = run.tick(node, NOW + 61).await.expect("tick");
    assert!(run.to_json().expect("json").contains("set_aside_claims"));
    let payout = claimed_invoice(&second, &ring);
    let paid = table.house.pay_invoice(&payout, 0, 0).await;
    paid.expect("the payout");
    assert!(run.tick(node, NOW + 90).await.expect("tick").is_empty());
    assert_eq!(run.owed_status(), "paid");
    assert!(!run.to_json().expect("json").contains("set_aside_claims"));
}

/// Our node may give no answer about one old invoice. That one stays watched, and the claims after
/// it go on.
#[tokio::test]
async fn a_refused_claim_the_node_gives_no_answer_about_does_not_hold_up_the_others() {
    for refused_again in [false, true] {
        let table = Table::bonded(2);
        let (mut run, ring) = owed_run(&table).await;
        let node = &table.members[0].node;
        let first = run.tick(node, NOW).await.expect("tick");
        let _ = table.deliver(&mut run, 0, refusal_of(&table, &first)).await;
        let lost = claimed_invoice(&first, &ring);
        {
            let mut world = table.world.lock().expect("world");
            world.unanswered_invoices.insert(lost.clone());
        }

        let second = run.tick(node, NOW + 61).await.expect("the next claim");
        let payout = claimed_invoice(&second, &ring);
        if refused_again {
            let _ = table
                .deliver(&mut run, 0, refusal_of(&table, &second))
                .await;
        }
        // While the second is out there is nothing to send, and the owner hears that the node gave
        // no answer. Once it is refused, a third goes out.
        let look = run.tick(node, NOW + 70).await;
        if refused_again {
            let third = look.expect("the third claim");
            let invoice = claimed_invoice(&third, &ring);
            assert!(invoice != lost && invoice != payout);
            let request_id = |claim: &[Message]| claim[0].get_inner_message_kind().request_id;
            assert!(request_id(&third).is_some());
            assert_ne!(request_id(&third), request_id(&first));
            assert_ne!(request_id(&third), request_id(&second));
        } else {
            assert!(look.is_err());
        }
        assert!(run.to_json().expect("json").contains(&lost));

        let paid = table.house.pay_invoice(&payout, 0, 0).await;
        paid.expect("the payout");
        assert!(run.tick(node, NOW + 90).await.expect("tick").is_empty());
        assert_eq!(run.owed_status(), "paid");
        assert!(run.ended());
    }
}

/// A look that ends with an error may have learned something first, here that the current claim
/// expired: that is stored, so a restart does not begin again before it.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_ring_learned_before_its_node_failed_is_stored() {
    use crate::lease::link::Link;
    use crate::ring::link::step;
    use crate::ring::store::RingStore;
    use nostr_sdk::local_relay::MockRelay;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-learned-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::bonded(2);
    let (mut run, ring) = owed_run(&table).await;
    let member = &table.members[0];
    let first = run.tick(&member.node, NOW).await.expect("tick");
    let _ = table.deliver(&mut run, 0, refusal_of(&table, &first)).await;
    let second = run.tick(&member.node, NOW + 61).await.expect("tick");
    let second = claimed_invoice(&second, &ring);
    assert_eq!(run.claim().expect("a claim").invoice, second);
    // The outcome is out already: sending it would store the run as well.
    run.set_outcome_sent();
    store.save(&run).expect("save");

    let relay = MockRelay::run().await.expect("relay");
    let mut link = Link::connect(
        &[relay.url().await.to_string()],
        member.identity.clone(),
        member.trade.clone(),
        table.instance.public_key(),
        0,
        0,
    )
    .await
    .expect("link");
    {
        let mut world = table.world.lock().expect("world");
        let lost = claimed_invoice(&first, &ring);
        world.unanswered_invoices.insert(lost);
        world.clock = Some(NOW + 4_000);
    }
    // Where it cannot be stored either, the run stops, and both reasons are told.
    let gone = dir.join("gone");
    let nowhere = RingStore::open(&gone).expect("store");
    std::fs::remove_dir_all(&gone).expect("remove");
    let mut lost = RingRun::from_json(&run.to_json().expect("json")).expect("a stored run");
    let stopped = step(&mut lost, &mut link, &member.node, &nowhere, NOW + 4_000).await;
    let why = stopped.expect_err("not saved").to_string();
    assert!(why.contains("the node does not answer"), "{why}");
    assert!(why.contains("No such file"), "{why}");

    let report = step(&mut run, &mut link, &member.node, &store, NOW + 4_000).await;
    let problems = report.expect("step").problems;
    assert_eq!(problems.len(), 1, "{problems:?}");
    let stored = store.load().expect("load").runs.remove(0);
    assert!(
        stored.claim().is_none(),
        "the expired claim is still stored"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_member_claims_no_more_than_it_can_watch_and_waits_for_the_last_to_expire() {
    let table = Table::bonded(2);
    let (mut run, ring) = owed_run(&table).await;
    let node = &table.members[0].node;
    let set_clock = |at| table.world.lock().expect("world").clock = Some(at);
    set_clock(NOW);
    // Eight claims refused one after another: each is set aside, and a new one goes out.
    for i in 0..8 {
        let claim = run.tick(node, NOW + 61 * i).await.expect("tick");
        claimed_invoice(&claim, &ring);
        let _ = table.deliver(&mut run, 0, refusal_of(&table, &claim)).await;
    }
    // Each may still be paid, so there is no ninth until they expire.
    assert!(run.tick(node, NOW + 3_500).await.expect("tick").is_empty());
    assert_eq!(run.owed_status(), "owed");
    let end = NOW + BOND_CLAIM_WINDOW_SECS;
    set_clock(end - 60);
    let claim = run.tick(node, end - 60).await.expect("tick");
    claimed_invoice(&claim, &ring);

    // This one is refused too. The time to claim passes while it may still be paid: the run waits
    // for it, and makes no other.
    let _ = table.deliver(&mut run, 0, refusal_of(&table, &claim)).await;
    assert!(run.tick(node, end + 60).await.expect("tick").is_empty());
    assert!(!run.ended());
    set_clock(end + 3_600);
    assert!(run.tick(node, end + 3_600).await.expect("tick").is_empty());
    assert_eq!(run.owed_status(), "-");
    assert!(run.ended());
}

#[tokio::test]
async fn a_bond_that_is_never_paid_out_stops_being_claimed_after_the_claim_window() {
    // Also on a node that deletes old invoices: no claim is watched for good.
    for forgets_old_invoices in [false, true] {
        let table = Table::bonded(2);
        let (mut run, ring) = owed_run(&table).await;
        table.world.lock().expect("world").forgets_old_invoices = forgets_old_invoices;
        let node = &table.members[0].node;
        let out = run.tick(node, NOW).await.expect("tick");
        claimed_invoice(&out, &ring);
        // The claim expires; past the window no new one is made and the run ends.
        let end = NOW + BOND_CLAIM_WINDOW_SECS;
        table.world.lock().expect("world").clock = Some(end);
        assert!(run.tick(node, end).await.expect("tick").is_empty());
        assert!(run.tick(node, end).await.expect("tick").is_empty());
        assert_eq!(run.owed_status(), "-");
        assert!(run.ended());
    }

    // A closing report that takes a bond in a ring without bonds is refused.
    let plain = Table::new(2);
    let (mut runs, ring) = plain.opened(&[0, 1]).await;
    let closed = RingIncoming::Closed {
        order_id: plain.order_id,
        closed: RingClosed {
            ring_id: ring.id(),
            verified: vec![0],
            slashed: vec![1],
        },
    };
    let refused = plain.deliver(&mut runs[0], 0, closed).await;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(runs[0].state(), RingState::Open);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_no_relay_took_is_kept_and_sent_by_a_later_step() {
    use std::time::Duration;

    use mostro_core::prelude::unwrap_message_nip44;
    use nostr_sdk::local_relay::MockRelay;
    use nostr_sdk::prelude::{Client, Filter, Kind};

    use crate::lease::link::Link;
    use crate::relay::connected;
    use crate::ring::link::{launch, step};
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-owed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(2);
    let member = &table.members[0];
    let instance = table.instance.public_key();
    let (mut run, first) = RingRun::create(instance, table.offer(2), 1, 7, 2, None);

    // A link whose connection has no relay: nothing it sends is taken.
    let mut dead = Link::shared(
        Client::default(),
        member.identity.clone(),
        member.trade.clone(),
        instance,
        0,
    )
    .with_repeats(Repeats::Answered);
    let report = launch(&mut run, &first, &dead, &store, NOW)
        .await
        .expect("launch");
    assert_eq!(report.sent, 0);
    assert_eq!(run.unsent().len(), 1);
    // What is owed is on disk: it survives a restart.
    assert_eq!(store.load().expect("load").runs[0].unsent().len(), 1);
    // Still no relay: still owed, and owed once.
    let report = step(&mut run, &mut dead, &member.node, &store, NOW)
        .await
        .expect("step");
    assert_eq!(report.sent, 0);
    assert_eq!(run.unsent().len(), 1);

    // With a relay, the next step sends it before anything else.
    let relay = MockRelay::run().await.expect("relay");
    let relays = vec![relay.url().await.to_string()];
    let mut live = Link::connect(
        &relays,
        member.identity.clone(),
        member.trade.clone(),
        instance,
        0,
        0,
    )
    .await
    .expect("link")
    .with_repeats(Repeats::Answered);
    let report = step(&mut run, &mut live, &member.node, &store, NOW)
        .await
        .expect("step");
    assert_eq!(report.sent, 1);
    assert!(run.unsent().is_empty());
    assert!(store.load().expect("load").runs[0].unsent().is_empty());
    // A step with nothing owed sends nothing more.
    let report = step(&mut run, &mut live, &member.node, &store, NOW)
        .await
        .expect("step");
    assert_eq!(report.sent, 0);

    // The instance finds the offer, once.
    let client = connected(&relays).await.expect("connect");
    let events = client
        .fetch_events(
            Filter::new()
                .kind(Kind::PrivateDirectMessage)
                .pubkey(instance),
        )
        .timeout(Duration::from_secs(5))
        .await
        .expect("fetch");
    assert_eq!(events.len(), 1);
    let opened = unwrap_message_nip44(events.first().expect("one event"), &table.instance)
        .expect("unwrap")
        .expect("for the instance");
    assert_eq!(
        opened.message.get_inner_message_kind().action,
        Action::RingOffer
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The JSON of each message, to compare what a run sends again with what it sent.
fn as_json(messages: &[Message]) -> Vec<String> {
    messages
        .iter()
        .map(|m| m.as_json().expect("json"))
        .collect()
}

/// Checks that `messages` is one commit to `ring`, signed by `identity`. Not the same bytes as the
/// commit before it: each is signed anew.
fn assert_one_commit(messages: &[Message], ring: &Ring, identity: &Keys) {
    let [commit] = messages else {
        panic!("expected the commit, got {messages:?}");
    };
    let Some(Payload::Ring(RingPayload::Commit(commit))) = &commit.get_inner_message_kind().payload
    else {
        panic!("not a commit");
    };
    commit
        .verify(ring, &identity.public_key())
        .expect("the commit verifies");
}

/// A commit goes out again after a growing wait until the ring opens: a relay took it, but an
/// instance that was down then never reads it (#74). Also after a bond invoice, which shows that
/// the instance has the commit: a repeat is answered with what we missed since.
#[tokio::test]
async fn a_commit_is_sent_again_until_the_instance_shows_it_has_it() {
    const FIRST: u64 = RING_SEND_AGAIN_FIRST_SECS;
    let table = Table::new(3);
    let (mut runs, ring) = table.committed(&[0, 1, 2]).await;
    let identity = &table.members[0].identity;
    let mut run = runs.remove(0);
    // A run stored before repeats has no record: once, at once.
    assert!(run.send_again_due(NOW, Repeats::Answered));
    let first = run
        .repeats(identity, NOW, Repeats::Answered)
        .expect("repeats");
    run.note_sent(NOW, &first, false);
    assert!(!run.send_again_due(NOW + FIRST - 1, Repeats::Answered));
    assert!(run.send_again_due(NOW + FIRST, Repeats::Answered));
    let again = run
        .repeats(identity, NOW + FIRST, Repeats::Answered)
        .expect("repeats");
    assert_one_commit(&again, &ring, identity);
    run.note_sent(NOW + FIRST, &again, true);
    // The wait doubles, and the record survives a restart.
    let run = restarted(run);
    assert!(!run.send_again_due(NOW + 3 * FIRST - 1, Repeats::Answered));
    assert!(run.send_again_due(NOW + 3 * FIRST, Repeats::Answered));

    // In a bonded ring it goes on after the bond invoice, with the bond paid too: `ring-open`, or
    // the cancel of a ring whose bonds were not all paid, can be lost as well.
    let table = Table::bonded(3);
    let (mut runs, ring) = table.committed(&[0, 1, 2]).await;
    let mut run = runs.remove(0);
    let identity = &table.members[0].identity;
    let first = run
        .repeats(identity, NOW, Repeats::Answered)
        .expect("repeats");
    run.note_sent(NOW, &first, false);
    assert_eq!(
        run.repeats(identity, NOW + FIRST, Repeats::Answered)
            .expect("repeats")
            .len(),
        1
    );
    let invoice = table.bond_invoice(&ring, &table.house, BOND, 300, 5).await;
    table.deliver(&mut run, 0, invoice).await.expect("invoice");
    run.tick(&table.members[0].node, NOW).await.expect("pays");
    assert_eq!(run.bond_status(), "sent");
    assert!(!run.send_again_due(NOW + FIRST - 1, Repeats::Answered));
    let again = run
        .repeats(identity, NOW + FIRST, Repeats::Answered)
        .expect("repeats");
    assert_one_commit(&again, &ring, identity);
    // Once the ring is open there is nothing to ask for.
    table
        .deliver(&mut run, 0, table.opens(&[0, 1, 2], &ring))
        .await
        .expect("open");
    assert!(!run.send_again_due(NOW + 9 * FIRST, Repeats::Answered));
}

/// While the ring is open, our channel report goes out again until the next member's
/// verification comes back, and our own verification goes out again until the ring closes; none
/// of it once the window has ended, when the instance refuses both (#74).
#[tokio::test]
async fn edge_reports_are_sent_again_until_answered_and_never_past_the_window() {
    const FIRST: u64 = RING_SEND_AGAIN_FIRST_SECS;
    let table = Table::new(3);
    let order = [0, 1, 2];
    let (mut runs, ring) = table.opened(&order).await;
    let identity = &table.members[0].identity;
    // Nothing to send again before our channel is opened.
    assert!(!runs[0].send_again_due(NOW + FIRST, Repeats::Answered));

    let mut reports = Vec::new();
    for (i, run) in runs.iter_mut().enumerate() {
        let out = run
            .tick(&table.members[i].node, NOW + 10)
            .await
            .expect("tick");
        assert_eq!(out.len(), 1, "one channel report");
        reports.push(out[0].clone());
    }
    let mut run = runs.remove(0);
    run.note_sent(NOW + 10, &reports[..1], false);
    assert!(!run.send_again_due(NOW + 10 + FIRST - 1, Repeats::Answered));
    assert!(run.send_again_due(NOW + 10 + FIRST, Repeats::Answered));
    assert_eq!(
        as_json(
            &run.repeats(identity, NOW + 10 + FIRST, Repeats::Answered)
                .expect("repeats")
        ),
        as_json(&reports[..1])
    );

    // Member 2 opens to us (order 0, 1, 2 closes back to 0); once confirmed we verify it.
    let incoming = Table::relayed(&reports[2]);
    table
        .deliver(&mut run, 0, incoming)
        .await
        .expect("report to us");
    table.confirm_all();
    let out = run
        .tick(&table.members[0].node, NOW + 40)
        .await
        .expect("tick");
    let [verification] = out.as_slice() else {
        panic!("expected our verification, got {out:?}");
    };
    // A new message records only its own time: our verification's first send does not put off
    // the report, which the instance may still not have (CodeRabbit on #89).
    run.note_sent(NOW + 40, std::slice::from_ref(verification), false);
    assert_eq!(
        as_json(
            &run.repeats(identity, NOW + 10 + FIRST, Repeats::Answered)
                .expect("repeats")
        ),
        as_json(&reports[..1])
    );
    let at = NOW + 40 + FIRST;
    assert!(run.send_again_due(at, Repeats::Answered));
    let both = run
        .repeats(identity, at, Repeats::Answered)
        .expect("repeats");
    assert_eq!(
        as_json(&both),
        as_json(&[reports[0].clone(), verification.clone()])
    );
    // A relay took our report and refused our verification: the verification stays due at each
    // step until a relay takes it, and the report goes again at its own doubled wait, though the
    // verification is still refused then. Kept across a restart.
    run.note_sent(at, &both[..1], true);
    let mut run = restarted(run);
    for now in [at + 1, at + 2] {
        assert_eq!(
            as_json(
                &run.repeats(identity, now, Repeats::Answered)
                    .expect("repeats")
            ),
            as_json(std::slice::from_ref(verification))
        );
    }
    assert_eq!(
        as_json(
            &run.repeats(identity, at + 2 * FIRST, Repeats::Answered)
                .expect("repeats")
        ),
        as_json(&both),
        "the report again at its own time"
    );
    // The verification went at the third step: each waits its own time from then on.
    run.note_sent(at + 3, &both[1..], true);
    assert!(!run.send_again_due(at + 4, Repeats::Answered));
    assert_eq!(
        as_json(
            &run.repeats(identity, at + 2 * FIRST, Repeats::Answered)
                .expect("repeats")
        ),
        as_json(&reports[..1])
    );
    let later = at + 3 + 2 * FIRST;
    assert_eq!(
        as_json(
            &run.repeats(identity, later, Repeats::Answered)
                .expect("repeats")
        ),
        as_json(&both)
    );
    let mut run = restarted(run);

    // Member 1 verifies our channel: our report is answered.
    let RingIncoming::EdgeOpened { edge, .. } = Table::relayed(&reports[0]) else {
        panic!("not a channel report");
    };
    let verified = RingIncoming::EdgeVerified {
        order_id: table.order_id,
        edge,
    };
    table
        .deliver(&mut run, 0, verified)
        .await
        .expect("verified");
    assert_eq!(
        as_json(
            &run.repeats(identity, later, Repeats::Answered)
                .expect("repeats")
        ),
        as_json(std::slice::from_ref(verification))
    );
    // Past the window the instance refuses edge reports: none goes out again, and a step has
    // nothing to do for them.
    assert!(!run.send_again_due(ring.window_ends_at(), Repeats::Answered));
    assert!(
        run.repeats(identity, ring.window_ends_at(), Repeats::Answered)
            .expect("repeats")
            .is_empty()
    );

    // A closed ring sends nothing again.
    let closed = RingIncoming::Closed {
        order_id: table.order_id,
        closed: RingClosed {
            ring_id: ring.id(),
            verified: vec![0, 1, 2],
            slashed: vec![],
        },
    };
    table.deliver(&mut run, 0, closed).await.expect("closed");
    assert!(!run.send_again_due(at + 10 * FIRST, Repeats::Answered));
    assert!(
        run.repeats(identity, at, Repeats::Answered)
            .expect("repeats")
            .is_empty()
    );
}

/// A step sends the state's message again after the wait although a relay took it the first
/// time, and not before (#74).
#[tokio::test(flavor = "multi_thread")]
async fn a_step_sends_a_commit_again_that_a_relay_took_after_the_wait() {
    use std::time::Duration;

    use mostro_core::prelude::unwrap_message_nip44;
    use nostr_sdk::local_relay::MockRelay;
    use nostr_sdk::prelude::{Filter, Kind};

    use crate::lease::link::Link;
    use crate::relay::connected;
    use crate::ring::link::step;
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-again-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(3);
    let (mut runs, _ring) = table.committed(&[0, 1, 2]).await;
    let mut run = runs.remove(0);
    store.save(&run).expect("save");
    let member = &table.members[0];
    let instance = table.instance.public_key();
    let relay = MockRelay::run().await.expect("relay");
    let relays = vec![relay.url().await.to_string()];
    let mut link = Link::connect(
        &relays,
        member.identity.clone(),
        member.trade.clone(),
        instance,
        0,
        0,
    )
    .await
    .expect("link")
    .with_repeats(Repeats::Answered);

    let mut sent = Vec::new();
    for now in [
        NOW,
        NOW + 1,
        NOW + RING_SEND_AGAIN_FIRST_SECS,
        NOW + RING_SEND_AGAIN_FIRST_SECS + 1,
    ] {
        let report = step(&mut run, &mut link, &member.node, &store, now)
            .await
            .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        sent.push(report.sent);
    }
    // A run stored before repeats has no record: once at once, then after the wait.
    assert_eq!(sent, vec![1, 0, 1, 0]);
    assert!(
        store.load().expect("load").runs[0]
            .send_again_due(NOW + 3 * RING_SEND_AGAIN_FIRST_SECS, Repeats::Answered)
    );

    let client = connected(&relays).await.expect("connect");
    let events = client
        .fetch_events(
            Filter::new()
                .kind(Kind::PrivateDirectMessage)
                .pubkey(instance),
        )
        .timeout(Duration::from_secs(5))
        .await
        .expect("fetch");
    assert_eq!(events.len(), 2);
    for event in events.iter() {
        let opened = unwrap_message_nip44(event, &table.instance)
            .expect("unwrap")
            .expect("for the instance");
        assert_eq!(
            opened.message.get_inner_message_kind().action,
            Action::RingCommit
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A relay that limits bursts takes our channel report and refuses the verification behind it.
/// The verification goes at the next step on its own; the report is not sent again before the
/// next repeat's wait (#89 review). Sending the whole repeat again at every step would meet the
/// same limit each time, and the verification would never go.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_sends_again_only_what_a_relay_refused_of_a_repeat() {
    use std::future::Future;
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use nostr_sdk::local_relay::{LocalRelay, WritePolicy, WritePolicyResult};
    use nostr_sdk::prelude::{Event, MachineReadablePrefix};

    use crate::lease::link::Link;
    use crate::ring::link::step;
    use crate::ring::store::RingStore;

    /// Refuses every second event it is sent.
    #[derive(Debug, Default)]
    struct EverySecondRefused(AtomicUsize);
    impl WritePolicy for EverySecondRefused {
        fn admit_event<'a>(
            &'a self,
            _event: &'a Event,
            _addr: &'a SocketAddr,
        ) -> Pin<Box<dyn Future<Output = WritePolicyResult> + Send + 'a>> {
            let refused = self.0.fetch_add(1, Ordering::SeqCst) % 2 == 1;
            Box::pin(async move {
                if refused {
                    WritePolicyResult::reject(MachineReadablePrefix::RateLimited, "slow down")
                } else {
                    WritePolicyResult::Accept
                }
            })
        }
    }

    const FIRST: u64 = RING_SEND_AGAIN_FIRST_SECS;
    let dir = std::env::temp_dir().join(format!("bipnip-ring-rest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let mut reports = Vec::new();
    for (i, run) in runs.iter_mut().enumerate() {
        let out = run
            .tick(&table.members[i].node, NOW + 10)
            .await
            .expect("tick");
        reports.push(out[0].clone());
    }
    let mut run = runs.remove(0);
    table
        .deliver(&mut run, 0, Table::relayed(&reports[2]))
        .await
        .expect("report to us");
    table.confirm_all();
    let out = run
        .tick(&table.members[0].node, NOW + 40)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1, "our verification");
    run.note_sent(NOW + 40, &[reports[0].clone(), out[0].clone()], false);
    store.save(&run).expect("save");

    let relay = LocalRelay::builder()
        .write_policy(EverySecondRefused::default())
        .build();
    relay.run().await.expect("relay");
    let relays = vec![relay.url().await.to_string()];
    let member = &table.members[0];
    let mut link = Link::connect(
        &relays,
        member.identity.clone(),
        member.trade.clone(),
        table.instance.public_key(),
        0,
        0,
    )
    .await
    .expect("link")
    .with_repeats(Repeats::Answered);
    let at = NOW + 40 + FIRST;
    let mut steps = Vec::new();
    for now in [at, at + 1, at + 2, at + 3] {
        let report = step(&mut run, &mut link, &member.node, &store, now)
            .await
            .expect("step");
        steps.push((report.sent, report.problems.len()));
    }
    // The report went and the verification was refused; then the verification alone.
    assert_eq!(steps, vec![(1, 1), (1, 0), (0, 0), (0, 0)]);
    let stored = &store.load().expect("load").runs[0];
    assert!(!stored.send_again_due(at + 2 * FIRST - 1, Repeats::Answered));
    assert!(stored.send_again_due(at + 2 * FIRST, Repeats::Answered));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_finished_ring_run_is_put_away_once_it_is_old() {
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-done-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(2);
    let mut runs = table.seated().await;
    // The creator withdraws the ring while it fills; the other member still holds its slot.
    runs[0].cancel(9, NOW).expect("cancel");
    for run in &runs {
        store.save(run).expect("save");
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    assert!(store.put_away_finished(60, now).expect("pass").is_empty());
    let moved = store.put_away_finished(60, now + 61).expect("pass");
    let name = format!("ring-{}", runs[0].store_key());
    assert_eq!(moved, vec![name.clone()]);
    let loaded = store.load().expect("load");
    assert!(loaded.problems.is_empty(), "{:?}", loaded.problems);
    assert_eq!(loaded.runs.len(), 1);
    assert!(!loaded.runs[0].finished());
    assert!(dir.join("done").join(format!("{name}.json")).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_member_whose_channel_never_turns_active_has_its_node_reconnect() {
    // As for a lease's buyer (#92): the channel opened to us is confirmed, but the two nodes
    // stopped setting it up. After a wait our node reconnects to the previous member's.
    use crate::stall::STALL_WAIT_SECS;

    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let mut reports = Vec::new();
    for (i, run) in runs.iter_mut().enumerate() {
        let out = run
            .tick(&table.members[i].node, NOW + 10)
            .await
            .expect("tick");
        reports.push(out[0].clone());
    }
    let mut run = runs.remove(0);
    table
        .deliver(&mut run, 0, Table::relayed(&reports[2]))
        .await
        .expect("report to us");
    table.confirm_all();
    for c in table.world.lock().expect("world").channels.iter_mut() {
        c.stalled = true;
    }
    let node = &table.members[0].node;
    let reconnects = || table.world.lock().expect("world").reconnects;
    let at = NOW + 40;
    for now in [at, at + STALL_WAIT_SECS - 1] {
        assert!(run.tick(node, now).await.expect("tick").is_empty());
        assert_eq!(run.waiting_on(), Some("it is not active yet"));
    }
    assert_eq!(reconnects(), 0, "not before the wait");
    assert!(
        run.tick(node, at + STALL_WAIT_SECS)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(reconnects(), 1);
    let out = run
        .tick(node, at + STALL_WAIT_SECS + 1)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1, "our verification");
    assert_eq!(run.waiting_on(), None);
}

#[tokio::test]
async fn a_member_dials_the_next_while_the_channel_it_opened_is_not_active() {
    // As a lease's seller does (#92): the next member's node may drop the connection and know no
    // address to dial back, so the member that opened the channel dials the next member's roster
    // address while the channel is confirmed but not active, until the next member verified it.
    use crate::stall::DIAL_GAP_SECS;

    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let mut run = runs.remove(0);
    let node = &table.members[0].node;
    assert_eq!(
        run.tick(node, NOW + 10).await.expect("tick").len(),
        1,
        "our report"
    );
    table.confirm_all();
    let dials = || table.world.lock().expect("world").dials.clone();
    let before = dials().len();

    assert!(run.tick(node, NOW + 20).await.expect("tick").is_empty());
    assert_eq!(dials().len(), before, "active: nothing to dial");
    for c in table.world.lock().expect("world").channels.iter_mut() {
        c.stalled = true;
    }
    for (now, expected) in [
        (NOW + 30, 1),
        (NOW + 29 + DIAL_GAP_SECS, 1),
        (NOW + 30 + DIAL_GAP_SECS, 2),
    ] {
        run.tick(node, now).await.expect("tick");
        assert_eq!(dials().len() - before, expected, "at {now}");
    }
    // The member our channel goes to: the one our node opened it to.
    let next = {
        let w = table.world.lock().expect("world");
        let ours = w
            .channels
            .iter()
            .find(|c| c.opener == node.id())
            .expect("our channel");
        ours.peer.clone()
    };
    assert!(
        dials()[before..]
            .iter()
            .all(|(peer, address)| *peer == next && address == "203.0.113.7:9735"),
        "{:?}",
        dials()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ring_launch_stands_when_the_save_after_its_send_fails() {
    // As for leases (#90): once the offer was handed to the relays, the run stays with the
    // daemon although the save after the send failed. It knows what went out, or what it still
    // owes (#93).
    use std::future::Future;
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::pin::Pin;

    use nostr_sdk::local_relay::{LocalRelay, WritePolicy, WritePolicyResult};
    use nostr_sdk::prelude::{Event, MachineReadablePrefix};

    use crate::lease::link::Link;
    use crate::ring::link::launch;
    use crate::ring::store::RingStore;

    /// Removes the store as the first message arrives, then takes the message or refuses it.
    #[derive(Debug)]
    struct StoreGone {
        store: PathBuf,
        refuse: bool,
    }
    impl WritePolicy for StoreGone {
        fn admit_event<'a>(
            &'a self,
            _event: &'a Event,
            _addr: &'a SocketAddr,
        ) -> Pin<Box<dyn Future<Output = WritePolicyResult> + Send + 'a>> {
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

    /// Removes the store directory when the test ends, passed or failed.
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let table = Table::new(2);
    let member = &table.members[0];
    let instance = table.instance.public_key();
    // Taken: sent, and the failed save is a problem. Refused: also not sent, so still owed.
    for (refuse, sent, problems, owed) in [(false, 1, 1, 0), (true, 0, 2, 1)] {
        let dir = std::env::temp_dir().join(format!(
            "bipnip-ring-launch-unsaved-{refuse}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let _cleanup = Cleanup(dir.clone());
        let store = RingStore::open(&dir).expect("store");
        let relay = LocalRelay::builder()
            .write_policy(StoreGone {
                store: dir.clone(),
                refuse,
            })
            .build();
        relay.run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let link = Link::connect(
            &relays,
            member.identity.clone(),
            member.trade.clone(),
            instance,
            0,
            0,
        )
        .await
        .expect("link")
        .with_repeats(Repeats::Answered);
        let (mut run, first) = RingRun::create(instance, table.offer(2), 1, 7, 2, None);
        let report = launch(&mut run, &first, &link, &store, NOW)
            .await
            .expect("the first save held: the launch stands");
        assert_eq!(
            (report.sent, report.problems.len()),
            (sent, problems),
            "refused={refuse}: {:?}",
            report.problems
        );
        assert_eq!(run.unsent().len(), owed, "refused={refuse}");
    }
}

/// A ring offer or a slot take that reached a relay while the instance was down is never read,
/// and nothing answers it (#108). The run ends `Canceled` an hour past the ring's expiry: ours
/// when we created the ring, the order's when we joined. A run the instance answered is left
/// to the instance.
#[tokio::test]
async fn an_unanswered_offer_or_take_ends_an_hour_past_the_rings_expiry() {
    let table = Table::new(2);
    let instance = table.instance.public_key();
    let expires_at = NOW + 86_400;
    let given_up_at = expires_at + RING_ANSWER_GRACE_SECS;

    let (mut creator, _) = RingRun::create(instance, table.offer(2), 1, 7, 2, None);
    assert!(!creator.expire_unanswered(given_up_at - 1));
    assert_eq!(creator.state(), RingState::Offering);
    let mut creator = restarted(creator);
    assert!(creator.expire_unanswered(given_up_at));
    assert_eq!(creator.state(), RingState::Canceled);
    assert!(creator.finished());
    assert!(!creator.outcome_owed());
    // Once over, it is not ended again.
    assert!(!creator.expire_unanswered(given_up_at + 1));

    let request = JoinRequest {
        order_id: table.order_id,
        request_id: 5,
        trade_index: 8,
        terms: table.terms(),
        slots: 2,
        seat: table.members[1].seat(),
        feerate_sat_vb: 2,
        instance_node: None,
        expires_at,
    };
    let (joiner, _) = RingRun::join(instance, request);
    // The order's expiry is kept with the run.
    let mut joiner = restarted(joiner);
    assert!(!joiner.expire_unanswered(given_up_at - 1));
    assert_eq!(joiner.state(), RingState::Joining);
    assert!(joiner.expire_unanswered(given_up_at));
    assert_eq!(joiner.state(), RingState::Canceled);
    assert!(joiner.finished());

    // A joiner stored before the expiry was kept still loads, and waits for the instance.
    let (old, _) = RingRun::join(
        instance,
        JoinRequest {
            order_id: table.order_id,
            request_id: 6,
            trade_index: 9,
            terms: table.terms(),
            slots: 2,
            seat: table.members[1].seat(),
            feerate_sat_vb: 2,
            instance_node: None,
            expires_at,
        },
    );
    let mut record: serde_json::Value =
        serde_json::from_str(&old.to_json().expect("json")).expect("record");
    assert!(
        record
            .as_object_mut()
            .expect("an object")
            .remove("order_expires_at")
            .is_some(),
        "a joiner's record names the order's expiry"
    );
    let mut old = RingRun::from_json(&record.to_string()).expect("an older record loads");
    assert!(!old.expire_unanswered(u64::MAX));
    assert_eq!(old.state(), RingState::Joining);

    // A creator's record keeps the expiry in its offer only: it is written as before.
    let (fresh, _) = RingRun::create(instance, table.offer(2), 2, 10, 2, None);
    let record: serde_json::Value =
        serde_json::from_str(&fresh.to_json().expect("json")).expect("record");
    assert!(record.get("order_expires_at").is_none(), "{record}");

    // Runs the instance answered wait for it for as long as the order can still become a ring:
    // one that filled at the last moment, for its whole window, and a day more.
    let given_up_at = expires_at + table.window_secs + RING_ENDING_GRACE_SECS;
    for mut run in table.seated().await {
        assert!(!run.expire_unanswered(given_up_at - 1));
        assert_eq!(run.state(), RingState::Seated);
        assert!(run.expire_unanswered(given_up_at));
        assert_eq!(run.state(), RingState::Canceled);
        assert!(run.finished());
    }
}

/// The expiry of an unanswered offer is applied only on a step whose relay fetch worked, and
/// after the messages it brought: an answer sent in time that reaches us late still counts, and
/// a round that could not read the relays cannot tell an answer from none (#108, as #83).
#[tokio::test]
async fn a_step_ends_an_unanswered_offer_only_after_a_fetch_that_worked() {
    use nostr_sdk::prelude::Client;

    use crate::lease::link::Link;
    use crate::ring::link::step;
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-unanswered-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(2);
    let member = &table.members[0];
    let instance = table.instance.public_key();
    let offer = table.offer(2);
    let given_up_at = offer.expires_at + RING_ANSWER_GRACE_SECS;
    let link = || {
        Link::shared(
            Client::default(),
            member.identity.clone(),
            member.trade.clone(),
            instance,
            0,
        )
        .with_repeats(Repeats::Answered)
    };

    let (mut run, _) = RingRun::create(instance, offer.clone(), 1, 7, 2, None);
    store.save(&run).expect("save");
    // A round that could not read the relays ends nothing.
    let mut failed = link();
    failed.deliver_failed("the relays could not be read this round".into());
    let report = step(&mut run, &mut failed, &member.node, &store, given_up_at)
        .await
        .expect("step");
    assert_eq!(report.problems.len(), 1, "{:?}", report.problems);
    assert_eq!(run.state(), RingState::Offering);
    // A round that read them, before the hour is over, ends nothing either.
    let mut read = link();
    read.deliver(Vec::new(), true);
    step(&mut run, &mut read, &member.node, &store, given_up_at - 1)
        .await
        .expect("step");
    assert_eq!(run.state(), RingState::Offering);
    // After it, the run ends, and is stored ended.
    step(&mut run, &mut read, &member.node, &store, given_up_at)
        .await
        .expect("step");
    assert_eq!(run.state(), RingState::Canceled);
    assert_eq!(
        store.load().expect("load").runs[0].state(),
        RingState::Canceled
    );

    // The instance's answer, sent in time, reaching us in the round that would end the run:
    // the answer is applied first.
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let (mut run, _) = RingRun::create(instance, offer.clone(), 1, 7, 2, None);
    store.save(&run).expect("save");
    let echo = Message::new_order(
        Some(table.order_id),
        Some(1),
        None,
        Action::RingOffer,
        Some(Payload::Ring(RingPayload::Offer(offer))),
    );
    let event =
        lease_wire::seal_for_peer(&echo, &table.instance, member.trade.public_key()).expect("seal");
    let mut late = link();
    late.deliver(vec![event], true);
    let report = step(&mut run, &mut late, &member.node, &store, given_up_at)
        .await
        .expect("step");
    assert_eq!(report.handled, 1, "{:?}", report.problems);
    assert_eq!(run.state(), RingState::Seated);
    assert_eq!(run.order_id(), Some(table.order_id));
    let _ = std::fs::remove_dir_all(&dir);
}

/// An offer or a slot take the instance has not answered goes out again after a growing wait,
/// as it was, under its first request id: one that reached a relay while the instance was down
/// is never read (#108). Only while the ring can still be taken: the instance answers a repeat
/// with what its first copy made, and refuses one once the ring ended. Once answered, it goes
/// on until the roster is in: the instance sends the roster from memory once, and sends it
/// again with its answer to a repeat. Not once the roster is in.
#[tokio::test]
async fn an_unanswered_offer_or_take_goes_out_again_while_the_ring_can_be_taken() {
    const FIRST: u64 = RING_SEND_AGAIN_FIRST_SECS;
    let table = Table::new(2);
    let instance = table.instance.public_key();

    // The creator's offer.
    let identity = &table.members[0].identity;
    let offer = table.offer(2);
    let expires_at = offer.expires_at;
    let (mut run, first) = RingRun::create(instance, offer.clone(), 1, 7, 2, None);
    run.note_sent(NOW, std::slice::from_ref(&first), false);
    assert!(!run.send_again_due(NOW + FIRST - 1, Repeats::Answered));
    assert!(run.send_again_due(NOW + FIRST, Repeats::Answered));
    let again = run
        .repeats(identity, NOW + FIRST, Repeats::Answered)
        .expect("repeats");
    assert_eq!(as_json(&again), as_json(std::slice::from_ref(&first)));
    run.note_sent(NOW + FIRST, &again, true);
    // The wait doubles, and the record survives a restart.
    let mut run = restarted(run);
    assert!(!run.send_again_due(NOW + 3 * FIRST - 1, Repeats::Answered));
    assert!(run.send_again_due(NOW + 3 * FIRST, Repeats::Answered));
    // Never from the ring's expiry on.
    assert!(!run.send_again_due(expires_at, Repeats::Answered));
    assert!(
        run.repeats(identity, expires_at, Repeats::Answered)
            .expect("repeats")
            .is_empty()
    );
    // Answered: nothing more.
    let echo = RingIncoming::Offered {
        order_id: table.order_id,
        request_id: Some(1),
        offer,
    };
    table.deliver(&mut run, 0, echo).await.expect("echo");
    assert_eq!(run.state(), RingState::Seated);
    // Seated, with no roster yet: the offer still goes out at its next wait, until the expiry.
    assert!(run.send_again_due(NOW + 3 * FIRST, Repeats::Answered));
    let again = run
        .repeats(identity, NOW + 3 * FIRST, Repeats::Answered)
        .expect("repeats");
    assert_eq!(as_json(&again), as_json(std::slice::from_ref(&first)));
    assert!(!run.send_again_due(expires_at, Repeats::Answered));
    // The roster is in: the run signs, and its offer is owed no more.
    let roster = RingIncoming::Roster {
        order_id: table.order_id,
        roster: table.roster(&[0, 1]),
    };
    let commit = table.deliver(&mut run, 0, roster).await.expect("roster");
    assert_eq!(run.state(), RingState::Committed);
    run.note_sent(NOW + 3 * FIRST, &commit, false);
    assert!(!run.send_again_due(NOW + 3 * FIRST, Repeats::Answered));
    assert!(
        run.repeats(identity, NOW + 3 * FIRST, Repeats::Answered)
            .expect("repeats")
            .is_empty()
    );

    // A joiner's take.
    let member = &table.members[1];
    let request = JoinRequest {
        order_id: table.order_id,
        request_id: 11,
        trade_index: 8,
        terms: table.terms(),
        slots: 2,
        seat: member.seat(),
        feerate_sat_vb: 2,
        instance_node: None,
        expires_at,
    };
    let (mut run, take) = RingRun::join(instance, request.clone());
    run.note_sent(NOW, std::slice::from_ref(&take), false);
    assert!(!run.send_again_due(NOW + FIRST - 1, Repeats::Answered));
    assert!(run.send_again_due(NOW + FIRST, Repeats::Answered));
    let again = run
        .repeats(&member.identity, NOW + FIRST, Repeats::Answered)
        .expect("repeats");
    assert_eq!(as_json(&again), as_json(std::slice::from_ref(&take)));
    run.note_sent(NOW + FIRST, &again, true);
    let mut run = restarted(run);
    assert!(run.send_again_due(NOW + 3 * FIRST, Repeats::Answered));
    assert!(!run.send_again_due(expires_at, Repeats::Answered));
    assert!(
        run.repeats(&member.identity, expires_at, Repeats::Answered)
            .expect("repeats")
            .is_empty()
    );
    // A seat is signed anew each time it is made: the instance echoes the one we sent.
    let ack = RingIncoming::SeatTaken {
        order_id: table.order_id,
        request_id: Some(11),
        seat: request.seat.clone(),
    };
    table.deliver(&mut run, 1, ack).await.expect("ack");
    assert_eq!(run.state(), RingState::Seated);
    assert!(run.send_again_due(NOW + 3 * FIRST, Repeats::Answered));
    let again = run
        .repeats(&member.identity, NOW + 3 * FIRST, Repeats::Answered)
        .expect("repeats");
    assert_eq!(as_json(&again), as_json(std::slice::from_ref(&take)));
    let roster = RingIncoming::Roster {
        order_id: table.order_id,
        roster: table.roster(&[0, 1]),
    };
    let commit = table.deliver(&mut run, 1, roster).await.expect("roster");
    assert_eq!(run.state(), RingState::Committed);
    run.note_sent(NOW + 3 * FIRST, &commit, false);
    assert!(!run.send_again_due(NOW + 3 * FIRST, Repeats::Answered));
    assert!(
        run.repeats(&member.identity, NOW + 3 * FIRST, Repeats::Answered)
            .expect("repeats")
            .is_empty()
    );

    // A joiner stored before the order's expiry was kept knows no end to the ring: it waits for
    // the instance, as before.
    let (run, _) = RingRun::join(instance, request);
    let mut json: serde_json::Value =
        serde_json::from_str(&run.to_json().expect("json")).expect("value");
    json.as_object_mut()
        .expect("object")
        .remove("order_expires_at");
    let run = RingRun::from_json(&json.to_string()).expect("an old joiner");
    assert!(!run.send_again_due(NOW + FIRST, Repeats::Answered));
}

/// An offer or a slot take goes out again only to an instance that says it answers a repeat with
/// what its first copy made (#115): to any other a second copy could make a second ring or take
/// a second seat. Not before an answer, and not once seated with no roster in. The commit, which
/// the instance refuses when it already has it, still goes out again.
#[tokio::test]
async fn an_offer_or_a_take_goes_once_to_an_instance_that_does_not_answer_repeats() {
    const FIRST: u64 = RING_SEND_AGAIN_FIRST_SECS;
    let table = Table::new(2);
    let instance = table.instance.public_key();
    let offer = table.offer(2);
    let expires_at = offer.expires_at;
    let never = |run: &RingRun, identity: &Keys| {
        (NOW..expires_at).step_by(60).all(|at| {
            !run.send_again_due(at, Repeats::Once)
                && run
                    .repeats(identity, at, Repeats::Once)
                    .expect("repeats")
                    .is_empty()
        })
    };

    // The creator's offer, before and after the instance answers it.
    let identity = &table.members[0].identity;
    let (mut run, first) = RingRun::create(instance, offer.clone(), 1, 7, 2, None);
    // Not even a run with no record yet: it may have stopped while the offer was going out.
    assert!(never(&run, identity));
    run.note_sent(NOW, std::slice::from_ref(&first), false);
    assert!(never(&run, identity));
    assert!(
        run.send_again_due(NOW + FIRST, Repeats::Answered),
        "as before #115"
    );
    let echo = RingIncoming::Offered {
        order_id: table.order_id,
        request_id: Some(1),
        offer,
    };
    table.deliver(&mut run, 0, echo).await.expect("echo");
    assert_eq!(run.state(), RingState::Seated);
    assert!(never(&run, identity));

    // A joiner's take, before and after its seat.
    let member = &table.members[1];
    let request = JoinRequest {
        order_id: table.order_id,
        request_id: 11,
        trade_index: 8,
        terms: table.terms(),
        slots: 2,
        seat: member.seat(),
        feerate_sat_vb: 2,
        instance_node: None,
        expires_at,
    };
    let (mut run, take) = RingRun::join(instance, request.clone());
    run.note_sent(NOW, std::slice::from_ref(&take), false);
    assert!(never(&run, &member.identity));
    assert!(
        run.send_again_due(NOW + FIRST, Repeats::Answered),
        "as before #115"
    );
    let ack = RingIncoming::SeatTaken {
        order_id: table.order_id,
        request_id: Some(11),
        seat: request.seat,
    };
    table.deliver(&mut run, 1, ack).await.expect("ack");
    assert_eq!(run.state(), RingState::Seated);
    assert!(never(&run, &member.identity));

    // Signed: the commit goes out again whatever the instance says of repeats.
    let roster = RingIncoming::Roster {
        order_id: table.order_id,
        roster: table.roster(&[0, 1]),
    };
    let commit = table.deliver(&mut run, 1, roster).await.expect("roster");
    assert_eq!(run.state(), RingState::Committed);
    run.note_sent(NOW, &commit, false);
    assert!(!run.send_again_due(NOW + FIRST - 1, Repeats::Once));
    assert!(run.send_again_due(NOW + FIRST, Repeats::Once));
    let again = run
        .repeats(&member.identity, NOW + FIRST, Repeats::Once)
        .expect("repeats");
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].get_inner_message_kind().action, Action::RingCommit);
}

/// The answer to a repeat of our offer or our take, once the first answer seated us, is the
/// same answer again: it is handled, and changes nothing. So is the roster again, which the
/// instance sends with that answer while we have not signed: a repeat and the first roster can
/// cross. Held as out of order, either would be read again at every step for as long as the
/// ring runs (#108).
#[tokio::test]
async fn the_answer_to_a_repeated_offer_or_take_is_handled_once_seated() {
    let table = Table::new(2);
    let instance = table.instance.public_key();
    // A seat is signed anew each time it is made: the instance echoes the one we sent.
    let offer = table.offer(2);
    let (mut creator, _) = RingRun::create(instance, offer.clone(), 1, 7, 2, None);
    let echo = RingIncoming::Offered {
        order_id: table.order_id,
        request_id: Some(1),
        offer: offer.clone(),
    };
    for answer in ["the echo", "the echo again"] {
        assert!(
            table
                .deliver(&mut creator, 0, echo.clone())
                .await
                .expect(answer)
                .is_empty()
        );
        assert_eq!(creator.state(), RingState::Seated);
        assert_eq!(creator.order_id(), Some(table.order_id));
    }
    let request = JoinRequest {
        order_id: table.order_id,
        request_id: 11,
        trade_index: 8,
        terms: table.terms(),
        slots: 2,
        seat: table.members[1].seat(),
        feerate_sat_vb: 2,
        instance_node: None,
        expires_at: NOW + 86_400,
    };
    let ack = RingIncoming::SeatTaken {
        order_id: table.order_id,
        request_id: Some(11),
        seat: request.seat.clone(),
    };
    let (mut joiner, _) = RingRun::join(instance, request);
    for answer in ["the ack", "the ack again"] {
        assert!(
            table
                .deliver(&mut joiner, 1, ack.clone())
                .await
                .expect(answer)
                .is_empty()
        );
        assert_eq!(joiner.state(), RingState::Seated);
    }

    // Another order for our offer is not an answer to it, nor another seat's ack.
    let other = RingIncoming::Offered {
        order_id: Uuid::new_v4(),
        request_id: Some(1),
        offer,
    };
    assert!(table.deliver(&mut creator, 0, other).await.is_err());
    assert_eq!(creator.order_id(), Some(table.order_id));
    let someone_else = RingIncoming::SeatTaken {
        order_id: table.order_id,
        request_id: Some(11),
        seat: table.members[0].seat(),
    };
    assert!(table.deliver(&mut joiner, 1, someone_else).await.is_err());

    // The roster: we sign once. The same roster again changes nothing; another is no answer.
    let roster = RingIncoming::Roster {
        order_id: table.order_id,
        roster: table.roster(&[0, 1]),
    };
    let commit = table
        .deliver(&mut joiner, 1, roster.clone())
        .await
        .expect("the roster");
    assert_eq!(commit.len(), 1, "one commit");
    assert_eq!(joiner.state(), RingState::Committed);
    assert!(
        table
            .deliver(&mut joiner, 1, roster)
            .await
            .expect("the roster again")
            .is_empty()
    );
    assert_eq!(joiner.state(), RingState::Committed);
    let reordered = RingIncoming::Roster {
        order_id: table.order_id,
        roster: table.roster(&[1, 0]),
    };
    assert!(table.deliver(&mut joiner, 1, reordered).await.is_err());
}

/// A step sends an unanswered offer again after the wait from when the launch sent it, and not
/// before: the launch keeps the time (#108).
#[tokio::test(flavor = "multi_thread")]
async fn a_step_sends_an_unanswered_offer_again_after_the_wait_from_its_launch() {
    use std::time::Duration;

    use mostro_core::prelude::unwrap_message_nip44;
    use nostr_sdk::local_relay::MockRelay;
    use nostr_sdk::prelude::{Filter, Kind};

    use crate::lease::link::Link;
    use crate::relay::connected;
    use crate::ring::link::{launch, step};
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-offer-again-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(2);
    let member = &table.members[0];
    let instance = table.instance.public_key();
    let (mut run, first) = RingRun::create(instance, table.offer(2), 1, 7, 2, None);
    let relay = MockRelay::run().await.expect("relay");
    let relays = vec![relay.url().await.to_string()];
    let mut link = Link::connect(
        &relays,
        member.identity.clone(),
        member.trade.clone(),
        instance,
        0,
        0,
    )
    .await
    .expect("link")
    .with_repeats(Repeats::Answered);

    let report = launch(&mut run, &first, &link, &store, NOW)
        .await
        .expect("launch");
    assert_eq!(report.sent, 1);
    let mut sent = Vec::new();
    for now in [
        NOW + 1,
        NOW + RING_SEND_AGAIN_FIRST_SECS - 1,
        NOW + RING_SEND_AGAIN_FIRST_SECS,
        NOW + RING_SEND_AGAIN_FIRST_SECS + 1,
    ] {
        let report = step(&mut run, &mut link, &member.node, &store, now)
            .await
            .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        sent.push(report.sent);
    }
    assert_eq!(sent, vec![0, 0, 1, 0]);
    assert_eq!(run.state(), RingState::Offering);

    // The instance finds the same offer twice, under one request id.
    let client = connected(&relays).await.expect("connect");
    let events = client
        .fetch_events(
            Filter::new()
                .kind(Kind::PrivateDirectMessage)
                .pubkey(instance),
        )
        .timeout(Duration::from_secs(5))
        .await
        .expect("fetch");
    assert_eq!(events.len(), 2);
    for event in events.iter() {
        let opened = unwrap_message_nip44(event, &table.instance)
            .expect("unwrap")
            .expect("for the instance");
        let kind = opened.message.get_inner_message_kind();
        assert_eq!(kind.action, Action::RingOffer);
        assert_eq!(kind.request_id, Some(1));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step sends an offer once to an instance that does not say it answers a repeat with what its
/// first copy made (#115), however long the run waits for an answer: the link a run is stepped
/// with carries what the instance says.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_sends_an_offer_once_to_an_instance_that_does_not_answer_repeats() {
    use std::time::Duration;

    use nostr_sdk::local_relay::MockRelay;
    use nostr_sdk::prelude::{Filter, Kind};

    use crate::lease::link::Link;
    use crate::relay::connected;
    use crate::ring::link::{launch, step};
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-offer-once-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(2);
    let member = &table.members[0];
    let instance = table.instance.public_key();
    let offer = table.offer(2);
    let expires_at = offer.expires_at;
    let (mut run, first) = RingRun::create(instance, offer, 1, 7, 2, None);
    let relay = MockRelay::run().await.expect("relay");
    let relays = vec![relay.url().await.to_string()];
    // A new link says nothing of repeats: each offer or take goes once.
    let mut link = Link::connect(
        &relays,
        member.identity.clone(),
        member.trade.clone(),
        instance,
        0,
        0,
    )
    .await
    .expect("link");
    assert_eq!(link.repeats(), Repeats::Once);

    let report = launch(&mut run, &first, &link, &store, NOW)
        .await
        .expect("launch");
    assert_eq!(report.sent, 1);
    let mut sent = Vec::new();
    for now in [
        NOW + RING_SEND_AGAIN_FIRST_SECS,
        NOW + 3 * RING_SEND_AGAIN_FIRST_SECS,
        expires_at - 1,
    ] {
        let report = step(&mut run, &mut link, &member.node, &store, now)
            .await
            .expect("step");
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        sent.push(report.sent);
    }
    assert_eq!(sent, vec![0, 0, 0]);
    assert_eq!(run.state(), RingState::Offering);

    let client = connected(&relays).await.expect("connect");
    let events = client
        .fetch_events(
            Filter::new()
                .kind(Kind::PrivateDirectMessage)
                .pubkey(instance),
        )
        .timeout(Duration::from_secs(5))
        .await
        .expect("fetch");
    assert_eq!(events.len(), 1, "the instance finds the offer once");

    // Once the instance says it answers repeats, the next step sends it again.
    link.set_repeats(Repeats::Answered);
    let report = step(&mut run, &mut link, &member.node, &store, expires_at - 1)
        .await
        .expect("step");
    assert_eq!(report.sent, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_member_never_takes_a_channel_another_run_holds_for_its_own() {
    // #124: a channel from our node to the next member, opened after the ring began and of the
    // ring's capacity, that another run of ours holds. The member opens its own.
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let held = HeldChannels::default();
    runs[1].set_held(held.clone());
    let theirs = table.channel(1, 2, CAPACITY).await;
    held.hold_opened(&theirs);
    let out = runs[1]
        .tick(&table.members[1].node, NOW + 10)
        .await
        .expect("tick");
    assert_eq!(out.len(), 1, "the edge reported");
    let ours = runs[1].opened_outpoint().expect("opened");
    assert_ne!(ours, theirs);
}

#[tokio::test]
async fn a_member_refuses_a_channel_reported_to_it_that_another_run_holds() {
    // #124: the previous member reports a channel to us that another run of ours holds.
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let held = HeldChannels::default();
    runs[1].set_held(held.clone());
    let theirs = table.channel(0, 1, CAPACITY).await;
    held.hold_taken(&theirs);
    let result = table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &theirs))
        .await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(runs[1].taken_outpoint(), None);

    // The channel of its own is taken, and a report of it again changes nothing.
    let own = table.channel(0, 1, CAPACITY).await;
    for _ in 0..2 {
        table
            .deliver(&mut runs[1], 1, table.edge_report(&ring, &own))
            .await
            .expect("report");
    }
    assert_eq!(runs[1].taken_outpoint(), Some(own.as_str()));
}

#[tokio::test]
async fn a_member_whose_open_lost_its_answer_keeps_the_open_its_own() {
    // #124 (CodeRabbit on #123): the open funds the channel and comes back as an error. Until the
    // member looks again its open counts as under way, so no other run takes that channel or
    // opens beside it; the next look finds it.
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let held = HeldChannels::default();
    runs[1].set_held(held.clone());
    let next = table.members[2].node.id();
    let channels = || table.world.lock().expect("world").channels.len();
    let before = channels();
    table.world.lock().expect("world").lose_open_answers = 1;
    let node = &table.members[1].node;
    assert!(runs[1].tick(node, NOW + 10).await.is_err(), "lost");
    assert_eq!(channels(), before + 1, "the open funded the channel");
    assert!(held.opening_to(&next), "until the member looks again");

    let out = runs[1].tick(node, NOW + 20).await.expect("tick");
    assert_eq!(out.len(), 1, "the edge reported");
    assert!(runs[1].opened_outpoint().is_some());
    assert!(!held.opening_to(&next));
    assert_eq!(channels(), before + 1, "opened once");
}

#[tokio::test]
async fn a_refused_ring_open_is_tried_again_after_a_growing_wait() {
    // Soak run 11 (#140): a next member's node with a channel already pending refused the open at
    // every look, about every 2 s.
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let node = &table.members[1].node;
    table.world.lock().expect("world").refuse_opens = 3;
    let left = || table.world.lock().expect("world").refuse_opens;

    // Refused at once: nothing is tried for 30 s, then 60, then 120.
    let start = NOW + 10;
    assert!(runs[1].tick(node, start).await.is_err());
    for (wait_ends, still) in [(start + 30, 2), (start + 90, 1), (start + 210, 0)] {
        let out = runs[1].tick(node, wait_ends - 1).await.expect("waiting");
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(left(), still, "no open tried while waiting");
        if still > 0 {
            assert!(runs[1].tick(node, wait_ends).await.is_err(), "refused");
        }
    }
    assert!(table.channels().is_empty());

    // The next try goes through.
    let out = runs[1].tick(node, start + 210).await.expect("tick");
    assert_eq!(out.len(), 1, "the edge reported");
    assert!(runs[1].opened_outpoint().is_some());
    assert_eq!(table.channels().len(), 1);
}

#[tokio::test]
async fn the_wait_after_a_refused_ring_open_starts_at_the_refusal() {
    // The look at the node before the open takes a second here: the wait does not start before it.
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let node = &table.members[1].node;
    let takes = |time| table.world.lock().expect("world").channel_lists_take = time;
    table.world.lock().expect("world").refuse_opens = 1;
    takes(std::time::Duration::from_secs(1));
    let start = NOW + 10;
    assert!(runs[1].tick(node, start).await.is_err(), "refused");
    takes(std::time::Duration::ZERO);

    let out = runs[1].tick(node, start + 30).await.expect("waiting");
    assert!(out.is_empty(), "{out:?}");
    assert!(table.channels().is_empty());
    let out = runs[1].tick(node, start + 90).await.expect("tick");
    assert_eq!(out.len(), 1, "the edge reported");
}

#[tokio::test]
async fn a_member_goes_on_asking_a_node_that_refuses_until_close_to_the_end_of_the_window() {
    // #140: the wait after a refusal grows, and in a short window it must not grow past the end:
    // what stands in the way passes with a block.
    for (window_secs, longest, look) in [(60, 2, 1), (1_800, 60, 2)] {
        let table = Table {
            window_secs,
            ..Table::new(3)
        };
        let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
        let node = &table.members[1].node;
        table.world.lock().expect("world").refuse_opens = u32::MAX;
        let tried = || u32::MAX - table.world.lock().expect("world").refuse_opens;

        let end = ring.window_ends_at();
        let mut tries = Vec::new();
        for now in (NOW + 2..end + 6).step_by(look) {
            let before = tried();
            let _ = runs[1].tick(node, now).await;
            if tried() > before {
                tries.push(now);
            }
        }
        let gaps: Vec<u64> = tries.windows(2).map(|two| two[1] - two[0]).collect();
        assert_eq!(gaps.iter().max(), Some(&longest), "window {window_secs}");
        let last = *tries.last().expect("tries");
        assert!(
            last < end && end - last <= longest,
            "window {window_secs}: the last at {last}, the end at {end}"
        );
    }
    // The shortest window outside regtest, one from which on it is as a lease's, and the longest.
    let longest = |window_secs| open_retry_secs(u32::MAX, window_secs);
    assert_eq!(longest(3_600), 120);
    assert_eq!(longest(6 * 3_600), 600);
    assert_eq!(longest(14 * 86_400), 600);
}

/// A run's file as it was put on disk last, and how often the node had been asked for a channel
/// each time.
#[derive(Default)]
struct Kept(std::sync::Mutex<Vec<(u32, String)>>);

impl Kept {
    fn note(&self, asked: u32, run: &RingRun) -> Result<(), StoreError> {
        let mut kept = self.0.lock().expect("kept");
        kept.push((asked, run.to_json()?));
        Ok(())
    }

    fn all(&self) -> Vec<(u32, String)> {
        self.0.lock().expect("kept").clone()
    }
}

#[tokio::test]
async fn a_member_asks_for_no_second_channel_while_its_node_may_still_open_the_first() {
    // #154: the next member's node takes the connection and says nothing. Our node goes on with
    // the open for a while after we stopped waiting. Asked again meanwhile, it would open a second
    // channel, and a third, all of which the other node can then take.
    for ends_after in [Some(1_800), None] {
        let table = Table::new(3);
        let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
        let node = &table.members[1].node;
        {
            let mut world = table.world.lock().expect("world");
            world.unanswered_opens = u32::MAX;
            world.open_ends_after = ends_after.map(std::time::Duration::from_secs);
        }
        let asked = || table.world.lock().expect("world").opens_asked;
        let start = NOW + 10;
        let kept = Kept::default();
        let keep = |run: &RingRun| kept.note(asked(), run);
        assert!(runs[1].step(node, start, &keep).await.is_err(), "no answer");
        assert_eq!(asked(), 1);
        // On disk before the node was asked. Taken up again from there, as after a stop while it
        // was, the run does not know what came of it either.
        let kept = kept.all();
        let (0, before) = &kept[0] else {
            panic!("asked before it was kept");
        };
        assert_eq!((kept.len(), kept[1].0), (2, 1), "and once more after");
        let mut stopped = RingRun::from_json(before).expect("run");
        assert!(
            stopped
                .tick(node, start + 600)
                .await
                .expect("tick")
                .is_empty()
        );
        let mut resumed = RingRun::from_json(&runs[1].to_json().expect("json")).expect("run");
        let end = ends_after.map_or(ring.window_ends_at(), |after| start + after);
        for now in (start + 1..end).step_by(97).chain([end - 1]) {
            assert!(runs[1].tick(node, now).await.expect("tick").is_empty());
            assert!(resumed.tick(node, now).await.expect("tick").is_empty());
        }
        assert_eq!(asked(), 1, "{ends_after:?}");
        if ends_after.is_some() {
            // The node has given it up by now.
            table.world.lock().expect("world").unanswered_opens = 0;
            assert_eq!(resumed.tick(node, end + 1).await.expect("tick").len(), 1);
            assert_eq!((asked(), table.channels().len()), (2, 1));
        }
    }
}

#[tokio::test]
async fn a_member_stopped_while_its_node_is_asked_is_stored_as_such() {
    // #154: the step never ends, and the file must know of the open all the same.
    use nostr_sdk::local_relay::MockRelay;

    use crate::lease::link::Link;
    use crate::ring::link::step;
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-154-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let member = &table.members[1];
    let relay = MockRelay::run().await.expect("relay");
    let relays = vec![relay.url().await.to_string()];
    let (identity, trade) = (member.identity.clone(), member.trade.clone());
    let mut link = Link::connect(&relays, identity, trade, table.instance.public_key(), 0, 0)
        .await
        .expect("link");
    table.world.lock().expect("world").silent_opens = true;
    let asked = || table.world.lock().expect("world").opens_asked;
    tokio::select! {
        ended = step(&mut runs[1], &mut link, &member.node, &store, NOW + 10) => {
            panic!("the step ended: {:?}", ended.map(|report| report.problems))
        }
        () = async {
            while asked() == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        } => {}
    }
    // The agent stops there: what goes on is what the file says.
    drop(runs);
    table.world.lock().expect("world").silent_opens = false;
    let mut stored = store.load().expect("load").runs.remove(0);
    let report = step(&mut stored, &mut link, &member.node, &store, NOW + 700)
        .await
        .expect("step");
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert_eq!(asked(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_member_finds_the_channel_that_opens_after_all() {
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let node = &table.members[1].node;
    table.world.lock().expect("world").lose_open_answers = 1;
    assert!(runs[1].tick(node, NOW + 10).await.is_err(), "lost");
    table.world.lock().expect("world").hide_channel_lists = 1;
    assert!(
        runs[1]
            .tick(node, NOW + 2_000)
            .await
            .expect("tick")
            .is_empty()
    );
    assert_eq!(
        runs[1].tick(node, NOW + 2_001).await.expect("tick").len(),
        1
    );
    assert_eq!(table.channels().len(), 1, "opened once");
    let json = runs[1].to_json().expect("json");
    assert!(!json.contains("open_asked_at"), "settled: {json}");
}

/// An older agent refuses a file that says that an open may still go through (#154). Once the ring's
/// window is over, or the ring itself, none is asked for again: that agent can have it back.
#[tokio::test]
async fn a_ring_that_asks_for_no_channel_any_more_leaves_no_mark_of_an_open() {
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let marked = |run: &RingRun| run.to_json().expect("json").contains("open_asked_at");
    for i in [0, 1] {
        table.world.lock().expect("world").unanswered_opens = 1;
        let asked = runs[i].tick(&table.members[i].node, NOW + 10).await;
        assert!(asked.is_err() && marked(&runs[i]), "no answer");
    }
    let closed = RingIncoming::Closed {
        order_id: table.order_id,
        closed: RingClosed {
            ring_id: ring.id(),
            verified: vec![],
            slashed: vec![],
        },
    };
    table
        .deliver(&mut runs[0], 0, closed)
        .await
        .expect("closed");
    assert!(runs[0].ended() && !marked(&runs[0]));

    let node = &table.members[1].node;
    let last = ring.window_ends_at() - 1;
    assert!(runs[1].tick(node, last).await.expect("tick").is_empty());
    assert!(marked(&runs[1]));
    // On disk too, although the step then ends in an error: the node does not show the channel that
    // the member before it reported.
    let outpoint = table.channel(0, 1, ring.terms.capacity_sat).await;
    let report = table.edge_report(&ring, &outpoint);
    table
        .deliver(&mut runs[1], 1, report)
        .await
        .expect("report");
    table.world.lock().expect("world").fail_channel_lists = 1;
    let kept = Kept::default();
    let keep = |run: &RingRun| kept.note(0, run);
    let looked = runs[1].step(node, last + 1, &keep).await;
    assert!(matches!(looked, Err(RingRunError::Node(_))), "{looked:?}");
    let kept = kept.all();
    let (_, stored) = kept.last().expect("kept");
    assert!(!stored.contains("open_asked_at"), "{stored}");
    assert!(!runs[1].ended() && !marked(&runs[1]));
}

#[tokio::test]
async fn an_open_that_was_refused_or_cannot_be_kept_leaves_nothing_to_wait_for() {
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let node = &table.members[1].node;
    let asked = || table.world.lock().expect("world").opens_asked;
    // Not on disk, not asked.
    let full = |_: &RingRun| Err(StoreError::Corrupt("the disk is full".into()));
    let failed = runs[1].step(node, NOW + 10, &full).await;
    assert!(matches!(failed, Err(RingRunError::Store(_))), "{failed:?}");
    assert_eq!(asked(), 0);
    // Refused: the disk says so too, and a run taken up again from it asks at once.
    table.world.lock().expect("world").refuse_opens = 1;
    let kept = Kept::default();
    let keep = |run: &RingRun| kept.note(asked(), run);
    let refused = runs[1].step(node, NOW + 11, &keep).await;
    assert!(matches!(refused, Err(RingRunError::Node(_))), "{refused:?}");
    let kept = kept.all();
    let (1, last) = kept.last().expect("kept") else {
        panic!("the refusal is not kept");
    };
    let mut resumed = RingRun::from_json(last).expect("run");
    assert_eq!(resumed.tick(node, NOW + 12).await.expect("tick").len(), 1);
    assert_eq!(table.channels().len(), 1);
}

#[tokio::test]
async fn a_disk_that_fails_after_an_unanswered_open_does_not_end_the_members_run() {
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    table.world.lock().expect("world").unanswered_opens = 1;
    let asked = || table.world.lock().expect("world").opens_asked;
    let keep = |_: &RingRun| match asked() {
        0 => Ok(()),
        _ => Err(StoreError::Corrupt("the disk is full".into())),
    };
    let answer = runs[1].step(&table.members[1].node, NOW + 10, &keep).await;
    assert!(matches!(answer, Err(RingRunError::Node(_))), "{answer:?}");
}

#[tokio::test]
async fn a_member_that_waits_after_a_failed_open_still_finds_its_channel() {
    // #140: the wait holds back the next open, never the look for a channel that the failed one
    // funded all the same (an answer lost).
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let held = HeldChannels::default();
    runs[1].set_held(held.clone());
    let next = table.members[2].node.id();
    let node = &table.members[1].node;
    table.world.lock().expect("world").refuse_opens = 1;
    assert!(runs[1].tick(node, NOW + 10).await.is_err(), "refused");
    // Looked for at the next look, so it holds back no other run's open to that node.
    assert!(held.opening_to(&next));
    assert!(runs[1].tick(node, NOW + 12).await.expect("tick").is_empty());
    assert!(!held.opening_to(&next), "settled while waiting");

    table.world.lock().expect("world").lose_open_answers = 1;
    assert!(runs[1].tick(node, NOW + 40).await.is_err(), "lost");
    let out = runs[1].tick(node, NOW + 41).await.expect("tick");
    assert_eq!(out.len(), 1, "the edge reported");
    assert_eq!(table.channels().len(), 1, "opened once");
}

#[tokio::test]
async fn a_halted_member_settles_its_lost_open_by_a_look_alone() {
    // #124 (CodeRabbit on #123): a run the engine halted moves nothing more, but an open of its
    // own that lost its answer must not keep other runs off the next member's node until a
    // restart. A look at our node alone settles it, and holds the channel as the run's.
    let table = Table::new(3);
    let (mut runs, _ring) = table.opened(&[0, 1, 2]).await;
    let held = HeldChannels::default();
    runs[1].set_held(held.clone());
    let next = table.members[2].node.id();
    table.world.lock().expect("world").lose_open_answers = 1;
    let node = &table.members[1].node;
    assert!(runs[1].tick(node, NOW + 10).await.is_err(), "lost");
    let lost = table
        .world
        .lock()
        .expect("world")
        .channels
        .last()
        .expect("funded")
        .outpoint
        .clone();
    assert!(held.opening_to(&next));

    runs[1].settle_open(node, NOW + 20).await;
    assert!(!held.opening_to(&next), "settled");
    assert!(held.opened_held(&lost), "and its channel held");
    assert_eq!(runs[1].opened_outpoint(), None, "nothing recorded");
}

#[tokio::test]
async fn a_channel_reported_to_a_member_is_held_only_once_confirmed() {
    // #124 (CodeRabbit on #123): a report alone holds nothing, or a report that fails the check
    // would keep the channel from the run it is for. The member holds it once its node confirms
    // it, unless another run of ours confirmed it first.
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let held = HeldChannels::default();
    runs[1].set_held(held.clone());
    let theirs = table.channel(0, 1, CAPACITY).await;
    table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &theirs))
        .await
        .expect("report");
    assert!(!held.taken_held(&theirs), "a report alone holds nothing");
    table.confirm_all();
    held.hold_taken(&theirs);
    runs[1]
        .tick(&table.members[1].node, NOW + 10)
        .await
        .expect("tick");
    assert!(!runs[1].incoming_confirmed());
    assert_eq!(
        runs[1].waiting_on(),
        Some("another run of ours holds that channel")
    );

    // With no other run holding it, the confirmed channel is the member's.
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let held = HeldChannels::default();
    runs[1].set_held(held.clone());
    let theirs = table.channel(0, 1, CAPACITY).await;
    table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &theirs))
        .await
        .expect("report");
    table.confirm_all();
    runs[1]
        .tick(&table.members[1].node, NOW + 10)
        .await
        .expect("tick");
    assert!(runs[1].incoming_confirmed());
    assert!(held.taken_held(&theirs));
}

#[tokio::test]
async fn a_splice_does_not_make_an_old_channel_one_of_the_ring() {
    let table = Table::new(3);
    let from_previous = table.channel(0, 1, 100_000).await;
    let to_next = table.channel(1, 2, 100_000).await;
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let from_previous = splice(&table.world, &from_previous, CAPACITY);
    let to_next = splice(&table.world, &to_next, CAPACITY);
    let node = &table.members[1].node;
    // The previous member reports the old channel, now of the ring's capacity.
    table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &from_previous))
        .await
        .expect("no channel of ours is known at that outpoint");
    let out = runs[1].tick(node, NOW + 10).await.expect("tick");
    assert_eq!(out.len(), 1, "our own channel is reported, not theirs");
    assert!(!runs[1].incoming_confirmed());
    assert_eq!(
        runs[1].waiting_on(),
        Some("the channel existed before the ring")
    );
    // Nor did we take our old channel to the next member for the one we are to open.
    assert_ne!(runs[1].opened_outpoint(), Some(to_next.as_str()));
    assert_eq!(table.channels().len(), 3);
}

#[tokio::test]
async fn a_member_never_takes_another_runs_channel_for_one_of_the_ring_after_a_splice() {
    // Another run of ours holds a channel from the previous member and one to the next, both
    // opened after the ring began and of its capacity. Then both are spliced.
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let held = HeldChannels::default();
    runs[1].set_held(held.clone());
    let from_previous = table.channel(0, 1, CAPACITY).await;
    let to_next = table.channel(1, 2, CAPACITY).await;
    let node = &table.members[1].node;
    for (other, taken) in [(0, true), (2, false)] {
        let channels = node.channels_with(&table.members[other].node.id()).await;
        for name in crate::held::names(&channels.expect("the list")) {
            match taken {
                true => held.hold_taken(&name),
                false => held.hold_opened(&name),
            }
        }
    }
    let from_previous = splice(&table.world, &from_previous, CAPACITY);
    let to_next = splice(&table.world, &to_next, CAPACITY);
    table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &from_previous))
        .await
        .expect("no channel of ours is known at that outpoint");
    let out = runs[1].tick(node, NOW + 10).await.expect("tick");
    assert_eq!(out.len(), 1, "our own channel is reported, not theirs");
    assert!(!runs[1].incoming_confirmed());
    assert_eq!(
        runs[1].waiting_on(),
        Some("another run of ours holds that channel")
    );
    assert_ne!(runs[1].opened_outpoint(), Some(to_next.as_str()));
    assert_eq!(table.channels().len(), 3);
}

#[tokio::test]
async fn a_channel_opened_in_one_ring_is_never_taken_for_another_after_a_splice() {
    // Our node opens to the same next member in two rings. The first ring's channel is spliced
    // before the second ring's open. Also when the agent was restarted in between.
    for restart in [false, true] {
        let first = Table::new(3);
        let second = first.beside();
        let mut one = first.opened(&[0, 1, 2]).await.0.remove(1);
        let mut two = second.opened(&[0, 1, 2]).await.0.remove(1);
        let mut held = HeldChannels::default();
        one.set_held(held.clone());
        let node = &first.members[1].node;
        let reported = one.tick(node, NOW + 10).await.expect("tick");
        assert_eq!(reported.len(), 1, "the edge reported");
        first.confirm_all();
        assert!(one.tick(node, NOW + 40).await.expect("tick").is_empty());
        if restart {
            held = HeldChannels::default();
            one = restarted(one);
            one.take_up_held(held.clone());
        }

        let ours = one.opened_outpoint().expect("opened");
        let spliced = splice(&first.world, ours, CAPACITY);
        two.set_held(held);
        let reported = two.tick(node, NOW + 50).await.expect("tick");
        assert_eq!(reported.len(), 1, "the edge reported");
        assert_ne!(two.opened_outpoint(), Some(spliced.as_str()));
        assert_eq!(first.channels().len(), 2, "each ring has its own");
    }
}

/// True when a run stored as `run` is now holds the channel that it opened after a splice too.
fn holds_what_it_opened_through_a_splice(table: &Table, run: RingRun) -> bool {
    let opened = run.opened_outpoint().expect("opened").to_string();
    let held = HeldChannels::default();
    restarted(run).hold_in(&held);
    let id = {
        let world = table.world.lock().expect("world");
        let channel = world.channels.iter().find(|c| c.outpoint == opened);
        channel.expect("the channel").channel_id.clone()
    };
    splice(&table.world, &opened, CAPACITY);
    held.opened_held(&id.expect("an id"))
}

#[tokio::test]
async fn a_member_has_both_names_of_its_channel_on_file_from_the_step_that_opens_it() {
    // The ring can end, or the agent stop, before another step. Also when the answer to the open
    // was lost and the next step finds the channel.
    for lost in [false, true] {
        let table = Table::new(3);
        let mut run = table.opened(&[0, 1, 2]).await.0.remove(1);
        let node = &table.members[1].node;
        if lost {
            table.world.lock().expect("world").lose_open_answers = 1;
            assert!(run.tick(node, NOW + 10).await.is_err());
        }
        let reported = run.tick(node, NOW + 20).await.expect("tick");
        assert_eq!(reported.len(), 1, "the edge reported");
        assert!(holds_what_it_opened_through_a_splice(&table, run));
    }
}

#[tokio::test]
async fn a_member_notes_the_id_of_its_channel_once_the_ring_is_over_too() {
    // A run that an agent saved which noted no ids. The instance ends the ring before a look.
    for verified in [vec![0, 1, 2], vec![0]] {
        let table = Table::new(3);
        let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
        let node = &table.members[1].node;
        let mut run = runs.remove(1);
        run.tick(node, NOW + 10).await.expect("tick");
        let mut old: serde_json::Value =
            serde_json::from_str(&run.to_json().expect("json")).expect("json");
        old.as_object_mut()
            .expect("object")
            .remove("out_channel_id");
        let mut run = RingRun::from_json(&old.to_string()).expect("stored");
        let closed = RingIncoming::Closed {
            order_id: table.order_id,
            closed: RingClosed {
                ring_id: ring.id(),
                verified,
                slashed: vec![],
            },
        };
        table.deliver(&mut run, 1, closed).await.expect("closed");
        assert!(run.ended());
        // A node that does not answer is asked again at the next look.
        table.world.lock().expect("world").fail_channel_lists = 1;
        for at in [NOW + 20, NOW + 30] {
            assert!(run.tick(node, at).await.expect("tick").is_empty());
        }
        assert!(holds_what_it_opened_through_a_splice(&table, run));
    }
}

#[tokio::test]
async fn a_node_that_gives_no_ids_is_asked_for_that_of_a_channel_only_once() {
    let table = Table::new(3);
    let mut run = table.opened(&[0, 1, 2]).await.0.remove(1);
    let node = &table.members[1].node;
    run.tick(node, NOW + 10).await.expect("tick");
    // As LND lists it, for a run taken up again.
    let mut old: serde_json::Value =
        serde_json::from_str(&run.to_json().expect("json")).expect("json");
    old.as_object_mut()
        .expect("object")
        .remove("out_channel_id");
    let mut run = RingRun::from_json(&old.to_string()).expect("stored");
    table.world.lock().expect("world").channels[0].channel_id = None;
    let edge = ring_wire::edge_verified(
        table.order_id,
        &table.roster(&[0, 1, 2]).validate().expect("ring"),
        run.opened_outpoint().expect("opened"),
    );
    let verified = Table::relayed(&edge.expect("report"));
    table.deliver(&mut run, 1, verified).await.expect("read");
    run.tick(node, NOW + 20).await.expect("tick");
    table.world.lock().expect("world").fail_channel_lists = 1;
    run.tick(node, NOW + 30).await.expect("tick");
    let world = table.world.lock().expect("world");
    assert_eq!(world.fail_channel_lists, 1, "no list was asked for");
}

/// The second member of a ring of two opens once its node shows the first one's channel. An old
/// channel of theirs that is spliced to the ring's capacity is not that one.
#[tokio::test]
async fn in_a_ring_of_two_a_spliced_old_channel_does_not_end_the_second_members_wait() {
    let table = Table::new(2);
    let (first, second) = first_and_second(&table);
    let old = table.channel(first, second, 100_000).await;
    let (mut runs, _ring) = table.opened(&[0, 1]).await;
    splice(&table.world, &old, CAPACITY);
    let node = &table.members[second].node;
    let out = runs[second].tick(node, NOW + 10).await.expect("tick");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        runs[second].waiting_on(),
        Some("the other member opens its channel first")
    );
    assert_eq!(table.channels().len(), 1, "only the old one");
}

#[tokio::test]
async fn a_channel_confirmed_in_a_ring_stays_its_own_through_a_splice_and_a_restart() {
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let edge = table.channel(0, 1, CAPACITY).await;
    table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &edge))
        .await
        .expect("report");
    table.confirm_all();
    let node = &table.members[1].node;
    runs[1].tick(node, NOW + 10).await.expect("tick");
    assert!(runs[1].incoming_confirmed());
    let held = HeldChannels::default();
    restarted(runs.remove(1)).hold_in(&held);
    let spliced = splice(&table.world, &edge, 2 * CAPACITY);
    let channels = node.channels_with(&table.members[0].node.id()).await;
    let channels = channels.expect("the list");
    let channel = channels.iter().find(|c| c.funding_outpoint == spliced);
    let mut names = channel.expect("listed").names();
    assert!(names.any(|name| held.taken_held(name)));
}

#[tokio::test]
async fn a_ring_store_holds_the_channels_of_the_runs_it_loads() {
    // #124: the channel a member opened to the next is held as ours; the one reported to it, as
    // opened to us, once confirmed (a report alone holds nothing). A member that may have opened
    // before it stopped counts as opening until it looks.
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-rings-held-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let load = |held: &HeldChannels| {
        RingStore::open(&dir)
            .expect("store")
            .with_held(held.clone())
            .load()
            .expect("load")
    };
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let next = table.members[2].node.id();
    store.save(&runs[1]).expect("save");
    let held = HeldChannels::default();
    let loaded = load(&held);
    assert!(held.opening_to(&next), "it may have opened");
    drop(loaded);
    assert!(!held.opening_to(&next), "only while the run is kept");

    let node = &table.members[1].node;
    runs[1].tick(node, NOW + 10).await.expect("tick");
    let ours = runs[1].opened_outpoint().expect("opened").to_string();
    let theirs = table.channel(0, 1, CAPACITY).await;
    table
        .deliver(&mut runs[1], 1, table.edge_report(&ring, &theirs))
        .await
        .expect("report");
    store.save(&runs[1]).expect("save");
    let held = HeldChannels::default();
    let _loaded = load(&held);
    assert!(held.opened_held(&ours) && !held.taken_held(&theirs));
    assert!(!held.opening_to(&next));

    table.confirm_all();
    runs[1].tick(node, NOW + 20).await.expect("tick");
    assert!(runs[1].incoming_confirmed());
    store.save(&runs[1]).expect("save");
    let held = HeldChannels::default();
    let _loaded = load(&held);
    assert!(held.opened_held(&ours) && held.taken_held(&theirs));
    assert!(!held.opened_held(&theirs) && !held.taken_held(&ours));
}

/// A member that was never told to open says nothing in public about the member before it: that
/// one owed no channel either. Not even when others opened, and only our `ring-open` was lost.
#[tokio::test]
async fn a_ring_that_never_opened_for_a_member_is_not_written_up() {
    let table = Table::new(3);
    for verified in [vec![], vec![1]] {
        let (mut runs, ring) = table.committed(&[0, 1, 2]).await;
        let closed = table.closes(&ring, verified, vec![]);
        table
            .deliver(&mut runs[1], 1, closed)
            .await
            .expect("closed");
        assert_eq!(runs[1].state(), RingState::Partial);
        assert!(!runs[1].outcome_owed());
        assert!(restarted(runs.remove(1)).finished());
    }

    // The bond it is owed is claimed all the same.
    let table = Table::bonded(3);
    let (mut runs, ring) = table.committed(&[0, 1, 2]).await;
    let closed = table.closes(&ring, vec![1, 2], vec![0]);
    table
        .deliver(&mut runs[1], 1, closed)
        .await
        .expect("closed");
    assert!(!runs[1].outcome_owed() && !runs[1].finished());
    let claim = runs[1]
        .tick(&table.members[1].node, NOW)
        .await
        .expect("tick");
    claimed_invoice(&claim, &ring);
}

/// The instance sends its closing report once, and it can be lost. A run does not wait for it for
/// good: it ends a day after the window, in a ring with a bond once a bond can no longer be
/// claimed either. It then says in public only what its own node saw.
#[tokio::test]
async fn a_run_that_never_hears_how_its_ring_ended_ends_by_itself() {
    for table in [Table::new(3), Table::bonded(3)] {
        let order = [0, 1, 2];
        let claims = if table.bond_sat > 0 {
            BOND_CLAIM_WINDOW_SECS
        } else {
            0
        };
        let (mut runs, ring) = table.opened(&order).await;
        let given_up_at = ring.window_ends_at() + RING_ENDING_GRACE_SECS + claims;
        // Member 0 opened to member 1, whose node saw the channel. No relay took its verification.
        let report = runs[0].tick(&table.members[0].node, NOW + 10).await;
        let report = Table::relayed(&report.expect("tick")[0]);
        table
            .deliver(&mut runs[1], 1, report)
            .await
            .expect("report");
        table.confirm_all();
        let node = &table.members[1].node;
        let owed = runs[1].tick(node, NOW + 20).await.expect("tick");
        assert!(runs[1].incoming_confirmed() && !owed.is_empty());
        runs[1].set_unsent(owed);
        // Member 2 never got the roster's answer back: it is still where it committed.
        let (mut committed, _) = table.committed(&order).await;
        runs[2] = committed.remove(2);

        for (i, run) in runs.into_iter().enumerate() {
            let mut run = restarted(run);
            let was = run.state();
            assert!(!run.expire_unanswered(given_up_at - 1), "member {i}");
            assert_eq!(run.state(), was);
            assert!(run.expire_unanswered(given_up_at), "member {i}");
            assert_eq!(run.state(), RingState::Partial);
            assert!(run.ended() && run.unsent().is_empty());
            // Only member 1 has something to say: the channel opened to it is there.
            let run = restarted(run);
            assert_eq!(run.outcome_owed(), i == 1, "member {i}");
            assert_eq!(run.finished(), i != 1, "member {i}");
            if i == 1 {
                let said = run.outcome().expect("an outcome").result;
                assert_eq!(said, mostro_core::outcome::OutcomeResult::Opened);
                let event = run.outcome_event().expect("an outcome").expect("valid");
                let event = event.finalize(&table.members[1].identity).expect("event");
                assert_eq!(event.created_at.as_secs(), given_up_at);
            }
        }
    }
}

/// Until then a late closing report still counts, and so does the bond it says we are owed.
#[tokio::test]
async fn a_closing_report_that_comes_days_later_still_brings_the_bond_owed_to_us() {
    let table = Table::bonded(3);
    let (runs, ring) = table.opened(&[0, 1, 2]).await;
    let late = ring.window_ends_at() + BOND_CLAIM_WINDOW_SECS;
    let mut run = runs.into_iter().nth(1).expect("member 1");
    assert!(!run.expire_unanswered(late));
    let closed = table.closes(&ring, vec![1, 2], vec![0]);
    table
        .deliver_at(&mut run, 1, closed, late)
        .await
        .expect("closed");
    let claim = run.tick(&table.members[1].node, late).await.expect("tick");
    claimed_invoice(&claim, &ring);
    // From here on the claim decides when the run ends.
    assert!(!run.expire_unanswered(late + 2 * RING_ENDING_GRACE_SECS));
    assert_eq!(run.state(), RingState::Partial);
}

/// A member whose window is over and that heard nothing sends its commit again, and the instance
/// answers with the closing report. It waits a little first: the report is on its way then.
#[tokio::test]
async fn a_member_that_misses_the_closing_report_asks_for_it_after_the_window() {
    const FIRST: u64 = RING_SEND_AGAIN_FIRST_SECS;
    let table = Table::new(3);
    let (mut runs, ring) = table.opened(&[0, 1, 2]).await;
    let identity = &table.members[0].identity;
    let mut run = runs.remove(0);
    // Its commit went out at the start, and again once.
    let commit = ring_wire::commit(table.order_id, &ring, identity);
    run.note_sent(NOW, std::slice::from_ref(&commit), false);
    run.note_sent(NOW + FIRST, std::slice::from_ref(&commit), true);
    let mut out = run
        .tick(&table.members[0].node, NOW + 10)
        .await
        .expect("tick");
    run.note_sent(NOW + 10, &out, false);
    let end = ring.window_ends_at();
    // The channel report until the window ends; then nothing; then the commit, alone.
    let again = |run: &RingRun, now| {
        run.repeats(identity, now, Repeats::Answered)
            .expect("repeats")
    };
    assert_eq!(as_json(&again(&run, end - 1)), as_json(&out));
    assert!(!run.send_again_due(end, Repeats::Answered));
    assert!(!run.send_again_due(end + FIRST - 1, Repeats::Answered));
    for repeats in [Repeats::Answered, Repeats::Once] {
        assert!(run.send_again_due(end + FIRST, repeats));
    }
    out = again(&run, end + FIRST);
    let [asked] = out.as_slice() else {
        panic!("expected the commit alone, got {out:?}");
    };
    assert_eq!(asked.get_inner_message_kind().action, Action::RingCommit);
    // Less and less often, up to once an hour, until it hears how the ring ended.
    run.note_sent(end + FIRST, &out, true);
    let mut run = restarted(run);
    assert!(!run.send_again_due(end + 4 * FIRST, Repeats::Answered));
    assert!(run.send_again_due(end + 5 * FIRST, Repeats::Answered));
    let closed = table.closes(&ring, vec![], vec![]);
    table
        .deliver_at(&mut run, 0, closed, end + 5 * FIRST)
        .await
        .expect("closed");
    assert!(run.ended());
    assert!(!run.send_again_due(end + 9 * FIRST, Repeats::Answered));
}

/// An answer to a repeat can cross the message it repeats, so a run hears some things twice.
#[tokio::test]
async fn what_the_instance_says_again_changes_nothing() {
    let table = Table::bonded(3);
    let order = [0, 1, 2];
    let (mut runs, ring) = table.committed(&order).await;
    let invoice = table.bond_invoice(&ring, &table.house, BOND, 300, 5).await;
    let node = &table.members[1].node;
    let run = &mut runs[1];
    table
        .deliver(run, 1, invoice.clone())
        .await
        .expect("invoice");
    run.tick(node, NOW).await.expect("pays");
    assert_eq!(table.payments(), 1);
    // While the others lock their bonds, and also once the invoice ran out. Another one has to be
    // good still.
    let kept = run.to_json().expect("json");
    let late = NOW + 7_200;
    for at in [NOW, late] {
        let again = table.deliver_at(run, 1, invoice.clone(), at).await;
        assert!(again.expect("again").is_empty());
    }
    let expired = table.bond_invoice(&ring, &table.house, BOND, 300, 7).await;
    let refused = table.deliver_at(run, 1, expired, late).await;
    assert!(matches!(refused, Err(RingRunError::Bond(_))), "{refused:?}");
    assert_eq!(run.to_json().expect("json"), kept);
    let (opens, closed) = (
        table.opens(&order, &ring),
        table.closes(&ring, vec![1, 2], vec![0]),
    );
    table.deliver(run, 1, opens.clone()).await.expect("open");
    for again in [&opens, &invoice] {
        let out = table.deliver(run, 1, again.clone()).await.expect("again");
        assert!(out.is_empty());
        assert_eq!(run.state(), RingState::Open);
    }
    // Another invoice is not a repeat.
    let another = table.bond_invoice(&ring, &table.house, BOND, 300, 6).await;
    let refused = table.deliver(run, 1, another).await;
    assert!(
        matches!(refused, Err(RingRunError::OutOfOrder(_))),
        "{refused:?}"
    );
    table.deliver(run, 1, closed.clone()).await.expect("closed");
    claimed_invoice(&run.tick(node, NOW + 10).await.expect("tick"), &ring);
    let before = run.to_json().expect("json");
    // Again with nothing owed, as if the instance had thought better of it.
    for again in [closed, table.closes(&ring, vec![0, 1, 2], vec![])] {
        let out = table.deliver_at(run, 1, again, NOW + 20).await;
        assert!(out.expect("again").is_empty());
        assert_eq!(run.to_json().expect("json"), before);
    }
    assert_eq!(table.payments(), 1);
}

/// The instance refuses a message sent again while it has nothing to tell yet. That is no problem
/// to report, every hour until the last member committed. Any other refusal is, and so is one of
/// a message sent once.
#[tokio::test]
async fn a_refusal_of_a_repeat_is_no_problem_and_changes_nothing() {
    let table = Table::new(3);
    let refusal = |reason| RingIncoming::Refused {
        order_id: Some(table.order_id),
        request_id: None,
        reason: Some(reason),
    };
    let (committed, ring) = table.committed(&[0, 1, 2]).await;
    let (opened, _) = table.opened(&[0, 1, 2]).await;
    let commit = [ring_wire::commit(
        table.order_id,
        &ring,
        &table.members[0].identity,
    )];
    for mut run in [committed, opened]
        .into_iter()
        .flat_map(|runs| runs.into_iter().take(1))
    {
        let was = run.state();
        run.note_sent(NOW, &commit, false);
        let once = table
            .deliver(&mut run, 0, refusal(CantDoReason::NotAllowedByStatus))
            .await;
        assert!(matches!(once, Err(RingRunError::Refused(_))), "{once:?}");
        run.note_sent(NOW + 300, &commit, true);
        let again = table
            .deliver(&mut run, 0, refusal(CantDoReason::NotAllowedByStatus))
            .await;
        assert!(again.expect("nothing to tell yet").is_empty());
        let other = table
            .deliver(&mut run, 0, refusal(CantDoReason::NotFound))
            .await;
        assert!(matches!(other, Err(RingRunError::Refused(_))), "{other:?}");
        assert_eq!(run.state(), was);
    }
}

/// Once the window is over nobody counts on us any more: the operator can end a run that still
/// waits. Before that, a member that committed stays in.
#[tokio::test]
async fn a_run_can_be_ended_by_hand_once_the_window_is_over() {
    let table = Table::new(3);
    let order = [0, 1, 2];
    let (mut opened, ring) = table.opened(&order).await;
    let (mut committed, _) = table.committed(&order).await;
    let end = ring.window_ends_at();
    for run in [&mut opened[0], &mut committed[0]] {
        let was = run.state();
        let refused = run.cancel(9, end - 1);
        assert!(
            matches!(refused, Err(RingRunError::OutOfOrder(_))),
            "{refused:?}"
        );
        assert_eq!(run.state(), was);
        // The ring is over for the instance as well: there is nothing to tell it.
        assert!(run.cancel(9, end).expect("cancel").is_empty());
        assert_eq!(run.state(), RingState::Partial);
        assert!(run.finished());
        assert!(run.cancel(9, end).is_err(), "only once");
    }
}

/// A cancel that could not be saved leaves nothing of itself in the run: what we owe and wait for
/// is there again, and it can be asked for once more.
#[tokio::test]
async fn a_cancel_that_was_not_saved_leaves_no_trace_in_the_run() {
    let table = Table::new(3);
    let order = [0, 1, 2];
    let (mut opened, ring) = table.opened(&order).await;
    let (mut committed, _) = table.committed(&order).await;
    let mut seated = table.seated().await;
    let end = ring.window_ends_at();
    // The last member opens, and the first one waits for that channel to confirm.
    let out = opened[2].tick(&table.members[2].node, NOW).await;
    let report = Table::relayed(&out.expect("tick").remove(0));
    let reported = table.deliver(&mut opened[0], 0, report).await;
    reported.expect("report");
    let waits = opened[0].tick(&table.members[0].node, NOW).await;
    waits.expect("tick");
    assert!(opened[0].waiting_on().is_some());
    for (run, at) in [
        (&mut seated[0], NOW),
        (&mut committed[0], end),
        (&mut opened[0], end),
    ] {
        run.set_unsent(vec![ring_wire::cancel(table.order_id, 1)]);
        let shown = |run: &RingRun| {
            let waiting_on = run.waiting_on().map(str::to_string);
            (run.to_json().expect("json"), waiting_on)
        };
        let before = shown(run);
        // Asked for twice: neither leaves anything behind.
        for _ in 0..2 {
            let kept = run.before_cancel();
            run.cancel(9, at).expect("cancel");
            assert_ne!(shown(run), before);
            run.cancel_not_saved(kept);
            assert_eq!(shown(run), before);
        }
    }
}

/// A member whose roster never came learns from the closing report that the ring is over.
#[tokio::test]
async fn a_closing_report_ends_a_member_that_never_got_the_roster() {
    let table = Table::new(3);
    let ring = table.roster(&[0, 1, 2]).validate().expect("ring");
    let mut runs = table.seated().await;
    let closed = table.closes(&ring, vec![], vec![]);
    table
        .deliver(&mut runs[1], 1, closed)
        .await
        .expect("closed");
    assert_eq!(runs[1].state(), RingState::Canceled);
    assert!(restarted(runs.remove(1)).finished());
}

/// The instance dates the roster, and with it the end of the window. A member does not commit to
/// one dated ahead of its clock: with a date far off it could be told to open months later.
#[tokio::test]
async fn a_roster_dated_ahead_gets_no_commit_before_its_time() {
    let table = Table::new(3);
    let ahead = mostro_core::node_binding::MAX_FUTURE_SKEW_SECS;
    let roster = |at: u64| RingIncoming::Roster {
        order_id: table.order_id,
        roster: RingRoster::from_seats(
            table.terms(),
            table.members.iter().map(Member::seat).collect(),
            at,
        )
        .expect("roster"),
    };
    let mut runs = table.seated().await;
    // Clocks differ a little.
    let out = table.deliver(&mut runs[0], 0, roster(NOW + ahead)).await;
    assert_eq!(out.expect("roster").len(), 1, "our commit");

    let run = &mut runs[1];
    let early = roster(NOW + ahead + 1);
    let refused = table.deliver(run, 1, early.clone()).await;
    assert!(
        matches!(refused, Err(RingRunError::OutOfOrder(_))),
        "{refused:?}"
    );
    assert_eq!(run.state(), RingState::Seated);
    assert!(run.waiting_on().expect("a reason").contains("clock"));
    // It is looked at again: a clock that was behind is set right.
    let out = table.deliver_at(run, 1, early, NOW + 1).await;
    assert_eq!(out.expect("roster").len(), 1, "our commit");
    assert_eq!(run.waiting_on(), None);

    // The member is free to leave meanwhile.
    let far = roster(NOW + 365 * 86_400);
    let refused = table.deliver(&mut runs[2], 2, far).await;
    assert!(matches!(refused, Err(RingRunError::OutOfOrder(_))));
    assert_eq!(runs[2].cancel(9, NOW).expect("cancel").len(), 1);
}

/// A ring opens in the first half of its window or not at all. A member that gets the roster
/// later does not commit, and locks no bond.
#[tokio::test]
async fn a_roster_that_comes_too_late_gets_no_commit() {
    let table = Table::bonded(3);
    let roster = table.roster(&[0, 1, 2]);
    let ring = roster.validate().expect("ring");
    let half = NOW + table.window_secs / 2;
    let incoming = || RingIncoming::Roster {
        order_id: table.order_id,
        roster: roster.clone(),
    };
    for late in [half, ring.window_ends_at(), ring.window_ends_at() + 86_400] {
        let mut run = table.seated().await.remove(0);
        // Whatever our node would say: it is not asked.
        let fail = |lists| table.world.lock().expect("world").fail_channel_lists = lists;
        fail(1);
        let refused = table.deliver_at(&mut run, 0, incoming(), late).await;
        fail(0);
        assert!(
            matches!(refused, Err(RingRunError::NoCommit(_))),
            "{refused:?}"
        );
        assert_eq!(run.state(), RingState::Canceled);
        assert!(run.finished());
        let bond = table.bond_invoice(&ring, &table.house, BOND, 300, 7).await;
        assert!(table.deliver_at(&mut run, 0, bond, late).await.is_err());
        run.tick(&table.members[0].node, late).await.expect("tick");
        assert_eq!(table.payments(), 0);
    }
    // Nor one that comes in time, when our node answers what we ask it only after that.
    let takes = |time| table.world.lock().expect("world").channel_lists_take = time;
    let mut run = table.seated().await.remove(0);
    takes(std::time::Duration::from_secs(1));
    let refused = table.deliver_at(&mut run, 0, incoming(), half - 1).await;
    takes(std::time::Duration::ZERO);
    assert!(
        matches!(refused, Err(RingRunError::NoCommit(_))),
        "{refused:?}"
    );
    assert!(run.finished() && run.ring().is_none());

    let mut run = table.seated().await.remove(0);
    let out = table.deliver_at(&mut run, 0, incoming(), half - 1).await;
    assert_eq!(out.expect("roster").len(), 1, "our commit");
    // The roster we committed to may come again at any time.
    let out = table
        .deliver_at(&mut run, 0, incoming(), ring.window_ends_at() + 1)
        .await;
    assert!(out.expect("the same roster").is_empty());
    assert_eq!(run.state(), RingState::Committed);
}

/// The relays can take a while over a step: to take what the run still owes, and to give what waits
/// for it. That counts too. A member does not commit when half of the window is over by then, nor
/// does it open its channel when the window is.
#[tokio::test]
async fn the_time_the_relays_take_over_a_step_counts() {
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::time::Duration;

    use nostr_sdk::local_relay::{
        LocalRelay, QueryPolicy, QueryPolicyResult, WritePolicy, WritePolicyResult,
    };
    use nostr_sdk::prelude::{Event, Filter};

    use crate::lease::link::Link;
    use crate::relay::publish;
    use crate::ring::link::step;
    use crate::ring::store::RingStore;

    /// Takes this long over every event it is sent and every question.
    #[derive(Debug, Clone, Copy)]
    struct Slow(Duration);

    impl WritePolicy for Slow {
        fn admit_event<'a>(
            &'a self,
            _event: &'a Event,
            _addr: &'a SocketAddr,
        ) -> Pin<Box<dyn Future<Output = WritePolicyResult> + Send + 'a>> {
            Box::pin(async {
                tokio::time::sleep(self.0).await;
                WritePolicyResult::Accept
            })
        }
    }

    impl QueryPolicy for Slow {
        fn admit_query<'a>(
            &'a self,
            _query: &'a mut Filter,
            _addr: &'a SocketAddr,
        ) -> Pin<Box<dyn Future<Output = QueryPolicyResult> + Send + 'a>> {
            Box::pin(async {
                tokio::time::sleep(self.0).await;
                QueryPolicyResult::Accept
            })
        }
    }

    // Only the two together take a whole second.
    let slow = Slow(Duration::from_millis(600));
    let relay = LocalRelay::builder()
        .write_policy(slow)
        .query_policy(slow)
        .build();
    relay.run().await.expect("relay");
    let relays = [relay.url().await.to_string()];

    // Member 0's run after a step that begins at `now`, with a message it still owes.
    let stepped = async |table: &Table, mut run: RingRun, now: u64| {
        let (member, instance) = (&table.members[0], table.instance.public_key());
        let name = format!("bipnip-ring-slow-{}", table.order_id);
        let dir = std::env::temp_dir().join(name);
        let store = RingStore::open(&dir).expect("store");
        let (identity, trade) = (member.identity.clone(), member.trade.clone());
        let mut link = Link::connect(&relays, identity, trade, instance, 0, 0)
            .await
            .expect("link");
        let (_, owed) = RingRun::create(instance, table.offer(3), 1, 7, 2, None);
        run.set_unsent(vec![owed]);
        let report = step(&mut run, &mut link, &member.node, &store, now).await;
        let _ = std::fs::remove_dir_all(&dir);
        report.expect("step");
        run
    };
    let after_the_roster = async |now: u64| {
        let table = Table::new(3);
        let run = table.seated().await.remove(0);
        let roster = Message::new_order(
            Some(table.order_id),
            None,
            None,
            Action::RingRoster,
            Some(Payload::Ring(RingPayload::Roster(table.roster(&[0, 1, 2])))),
        );
        let to = table.members[0].trade.public_key();
        let event = lease_wire::seal_for_peer(&roster, &table.instance, to).expect("seal");
        publish(&event, &relays).await.expect("publish");
        stepped(&table, run, now).await.state()
    };
    let opens = async |now: u64| {
        let table = Table::new(3);
        let run = table.opened(&[0, 1, 2]).await.0.remove(0);
        stepped(&table, run, now).await;
        table.world.lock().expect("world").opens_asked
    };

    let window = Table::new(3).window_secs;
    let (half, end) = (NOW + window / 2, NOW + window);
    let (in_time, late, opened, over) = tokio::join!(
        after_the_roster(half - 60),
        after_the_roster(half - 1),
        opens(end - 60),
        opens(end - 1),
    );
    assert_eq!((in_time, late), (RingState::Committed, RingState::Canceled));
    assert_eq!((opened, over), (1, 0));
}

/// A step of member 0's run in which the roster comes in, behind the daemon's guard, which lets it
/// open only to `allowed`: the run after it, and the problems it told of. There is no relay, so a
/// commit it made is still owed.
async fn guarded_step(table: &Table, allowed: Vec<String>, name: &str) -> (RingRun, Vec<String>) {
    use nostr_sdk::prelude::Client;

    use crate::daemon::policy::{Ask, Grant, Guard, PolicyStore};
    use crate::lease::link::Link;
    use crate::ring::link::step;
    use crate::ring::store::RingStore;

    let dir = std::env::temp_dir().join(format!("bipnip-ring-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = RingStore::open(&dir).expect("store");
    let grants = PolicyStore::open(&dir).expect("store");
    let policy = crate::config::PolicyConfig {
        allowed_peers: allowed,
        ..Default::default()
    };
    let grant = Grant::new("ring-01".into(), NOW, Ask::default(), false);
    let own = &table.members[0];
    let guard = Guard::new(&own.node, &grants, &policy, grant);
    let mut run = table.seated().await.remove(0);
    let roster = Message::new_order(
        Some(table.order_id),
        None,
        None,
        Action::RingRoster,
        Some(Payload::Ring(RingPayload::Roster(table.roster(&[0, 1, 2])))),
    );
    let event = lease_wire::seal_for_peer(&roster, &table.instance, own.trade.public_key());
    let mut link = Link::shared(
        Client::default(),
        own.identity.clone(),
        own.trade.clone(),
        table.instance.public_key(),
        0,
    );
    link.deliver(vec![event.expect("seal")], true);
    let report = step(&mut run, &mut link, &guard, &store, NOW).await;
    let _ = std::fs::remove_dir_all(&dir);
    (run, report.expect("step").problems)
}

/// With `allowed_peers` set, a member asks before it commits whether it may open to the next
/// member: once it committed, a channel it is not allowed to open fails the ring for the others,
/// and costs it its bond.
#[tokio::test]
async fn a_member_commits_only_where_it_may_open() {
    let table = Table::bonded(3);
    let id = |i: usize| table.members[i].node.id();
    // Member 0 opens to member 1 and receives from member 2.
    let (run, problems) = guarded_step(&table, vec![id(2)], "unlisted").await;
    assert_eq!(run.state(), RingState::Canceled);
    assert!(run.finished() && run.unsent().is_empty());
    let [why] = problems.as_slice() else {
        panic!("expected one problem, got {problems:?}");
    };
    assert!(why.contains("allowed_peers"), "{why}");
    // The member before us need not be on the list, and an empty list means any node.
    for (allowed, name) in [(vec![id(1)], "listed"), (vec![], "any")] {
        let (run, _) = guarded_step(&table, allowed, name).await;
        assert_eq!(run.state(), RingState::Committed, "{name}");
        let [commit] = run.unsent() else {
            panic!("expected the commit, got {:?}", run.unsent());
        };
        assert_eq!(commit.get_inner_message_kind().action, Action::RingCommit);
    }
}
