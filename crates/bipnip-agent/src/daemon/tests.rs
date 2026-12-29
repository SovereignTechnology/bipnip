//! Two daemons, a relay and a stand-in instance: a whole lease, asked for and followed through
//! the sockets alone. The nodes are the simulator the lease tests use, on the real clock.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mostro_core::lease_message::{LeaseOffer, LeasePayload};
use mostro_core::lease_order::{LeaseOrder, LeaseOrderStatus};
use mostro_core::node_binding::{Action as BindingAction, KIND_NODE_BINDING, Network};
use mostro_core::prelude::{Action, Message, Payload, Peer, unwrap_message_nip44};
use mostro_core::ring_order::{RingOrder, RingOrderStatus};
use mostro_core::rules::Rules;
use nostr_sdk::local_relay::MockRelay;
use nostr_sdk::prelude::{
    Client, EventBuilder, EventId, Filter, FinalizeEvent, Keys, Kind, PublicKey, Tag, Timestamp,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use uuid::Uuid;

use super::policy::{Ask, Parked, PolicyStore};
use super::server::serve;
use super::session::{KIND_WEB_REQUEST, START_EVERY_SECS};
use crate::binding::make_binding_event;
use crate::config::Config;
use crate::keys::Wallet;
use crate::lease::tests::{Node, World, secret};
use crate::lease_wire;
use crate::relay::{connected, fetch_lease_order, publish};
use crate::secretfile;

const POLL: Duration = Duration::from_millis(100);

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
}

/// The part of an instance a lease needs: it publishes the offer as an order and relays.
struct Instance {
    keys: Keys,
    client: Client,
    done: HashSet<EventId>,
    order_id: Uuid,
    seller: Option<PublicKey>,
    buyer: Option<PublicKey>,
}

impl Instance {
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

    async fn step(&mut self) {
        let filter = Filter::new()
            .kind(Kind::PrivateDirectMessage)
            .pubkey(self.keys.public_key());
        let events = self
            .client
            .fetch_events(filter)
            .timeout(Duration::from_secs(5))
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
            let relayed = Message::new_order(
                Some(self.order_id),
                None,
                None,
                kind.action.clone(),
                kind.payload.clone(),
            );
            match kind.action {
                Action::LeaseOffer => {
                    // Only the first offer becomes the order; a second one is not answered.
                    if self.seller.is_some() {
                        continue;
                    }
                    let Some(Payload::Lease(LeasePayload::Offer(offer))) = &kind.payload else {
                        panic!("an offer without its terms");
                    };
                    let order =
                        LeaseOrder::from_offer(self.order_id, LeaseOrderStatus::Pending, offer)
                            .expect("order")
                            .to_event_builder()
                            .finalize(&self.keys)
                            .expect("sign");
                    self.client.send_event(&order).await.expect("publish");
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
                    self.send(seller, self.peer_key(opened.sender)).await;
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

/// One agent: its directory, its configuration and what its daemon is made from.
struct Agent {
    config: Config,
    mnemonic: String,
    node_secret: u8,
}

impl Agent {
    fn new(name: &str, relay: &str, instance: &PublicKey, policy: &str, node_secret: u8) -> Self {
        Self::with(name, relay, instance, policy, node_secret, "")
    }

    /// An agent whose configuration ends with `more` (another section).
    fn with(
        name: &str,
        relay: &str,
        instance: &PublicKey,
        policy: &str,
        node_secret: u8,
        more: &str,
    ) -> Self {
        let dir = std::env::temp_dir().join(format!("bipnip-daemon-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        secretfile::create_private_dir(&dir).expect("dir");
        let config = Config::parse(&format!(
            "network = \"regtest\"\ndata_dir = \"{}\"\nrelays = [\"{relay}\"]\n\n\
             [instance]\npubkey = \"{}\"\npow = 0\n\n[policy]\n{policy}\n{more}",
            dir.display(),
            instance.to_hex()
        ))
        .expect("config");
        Agent {
            config,
            mnemonic: Wallet::generate()
                .expect("wallet")
                .expose_mnemonic()
                .to_string(),
            node_secret,
        }
    }

    fn socket(&self) -> PathBuf {
        self.config.socket_path()
    }

    /// The daemon, as `bipnip-agent run` starts it. Each call is a new start on the same
    /// directory, mnemonic and node.
    async fn run(&self, world: &Arc<Mutex<World>>, tag: &'static str) -> Result<(), String> {
        let node = Node {
            world: world.clone(),
            secret: secret(self.node_secret),
            network: "regtest",
        };
        let wallet = Wallet::from_mnemonic(self.mnemonic.clone()).expect("wallet");
        serve(
            self.config.clone(),
            wallet,
            Box::new(node),
            POLL,
            Box::new(move |line| eprintln!("{tag}: {line}")),
        )
        .await
    }
}

/// One request: every line the daemon answers with.
async fn ask(socket: &Path, method: &str, params: Value) -> Vec<Value> {
    let line = json!({"v": 1, "method": method, "params": params}).to_string();
    send(socket, &line).await
}

/// One line sent as it is: every line the daemon answers with.
async fn send(socket: &Path, line: &str) -> Vec<Value> {
    let mut stream = None;
    for _ in 0..100 {
        match UnixStream::connect(socket).await {
            Ok(connected) => {
                stream = Some(connected);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    let mut stream = stream.expect("the daemon listens");
    stream.write_all(line.as_bytes()).await.expect("write");
    stream.write_all(b"\n").await.expect("write");
    let mut text = String::new();
    stream.read_to_string(&mut text).await.expect("read");
    text.lines()
        .map(|line| serde_json::from_str(line).expect("a JSON line"))
        .collect()
}

/// The result of a request that must work.
async fn ok(socket: &Path, method: &str, params: Value) -> Value {
    let lines = ask(socket, method, params).await;
    let last = lines.last().expect("a final line").clone();
    assert_eq!(last["ok"], json!(true), "{method}: {last}");
    last["result"].clone()
}

/// The error of a request that must fail.
async fn error(socket: &Path, method: &str, params: Value) -> Value {
    let lines = ask(socket, method, params).await;
    let last = lines.last().expect("a final line").clone();
    assert_eq!(last["ok"], json!(false), "{method}: {last}");
    last["error"].clone()
}

/// A page's request, signed with its session key: for `agent` when given, made at `at`.
fn signed(page: &Keys, agent: Option<PublicKey>, method: &str, params: Value, at: u64) -> String {
    let content = json!({"v": 1, "method": method, "params": params}).to_string();
    let nonce = Uuid::new_v4().simple().to_string();
    let mut builder = EventBuilder::new(Kind::from(KIND_WEB_REQUEST), content)
        .tag(Tag::parse(["nonce", nonce.as_str()]).expect("tag"))
        .custom_created_at(Timestamp::from_secs(at));
    if let Some(agent) = agent {
        builder = builder.tag(Tag::public_key(agent));
    }
    serde_json::to_string(&builder.finalize(page).expect("sign")).expect("json")
}

/// The final line of a page's request, made now.
async fn page_ask(
    door: &Path,
    page: &Keys,
    agent: Option<PublicKey>,
    method: &str,
    params: Value,
) -> Value {
    let lines = send(door, &signed(page, agent, method, params, unix_now())).await;
    lines.last().expect("a final line").clone()
}

/// The result of a page's request that must work.
async fn page_ok(
    door: &Path,
    page: &Keys,
    agent: Option<PublicKey>,
    method: &str,
    params: Value,
) -> Value {
    let last = page_ask(door, page, agent, method, params).await;
    assert_eq!(last["ok"], json!(true), "{method}: {last}");
    last["result"].clone()
}

/// The error of a page's request that must fail.
async fn page_error(
    door: &Path,
    page: &Keys,
    agent: Option<PublicKey>,
    method: &str,
    params: Value,
) -> Value {
    let last = page_ask(door, page, agent, method, params).await;
    assert_eq!(last["ok"], json!(false), "{method}: {last}");
    last["error"].clone()
}

/// The node binding events (kind 31735) the relay holds, by id.
async fn bindings(url: &str) -> Vec<EventId> {
    let client = connected(&[url.to_string()]).await.expect("connect");
    let events = client
        .fetch_events(Filter::new().kind(Kind::Custom(KIND_NODE_BINDING)))
        .timeout(Duration::from_secs(5))
        .await
        .expect("fetch");
    client.shutdown().await;
    events.iter().map(|event| event.id).collect()
}

/// The state of the one lease run an agent has stored.
async fn lease_state(socket: &Path) -> Option<String> {
    let listed = ok(socket, "lease.list", Value::Null).await;
    let runs = listed["runs"].as_array().expect("runs");
    assert!(runs.len() <= 1, "one lease at most: {listed}");
    runs.first()
        .and_then(|run| run["state"].as_str())
        .map(str::to_string)
}

async fn wait_for_state(socket: &Path, wanted: &str, world: &Arc<Mutex<World>>) {
    for _ in 0..300 {
        // Blocks arrive: whatever channel is open gets its confirmations.
        for channel in world.lock().expect("world").channels.iter_mut() {
            channel.confirmations = 3;
        }
        if lease_state(socket).await.as_deref() == Some(wanted) {
            return;
        }
        tokio::time::sleep(POLL).await;
    }
    panic!(
        "the run never reached {wanted}; it is at {:?}",
        lease_state(socket).await
    );
}

const OFFER: &str = r#"{"min_capacity_sat": 500000, "max_capacity_sat": 1000000,
    "duration_blocks": 4320, "fee_base_sat": 1000, "fee_ppm": 2500, "feerate_sat_vb": 2}"#;

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_is_asked_for_approved_and_carried_through_a_restart_by_the_sockets_alone() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let world = Arc::new(Mutex::new(World::default()));
    world.lock().expect("world").clock = Some(unix_now());
    let mut instance = Instance {
        keys: Keys::generate(),
        client: connected(std::slice::from_ref(&url))
            .await
            .expect("connect"),
        done: HashSet::new(),
        order_id: Uuid::new_v4(),
        seller: None,
        buyer: None,
    };
    let instance_key = instance.keys.public_key();
    let order_id = instance.order_id.to_string();
    // The instance works beside the daemons for the whole test. It can be held still, so that
    // the daemons are stopped at a moment when nothing is half relayed.
    let paused = Arc::new(AtomicBool::new(false));
    let relaying = {
        let paused = paused.clone();
        tokio::spawn(async move {
            loop {
                if !paused.load(Ordering::SeqCst) {
                    instance.step().await;
                }
                tokio::time::sleep(POLL).await;
            }
        })
    };
    // The seller may run one lease but has no capacity allowance: its offer needs a person.
    let seller = Agent::new("seller", &url, &instance_key, "max_runs = 1", 1);
    // The buyer may spend 3000 sat on a lease without being asked.
    let buyer = Agent::new(
        "buyer",
        &url,
        &instance_key,
        "max_runs = 1\nmax_fee_per_lease_sat = 3000\nmax_fee_per_day_sat = 5000",
        2,
    );
    let offer: Value = serde_json::from_str(OFFER).expect("offer");

    // Until the lease is taken.
    let first_half = async {
        let status = ok(&seller.socket(), "status", Value::Null).await;
        assert_eq!(status["network"], json!("regtest"));
        assert_eq!(status["runs"]["under_way"], json!(0));
        assert_eq!(
            status["instances"][0]["pubkey"],
            json!(instance_key.to_hex())
        );

        // Over the seller's limits: parked, nothing stored, nothing sent.
        let parked = error(&seller.socket(), "lease.offer", offer.clone()).await;
        assert_eq!(parked["code"], json!("needs-approval"), "{parked}");
        assert!(
            parked["message"]
                .as_str()
                .is_some_and(|m| m.contains("max_capacity_per_day_sat")),
            "{parked}"
        );
        let first = parked["approval"].as_str().expect("its name").to_string();
        assert_eq!(lease_state(&seller.socket()).await, None);
        // Nor published: the node's binding links it to the agent's identity in public, so it
        // waits until the offer is allowed.
        assert_eq!(bindings(&url).await, Vec::new());
        // Asked twice, parked twice; one is denied.
        let again = error(&seller.socket(), "lease.offer", offer.clone()).await;
        let second = again["approval"].as_str().expect("its name").to_string();
        let waiting = ok(&seller.socket(), "approvals", Value::Null).await;
        assert_eq!(waiting["approvals"].as_array().map(Vec::len), Some(2));
        assert_eq!(
            waiting["approvals"][0]["ask"]["capacity_sat"],
            json!(1_000_000)
        );
        ok(&seller.socket(), "deny", json!({"approval": second})).await;
        let gone = error(&seller.socket(), "approve", json!({"approval": second})).await;
        assert_eq!(gone["code"], json!("not-found"));
        // Approved: the offer goes out as it was shown.
        let started = ok(&seller.socket(), "approve", json!({"approval": first})).await;
        assert_eq!(started["role"], json!("seller"));
        // A run is told in numbers too: what the seller offered.
        assert_eq!(started["offered"]["max_capacity_sat"], json!(1_000_000));
        assert_eq!(started["offered"]["fee_ppm"], json!(2500));
        let published = bindings(&url).await;
        assert_eq!(
            published.len(),
            1,
            "the binding goes out with the approved offer"
        );
        let waiting = ok(&seller.socket(), "approvals", Value::Null).await;
        assert_eq!(waiting["approvals"], json!([]));
        wait_for_state(&seller.socket(), "open", &world).await;
        // One run is all the seller may have under way.
        let full = error(&seller.socket(), "lease.offer", offer.clone()).await;
        assert!(
            full["message"]
                .as_str()
                .is_some_and(|m| m.contains("max_runs")),
            "{full}"
        );
        // Parked again, so its binding is not published again either.
        assert_eq!(bindings(&url).await, published);

        // The buyer sees the order and what taking it costs.
        let orders = ok(&buyer.socket(), "orders", json!({"kind": "lease"})).await;
        assert_eq!(orders["orders"][0]["order_id"], json!(order_id));
        assert_eq!(orders["orders"].as_array().map(Vec::len), Some(1));
        let rings = ok(&buyer.socket(), "orders", json!({"kind": "ring"})).await;
        assert_eq!(rings["orders"], json!([]));
        // With the sellers' records: this seller has none yet, and says so in numbers.
        let recorded = ok(
            &buyer.socket(),
            "orders",
            json!({"kind": "lease", "records": true}),
        )
        .await;
        assert_eq!(recorded["orders"][0]["seller_record"]["kept"], json!(0));
        assert_eq!(recorded["orders"][0]["seller_record"]["subjects"], json!(0));
        assert!(recorded.get("records_failed").is_none(), "{recorded}");
        assert_eq!(recorded["records_complete"], json!(true));
        // A named instance that is not configured is refused before anything is read.
        let elsewhere = error(
            &buyer.socket(),
            "orders",
            json!({"instance": Keys::generate().public_key().to_hex()}),
        )
        .await;
        assert_eq!(elsewhere["code"], json!("not-found"));
        // A million sat would cost 3500 in fees: over the buyer's limit, so parked, and denied.
        let dear = error(
            &buyer.socket(),
            "lease.take",
            json!({"order_id": order_id, "capacity_sat": 1_000_000}),
        )
        .await;
        assert_eq!(dear["code"], json!("needs-approval"), "{dear}");
        assert!(
            dear["message"]
                .as_str()
                .is_some_and(|m| m.contains("max_fee_per_lease_sat")),
            "{dear}"
        );
        ok(
            &buyer.socket(),
            "deny",
            json!({"approval": dear["approval"]}),
        )
        .await;
        assert_eq!(lease_state(&buyer.socket()).await, None);
        // 600000 sat cost 2500: within the limits, so it starts at once. The instance is held
        // still first: the take stays on the relay until the daemons are back.
        paused.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let lines = ask(
            &buyer.socket(),
            "lease.take",
            json!({"order_id": order_id, "capacity_sat": 600_000}),
        )
        .await;
        assert_eq!(
            lines.first().map(|line| &line["status"]),
            Some(&json!("started"))
        );
        let taken = lines.last().expect("final");
        assert_eq!(taken["ok"], json!(true), "{taken}");
        assert_eq!(taken["result"]["role"], json!("buyer"));
        // The lease in numbers: what it buys, what it costs, and from whom.
        let terms = &taken["result"]["terms"];
        assert_eq!(terms["capacity_sat"], json!(600_000));
        assert_eq!(terms["fee_sat"], json!(2_500));
        assert_eq!(terms["duration_blocks"], json!(4320));
        assert_eq!(terms["peer"], orders["orders"][0]["seller_node"], "{taken}");
        // What is not a request does nothing.
        let bad = error(&buyer.socket(), "wallet.dump", Value::Null).await;
        assert_eq!(bad["code"], json!("bad-request"));
        let missing = error(&buyer.socket(), "lease.cancel", json!({"run": "buyer-00"})).await;
        assert_eq!(missing["code"], json!("not-found"));
        // A cancel that cannot be saved has not happened: it can be asked for again, and the lease
        // goes on after the restart. A directory in the file's place makes the save fail.
        let run = taken["result"]["run"].as_str().expect("a run").to_string();
        let file = (buyer.config.leases_dir()).join(format!("{run}.json"));
        let aside = file.with_extension("aside");
        std::fs::rename(&file, &aside).expect("aside");
        std::fs::create_dir(&file).expect("in its place");
        let watch = UnixStream::connect(&buyer.socket()).await.expect("watch");
        let mut watch = BufReader::new(watch).lines();
        watch
            .get_mut()
            .write_all(b"{\"v\":1,\"method\":\"watch\"}\n")
            .await
            .expect("write");
        // First the run as it is, then the word that this connection watches.
        for status in ["run", "watching"] {
            let line = watch.next_line().await.expect("read").expect("a line");
            let line: Value = serde_json::from_str(&line).expect("a JSON line");
            assert_eq!(line["status"], json!(status), "{line}");
        }
        for _ in 0..2 {
            let unsaved = error(&buyer.socket(), "lease.cancel", json!({"run": run})).await;
            assert_eq!(unsaved["code"], json!("internal"), "{unsaved}");
        }
        std::fs::remove_dir(&file).expect("away");
        std::fs::rename(&aside, &file).expect("back");
        // It is not known then what is on disk, so the run is stopped until then, and says why.
        let listed = ok(&buyer.socket(), "lease.list", Value::Null).await;
        let why = listed["runs"][0]["halted"].as_str().unwrap_or_default();
        assert!(why.contains("cannot be saved"), "{listed}");
        // Who watches is told that too, once.
        let mut problems = Vec::new();
        while let Ok(line) = tokio::time::timeout(POLL * 5, watch.next_line()).await {
            let line = line.expect("read").expect("a line");
            let line: Value = serde_json::from_str(&line).expect("a JSON line");
            if line["status"] == json!("problem") {
                problems.push(line);
            }
        }
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert_eq!(problems[0]["run"], json!(run), "{problems:?}");
        assert_eq!(problems[0]["problem"], json!(why), "{problems:?}");
    };
    tokio::select! {
        end = seller.run(&world, "seller") => panic!("the seller's daemon ended: {end:?}"),
        end = buyer.run(&world, "buyer") => panic!("the buyer's daemon ended: {end:?}"),
        () = first_half => {}
    }
    // The sockets of the daemons that are gone: without them, a client waits for the new ones.
    tokio::time::sleep(Duration::from_millis(200)).await;
    for agent in [&seller, &buyer] {
        let _ = std::fs::remove_file(agent.socket());
    }

    // Both daemons are gone, mid-lease. Started again, they carry the lease on from disk.
    let second_half = async {
        // A watcher is told where the run is and then every change, up to the end.
        let mut watch = UnixStream::connect(&buyer.socket()).await;
        for _ in 0..100 {
            if watch.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            watch = UnixStream::connect(&buyer.socket()).await;
        }
        let mut watch = BufReader::new(watch.expect("the daemon listens again"));
        watch
            .get_mut()
            .write_all(b"{\"v\":1,\"method\":\"watch\"}\n")
            .await
            .expect("write");
        // Both daemons took their run up again; now the take is relayed.
        assert_eq!(lease_state(&seller.socket()).await.as_deref(), Some("open"));
        assert_eq!(
            lease_state(&buyer.socket()).await.as_deref(),
            Some("taking")
        );
        paused.store(false, Ordering::SeqCst);
        // A channel the two nodes never set up: confirmed, but never active. The buyer waits on
        // it, and its listing says on what, though that is not stored with the run (#92).
        let mut listed = Value::Null;
        for _ in 0..300 {
            for channel in world.lock().expect("world").channels.iter_mut() {
                channel.confirmations = 3;
                channel.stalled = true;
            }
            listed = ok(&buyer.socket(), "lease.list", Value::Null).await;
            if listed["runs"][0]["waiting_on"] == json!("it is not active yet") {
                break;
            }
            tokio::time::sleep(POLL).await;
        }
        assert_eq!(listed["runs"][0]["state"], json!("verifying"), "{listed}");
        assert_eq!(
            listed["runs"][0]["waiting_on"],
            json!("it is not active yet"),
            "{listed}"
        );
        for channel in world.lock().expect("world").channels.iter_mut() {
            channel.stalled = false;
        }
        wait_for_state(&buyer.socket(), "active", &world).await;
        wait_for_state(&seller.socket(), "active", &world).await;
        let mut seen = Vec::new();
        loop {
            let mut line = String::new();
            let read = tokio::time::timeout(Duration::from_secs(10), watch.read_line(&mut line))
                .await
                .expect("the watcher is told in time")
                .expect("read");
            assert!(
                read > 0,
                "the watch ended before the lease was active: {seen:?}"
            );
            let line: Value = serde_json::from_str(&line).expect("a JSON line");
            let done = line["status"] == json!("run") && line["state"] == json!("active");
            seen.push(line);
            if done {
                break;
            }
        }
        assert!(seen.iter().any(|line| line["status"] == json!("watching")));

        // A lease that is active, with all of its fee paid upfront, is only watched: it is not
        // under way (it holds no slot), and its fee counts against the day.
        tokio::time::sleep(POLL * 3).await;
        let status = ok(&buyer.socket(), "status", Value::Null).await;
        assert_eq!(status["runs"]["under_way"], json!(0), "{status}");
        assert_eq!(status["last_day"]["fee_sat"], json!(2_500));
        let status = ok(&seller.socket(), "status", Value::Null).await;
        assert_eq!(status["last_day"]["capacity_sat"], json!(1_000_000));
        let listed = ok(&seller.socket(), "lease.list", Value::Null).await;
        assert_eq!(listed["runs"][0]["finished"], json!(false));
        assert_eq!(listed["runs"][0]["watching"], json!(true));
        assert_eq!(listed["runs"][0]["under_way"], json!(false));
        assert_eq!(status["runs"]["watching"], json!(1), "{status}");
        assert_eq!(listed["runs"][0]["order_id"], json!(order_id));
    };
    tokio::select! {
        end = seller.run(&world, "seller") => panic!("the seller's daemon ended: {end:?}"),
        end = buyer.run(&world, "buyer") => panic!("the buyer's daemon ended: {end:?}"),
        () = second_half => {}
    }
    assert!(!relaying.is_finished(), "the stand-in instance stopped");
    relaying.abort();

    let stored = |agent: &Agent, prefix: &str| {
        std::fs::read_dir(agent.config.leases_dir())
            .expect("leases")
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .find_map(|name| {
                name.strip_suffix(".json")
                    .filter(|stem| stem.starts_with(prefix))
                    .map(str::to_string)
            })
            .expect("the stored run")
    };
    // The buyer keeps the key that the seller's node was bound to when it took the order.
    let taken = format!("{}.json", stored(&buyer, "buyer-"));
    let taken = std::fs::read_to_string(buyer.config.leases_dir().join(taken)).expect("read");
    let taken: Value = serde_json::from_str(&taken).expect("json");
    let identity = Wallet::from_mnemonic(seller.mnemonic.clone())
        .expect("wallet")
        .liquidity()
        .expect("identity");
    assert_eq!(
        taken["seller_key"],
        json!(identity.public_key().to_hex()),
        "the run's record"
    );

    // What each run did with its node is what it was granted, to the satoshi.
    let grants = |agent: &Agent, prefix: &str| {
        let store = PolicyStore::open(&agent.config.policy_dir()).expect("store");
        let run = stored(agent, prefix);
        store.grant(&run).expect("read").expect("the run's grant")
    };
    let sold = grants(&seller, "seller-");
    assert!(sold.approved);
    assert_eq!(sold.opened_sat, 600_000);
    assert!(sold.paid.is_empty());
    let bought = grants(&buyer, "buyer-");
    assert!(!bought.approved);
    assert_eq!(bought.ask.fee_sat, 2_500);
    assert_eq!(bought.opened_sat, 0);
    assert_eq!(
        bought.paid.iter().map(|paid| paid.msat).collect::<Vec<_>>(),
        vec![2_500_000]
    );
    let world = world.lock().expect("world");
    assert_eq!(world.channels.len(), 1);
    assert_eq!(world.channels[0].capacity_sat, 600_000);
    assert_eq!(world.payments.len(), 1);
}

/// The engine lets go of a canceled run at once, although no round steps any other run.
#[tokio::test(flavor = "multi_thread")]
async fn a_canceled_run_is_not_listed_as_under_way() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let world = Arc::new(Mutex::new(World::default()));
    world.lock().expect("world").clock = Some(unix_now());
    let mut instance = Instance {
        keys: Keys::generate(),
        client: connected(std::slice::from_ref(&url))
            .await
            .expect("connect"),
        done: HashSet::new(),
        order_id: Uuid::new_v4(),
        seller: None,
        buyer: None,
    };
    let agent = Agent::new("let-go", &url, &instance.keys.public_key(), "", 5);
    let offer: Value = serde_json::from_str(OFFER).expect("offer");
    let checks = async {
        let parked = error(&agent.socket(), "lease.offer", offer).await;
        let approval = json!({"approval": parked["approval"]});
        let started = ok(&agent.socket(), "approve", approval).await;
        // The stand-in instance takes the offer; it knows no cancel, so it is gone by then.
        let socket = agent.socket();
        let taking = async {
            loop {
                instance.step().await;
                tokio::time::sleep(POLL).await;
            }
        };
        tokio::select! {
            () = taking => {}
            () = wait_for_state(&socket, "open", &world) => {}
        }
        let run = json!({"run": started["run"]});
        let canceled = ok(&agent.socket(), "lease.cancel", run).await;
        assert_eq!(canceled["state"], json!("canceled"), "{canceled}");
        let listed = ok(&agent.socket(), "lease.list", Value::Null).await;
        assert_eq!(listed["runs"][0]["finished"], json!(true), "{listed}");
        assert_eq!(listed["runs"][0]["under_way"], json!(false), "{listed}");
    };
    tokio::select! {
        end = agent.run(&world, "let-go") => panic!("the daemon ended: {end:?}"),
        () = checks => {}
    }
}

/// An approval is spent when its run starts, not when somebody tries to start it.
/// `sent` says of a cancel whether a relay took its message for the instance. A ring whose window
/// is over has none: there is nothing to tell any more.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_says_whether_a_message_went_out() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let (instance, runs) = crate::ring::tests::filling_and_over(unix_now()).await;
    let agent = Agent::new("ring-cancel", &url, &instance, "", 1);
    let store = crate::ring::cmd::store(&agent.config).expect("store");
    for run in &runs {
        store.save(run).expect("save");
    }
    let [filling, over] = runs.map(|run| format!("ring-{}", run.store_key()));
    let world = Arc::new(Mutex::new(World::default()));
    let canceled = async {
        for (run, state, sent) in [(filling, "canceled", true), (over, "partial", false)] {
            let result = ok(&agent.socket(), "ring.cancel", json!({"run": run})).await;
            assert_eq!(
                (&result["state"], &result["sent"]),
                (&json!(state), &json!(sent)),
                "{result}"
            );
        }
    };
    tokio::select! {
        end = agent.run(&world, "agent") => panic!("the daemon ended: {end:?}"),
        () = canceled => {}
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_approved_request_that_cannot_start_yet_stays_approvable() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let world = Arc::new(Mutex::new(World::default()));
    world.lock().expect("world").clock = Some(unix_now());
    let instance = Keys::generate().public_key();
    let agent = Agent::new("retry", &url, &instance, "max_runs = 1", 4);
    let offer: Value = serde_json::from_str(OFFER).expect("offer");
    let checks = async {
        let parked = error(&agent.socket(), "lease.offer", offer).await;
        assert_eq!(parked["code"], json!("needs-approval"), "{parked}");
        let approval = json!({"approval": parked["approval"]});

        // No relay takes the node's binding, which goes out before anything else.
        relay.shutdown();
        let failed = error(&agent.socket(), "approve", approval.clone()).await;
        assert_eq!(failed["code"], json!("relay"), "{failed}");
        let message = failed["message"].as_str().unwrap_or_default();
        assert!(message.contains("it still waits"), "{failed}");
        assert_eq!(lease_state(&agent.socket()).await, None);

        // It waits as before, and can still be denied.
        let waiting = ok(&agent.socket(), "approvals", Value::Null).await;
        assert_eq!(waiting["approvals"][0]["approval"], parked["approval"]);
        ok(&agent.socket(), "deny", approval).await;
        let waiting = ok(&agent.socket(), "approvals", Value::Null).await;
        assert_eq!(waiting["approvals"], json!([]));
    };
    tokio::select! {
        end = agent.run(&world, "retry") => panic!("the daemon ended: {end:?}"),
        () = checks => {}
    }
}

/// The person who approves reads the parameters by name. A list names none of them, so it is
/// refused, and so is the approval of one that an earlier agent parked.
#[tokio::test(flavor = "multi_thread")]
async fn parameters_given_as_a_list_are_neither_parked_nor_approved() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let world = Arc::new(Mutex::new(World::default()));
    world.lock().expect("world").clock = Some(unix_now());
    let instance = Keys::generate().public_key();
    let agent = Agent::new("list", &url, &instance, "max_runs = 1", 5);
    // Two years, 1 % of the fee upfront, 100 confirmations, not announced.
    let offer = json!([500_000, 1_000_000, 105_120, 0, 85_000, 2, 1, 100, false]);
    let checks = async {
        let refused = error(&agent.socket(), "lease.offer", offer.clone()).await;
        assert_eq!(refused["code"], json!("bad-request"), "{refused}");
        let waiting = ok(&agent.socket(), "approvals", Value::Null).await;
        assert_eq!(waiting["approvals"], json!([]));

        let store = PolicyStore::open(&agent.config.policy_dir()).expect("store");
        store
            .park(&Parked {
                approval: "ab12".into(),
                at: unix_now(),
                method: "lease.offer".into(),
                params: offer.clone(),
                ask: Ask {
                    capacity_sat: 1_000_000,
                    feerate_sat_vb: 2,
                    sale_ppb_per_block: Some(808),
                    ..Ask::default()
                },
                over: vec!["max_runs".into()],
                session: None,
            })
            .expect("park");
        let approval = json!({"approval": "ab12"});
        let refused = error(&agent.socket(), "approve", approval.clone()).await;
        assert_eq!(refused["code"], json!("bad-request"), "{refused}");
        assert_eq!(lease_state(&agent.socket()).await, None);
        // It still waits, and can be denied.
        let waiting = ok(&agent.socket(), "approvals", Value::Null).await;
        assert_eq!(waiting["approvals"][0]["params"], offer);
        ok(&agent.socket(), "deny", approval).await;
        let waiting = ok(&agent.socket(), "approvals", Value::Null).await;
        assert_eq!(waiting["approvals"], json!([]));
    };
    tokio::select! {
        end = agent.run(&world, "list") => panic!("the daemon ended: {end:?}"),
        () = checks => {}
    }
}

/// A node may take a fee rate of 0 for "not set" and pick one itself, whatever the limit.
#[tokio::test(flavor = "multi_thread")]
async fn a_channel_is_not_promised_at_a_fee_rate_of_zero() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let world = Arc::new(Mutex::new(World::default()));
    world.lock().expect("world").clock = Some(unix_now());
    let instance = Keys::generate().public_key();
    let policy = "max_runs = 4\nmax_capacity_per_day_sat = 5000000\nmax_feerate_sat_vb = 10\n\
                  min_sale_ppb_per_block = 1";
    let agent = Agent::new("feerate", &url, &instance, policy, 6);
    let offer = |feerate: u64| {
        let mut offer: Value = serde_json::from_str(OFFER).expect("offer");
        offer["feerate_sat_vb"] = json!(feerate);
        offer
    };
    let checks = async {
        let ring = json!({"capacity_sat": 300_000, "slots": 3, "feerate_sat_vb": 0});
        let slot = json!({"order_id": Uuid::new_v4().to_string(), "feerate_sat_vb": 0});
        for (method, params) in [
            ("lease.offer", offer(0)),
            ("ring.create", ring),
            ("ring.join", slot),
        ] {
            let refused = error(&agent.socket(), method, params).await;
            assert_eq!(refused["code"], json!("refused"), "{method}: {refused}");
            assert!(
                refused["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("at least 1 sat/vB")),
                "{method}: {refused}"
            );
        }
        // The limit as before: 11 waits for a person, and the lowest rate there is starts.
        let over = error(&agent.socket(), "lease.offer", offer(11)).await;
        assert_eq!(over["code"], json!("needs-approval"), "{over}");
        assert!(
            over["message"]
                .as_str()
                .is_some_and(|m| m.contains("max_feerate_sat_vb")),
            "{over}"
        );
        let started = ok(&agent.socket(), "lease.offer", offer(1)).await;
        assert_eq!(started["role"], json!("seller"));
    };
    tokio::select! {
        end = agent.run(&world, "feerate") => panic!("the daemon ended: {end:?}"),
        () = checks => {}
    }
}

/// Publishes an order again as `instance`, dated `ahead` seconds from now: the newest one counts.
async fn publish_again(client: &Client, instance: &Keys, order: EventBuilder, ahead: u64) {
    let order = order
        .custom_created_at(Timestamp::from_secs(unix_now() + ahead))
        .finalize(instance)
        .expect("sign");
    client.send_event(&order).await.expect("publish");
}

/// Approves a request whose order has changed since it was parked: refused, and nothing starts.
async fn refused_as_changed(socket: &Path, approval: &Value, runs: &str) {
    let refused = error(socket, "approve", approval.clone()).await;
    assert_eq!(refused["code"], json!("refused"), "{refused}");
    assert!(
        refused["message"]
            .as_str()
            .is_some_and(|m| m.contains("has changed since it was parked")),
        "{refused}"
    );
    let listed = ok(socket, runs, Value::Null).await;
    assert_eq!(listed["runs"], json!([]));
}

/// The instance can publish an order again while a take of it waits for its approval, at the same
/// fee and with a worse lease for it.
#[tokio::test(flavor = "multi_thread")]
async fn an_approved_take_starts_only_on_the_terms_it_was_approved_for() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let world = Arc::new(Mutex::new(World::default()));
    world.lock().expect("world").clock = Some(unix_now());
    let mut instance = Instance {
        keys: Keys::generate(),
        client: connected(std::slice::from_ref(&url))
            .await
            .expect("connect"),
        done: HashSet::new(),
        order_id: Uuid::new_v4(),
        seller: None,
        buyer: None,
    };
    let instance_key = instance.keys.public_key();
    let seller = Agent::new("terms-seller", &url, &instance_key, "max_runs = 1", 1);
    let buyer = Agent::new("terms-buyer", &url, &instance_key, "max_runs = 1", 2);
    let offer: Value = serde_json::from_str(OFFER).expect("offer");
    let checks = async {
        let parked = error(&seller.socket(), "lease.offer", offer).await;
        let approval = json!({"approval": parked["approval"]});
        ok(&seller.socket(), "approve", approval).await;
        instance.step().await;
        let order = fetch_lease_order(instance.order_id, &instance_key, std::slice::from_ref(&url))
            .await
            .expect("fetch")
            .expect("the order");

        let take = json!({"order_id": instance.order_id.to_string(), "capacity_sat": 1_000_000});
        let parked = error(&buyer.socket(), "lease.take", take).await;
        assert_eq!(parked["code"], json!("needs-approval"), "{parked}");
        let approval = json!({"approval": parked["approval"]});
        let waiting = ok(&buyer.socket(), "approvals", Value::Null).await;
        assert_eq!(
            waiting["approvals"][0]["ask"]["lease"],
            json!({"duration_blocks": 4_320, "min_confirmations": 3, "upfront_percent": 100,
                   "announce": true}),
            "{waiting}"
        );

        let mut ahead = 0;
        for worse in [
            LeaseOrder {
                duration_blocks: 144,
                ..order.clone()
            },
            LeaseOrder {
                min_confirmations: 1,
                ..order.clone()
            },
            LeaseOrder {
                announce: false,
                ..order.clone()
            },
        ] {
            ahead += 1;
            let worse = worse.to_event_builder();
            publish_again(&instance.client, &instance.keys, worse, ahead).await;
            refused_as_changed(&buyer.socket(), &approval, "lease.list").await;
        }
        // Published again as it was: what was approved starts.
        let same = order.to_event_builder();
        publish_again(&instance.client, &instance.keys, same, ahead + 1).await;
        let started = ok(&buyer.socket(), "approve", approval).await;
        assert_eq!(started["terms"]["duration_blocks"], json!(4_320));
    };
    tokio::select! {
        end = seller.run(&world, "terms-seller") => panic!("the seller's daemon ended: {end:?}"),
        end = buyer.run(&world, "terms-buyer") => panic!("the buyer's daemon ended: {end:?}"),
        () = checks => {}
    }
}

/// As for a take: a slot of a ring is approved for the ring as its order showed it.
#[tokio::test(flavor = "multi_thread")]
async fn an_approved_slot_is_taken_only_in_the_ring_it_was_approved_for() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let world = Arc::new(Mutex::new(World::default()));
    world.lock().expect("world").clock = Some(unix_now());
    let instance = Keys::generate();
    let client = connected(std::slice::from_ref(&url))
        .await
        .expect("connect");
    let agent = Agent::new("slot", &url, &instance.public_key(), "max_runs = 1", 7);
    let order = RingOrder {
        id: Uuid::new_v4(),
        status: RingOrderStatus::Pending,
        network: Network::Regtest,
        capacity_sat: 300_000,
        slots: 4,
        taken: 1,
        announce: true,
        open_window_secs: 172_800,
        bond_sat: 0,
        expires_at: unix_now() + 86_400,
        rules: Rules {
            min_channels: 5,
            min_capacity_sat: 0,
        },
    };
    let checks = async {
        publish_again(&client, &instance, order.to_event_builder(), 0).await;
        let slot = json!({"order_id": order.id.to_string(), "feerate_sat_vb": 2});
        let parked = error(&agent.socket(), "ring.join", slot).await;
        assert_eq!(parked["code"], json!("needs-approval"), "{parked}");
        let approval = json!({"approval": parked["approval"]});
        let waiting = ok(&agent.socket(), "approvals", Value::Null).await;
        assert_eq!(
            waiting["approvals"][0]["ask"]["ring"],
            json!({"slots": 4, "open_window_secs": 172_800, "announce": true,
                   "rules": {"min_channels": 5}}),
            "{waiting}"
        );

        let mut ahead = 0;
        for other in [
            RingOrder {
                slots: 5,
                ..order.clone()
            },
            RingOrder {
                open_window_secs: 3_600,
                ..order.clone()
            },
            RingOrder {
                announce: false,
                ..order.clone()
            },
            RingOrder {
                rules: Rules::default(),
                ..order.clone()
            },
        ] {
            ahead += 1;
            publish_again(&client, &instance, other.to_event_builder(), ahead).await;
            refused_as_changed(&agent.socket(), &approval, "ring.list").await;
        }
        publish_again(&client, &instance, order.to_event_builder(), ahead + 1).await;
        let started = ok(&agent.socket(), "approve", approval).await;
        assert_eq!(started["terms"]["open_window_secs"], json!(172_800));
    };
    tokio::select! {
        end = agent.run(&world, "slot") => panic!("the daemon ended: {end:?}"),
        () = checks => {}
    }
}

/// What the daemon asks its node about the seller comes after everything else about a take. An
/// order that ran out meanwhile is refused: not taken, and not left waiting for an approval.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_that_ran_out_while_its_seller_was_looked_up_is_not_taken() {
    let relay = MockRelay::run().await.expect("relay");
    let relays = [relay.url().await.to_string()];
    let world = Arc::new(Mutex::new(World::default()));
    let (seller, instance) = (Keys::generate(), Keys::generate());
    let selling = Node {
        world: world.clone(),
        secret: secret(1),
        network: "regtest",
    };
    let (bind, at) = (BindingAction::Bind, unix_now());
    let binding = make_binding_event(&selling, &seller, bind, Network::Regtest, at).await;
    let published = publish(&binding.expect("binding"), &relays).await;
    published.expect("publish");
    let graph = (selling.id(), (3, 10_000_000));
    world.lock().expect("world").graph.extend([graph]);
    let limits = "max_runs = 1\nmax_fee_per_lease_sat = 3000\nmax_fee_per_day_sat = 5000\n\
                  min_seller_channels = 1";
    let buyer = Agent::new("late", &relays[0], &instance.public_key(), limits, 2);
    // What the daemon answers when it is to take an order that ends then.
    let take = async |expires_at: u64| {
        let offer: LeaseOffer = serde_json::from_value(json!({
            "network": "regtest", "seller_node": selling.id(), "binding": "{}",
            "min_capacity_sat": 500_000, "max_capacity_sat": 1_000_000,
            "duration_blocks": 4_320, "fee_base_sat": 1_000, "fee_ppm": 2_500,
            "upfront_percent": 100, "min_confirmations": 3, "announce": true,
            "expires_at": expires_at, "bond_sat": 0,
        }))
        .expect("offer");
        let order = LeaseOrder::from_offer(Uuid::new_v4(), LeaseOrderStatus::Pending, &offer);
        let order = order.expect("order");
        let event = order.to_event_builder().finalize(&instance).expect("sign");
        publish(&event, &relays).await.expect("publish");
        let params = json!({"order_id": order.id, "capacity_sat": 600_000});
        let lines = ask(&buyer.socket(), "lease.take", params).await;
        lines.last().expect("a final line").clone()
    };
    let checks = async {
        // The daemon runs before the order's time begins.
        ok(&buyer.socket(), "status", Value::Null).await;
        let ends = unix_now() + 4;
        world.lock().expect("world").graph_held_until = ends;
        let late = take(ends).await;
        assert_eq!(late["error"]["code"], json!("refused"), "{late}");
        let why = "the order expired while its take was prepared";
        assert_eq!(late["error"]["message"], json!(why), "{late}");
        assert_eq!(lease_state(&buyer.socket()).await, None);
        let waiting = ok(&buyer.socket(), "approvals", Value::Null).await;
        assert_eq!(waiting["approvals"], json!([]));

        // The same question about an order that outlasts it.
        let held = unix_now() + 1;
        world.lock().expect("world").graph_held_until = held;
        let taken = take(held + 3_600).await;
        assert_eq!(taken["ok"], json!(true), "{taken}");
        assert!(unix_now() >= held, "the seller was not looked up");
    };
    tokio::select! {
        end = buyer.run(&world, "late") => panic!("the daemon ended: {end:?}"),
        () = checks => {}
    }
}

/// A node key, any real one: what `record` would ask about.
const SOME_NODE: &str = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";

#[tokio::test(flavor = "multi_thread")]
async fn a_page_is_paired_held_to_its_scope_and_moves_nothing_by_itself() {
    let relay = MockRelay::run().await.expect("relay");
    let url = relay.url().await.to_string();
    let world = Arc::new(Mutex::new(World::default()));
    world.lock().expect("world").clock = Some(unix_now());
    let instance = Keys::generate().public_key();
    // Limits that would let an offer through unasked (OFFER funds at 2 sat/vB and sells at about
    // 810 ppb per block): a page's is parked all the same.
    let agent = Agent::with(
        "paged",
        &url,
        &instance,
        "max_runs = 4\nmax_capacity_per_day_sat = 10000000\nmax_feerate_sat_vb = 2\n\
         min_sale_ppb_per_block = 800",
        3,
        "\n[web]\n",
    );
    let owner = agent.socket();
    let door = agent.config.web_socket_path().expect("a web door");
    let identity = Wallet::from_mnemonic(agent.mnemonic.clone())
        .expect("wallet")
        .liquidity()
        .expect("identity")
        .public_key();
    let me = Some(identity);
    let page = Keys::generate();
    let offer: Value = serde_json::from_str(OFFER).expect("offer");

    let checks = async {
        ok(&owner, "status", Value::Null).await;
        // A page's request dated within a few seconds of the start is not taken (nothing seen
        // before a restart can be replayed after it): wait those out.
        let stale = page_error(&door, &page, None, "pair.status", Value::Null).await;
        assert_eq!(stale["code"], json!("stale"), "{stale}");
        assert!(stale["now"].as_u64().is_some());
        tokio::time::sleep(Duration::from_secs(6)).await;

        // The door takes signed requests only.
        let plain = ask(&door, "status", Value::Null).await;
        assert_eq!(
            plain.last().expect("final")["error"]["code"],
            json!("bad-request")
        );

        // Pairing is closed until the operator opens it, and asking then leaves nothing.
        let closed = page_error(
            &door,
            &page,
            None,
            "pair.request",
            json!({"label": "a page"}),
        )
        .await;
        assert_eq!(closed["code"], json!("refused"), "{closed}");
        assert_eq!(
            ok(&owner, "pair.list", Value::Null).await["waiting"],
            json!([])
        );
        ok(&owner, "pair.open", json!({"secs": 120})).await;
        let asked = page_ok(
            &door,
            &page,
            None,
            "pair.request",
            json!({"label": "a page"}),
        )
        .await;
        let code = asked["code"].as_str().expect("a code").to_string();
        assert_eq!(asked["agent"], json!(identity.to_hex()));
        // Asked again, the same code.
        let again = page_ok(&door, &page, None, "pair.request", Value::Null).await;
        assert_eq!(again["code"], json!(code));
        // Listed where the agent runs, never with its code.
        let waiting = ok(&owner, "pair.list", Value::Null).await;
        assert_eq!(waiting["waiting"][0]["label"], json!("a page"));
        assert!(!waiting.to_string().contains(&code));
        // Not paired yet: nothing but pairing.
        let early = page_error(&door, &page, me, "status", Value::Null).await;
        assert_eq!(early["code"], json!("unpaired"));
        // A wrong code pairs nothing; the page's own pairs it, to look only.
        let wrong = if code == "1111-2222-3333" {
            "4444-5555-6666"
        } else {
            "1111-2222-3333"
        };
        assert_eq!(
            error(&owner, "pair.approve", json!({"code": wrong})).await["code"],
            json!("not-found")
        );
        let paired = ok(&owner, "pair.approve", json!({"code": code})).await;
        assert_eq!(paired["scope"], json!("read"));
        assert_eq!(
            page_ok(&door, &page, None, "pair.status", Value::Null).await["paired"],
            json!(true)
        );

        // A page is not told the policy or the day's budget.
        let status = page_ok(&door, &page, me, "status", Value::Null).await;
        assert_eq!(status["network"], json!("regtest"));
        assert!(
            status.get("policy").is_none() && status.get("last_day").is_none(),
            "{status}"
        );
        // A request names this agent, is fresh, and is taken once.
        let elsewhere = Some(Keys::generate().public_key());
        assert_eq!(
            page_error(&door, &page, elsewhere, "status", Value::Null).await["code"],
            json!("refused")
        );
        let once = signed(&page, me, "lease.list", Value::Null, unix_now());
        assert_eq!(
            send(&door, &once).await.last().expect("final")["ok"],
            json!(true)
        );
        let replayed = send(&door, &once).await;
        assert_eq!(
            replayed.last().expect("final")["error"]["code"],
            json!("refused")
        );
        let old = signed(&page, me, "status", Value::Null, unix_now() - 600);
        assert_eq!(
            send(&door, &old).await.last().expect("final")["error"]["code"],
            json!("stale")
        );
        let ahead = signed(&page, me, "status", Value::Null, unix_now() + 60);
        assert_eq!(
            send(&door, &ahead).await.last().expect("final")["error"]["code"],
            json!("stale")
        );
        // The book is a page's to read.
        page_ok(&door, &page, me, "orders", json!({"records": true})).await;

        // Looking only: no run. And never the operator's requests, whatever the scope.
        assert_eq!(
            page_error(&door, &page, me, "lease.offer", offer.clone()).await["code"],
            json!("refused")
        );
        for (method, params) in [
            ("approve", json!({"approval": "aa"})),
            ("deny", json!({"approval": "aa"})),
            ("binding.publish", Value::Null),
            ("record", json!({"node": SOME_NODE})),
            ("sessions", Value::Null),
            ("pair.open", Value::Null),
            ("pair.approve", json!({"code": code})),
            ("revoke", json!({"session": page.public_key().to_hex()})),
        ] {
            let refused = page_error(&door, &page, me, method, params).await;
            assert_eq!(refused["code"], json!("refused"), "{method}: {refused}");
        }
        // What only a page asks is not the operator's.
        assert_eq!(
            error(&owner, "pair.status", Value::Null).await["code"],
            json!("bad-request")
        );

        // Revoked: unpaired from then on.
        ok(
            &owner,
            "revoke",
            json!({"session": page.public_key().to_hex()}),
        )
        .await;
        assert_eq!(
            page_error(&door, &page, me, "status", Value::Null).await["code"],
            json!("unpaired")
        );
        let sessions = ok(&owner, "sessions", Value::Null).await;
        assert_eq!(sessions["sessions"][0]["live"], json!(false));

        // Paired again, to trade.
        ok(&owner, "pair.open", Value::Null).await;
        let asked = page_ok(&door, &page, None, "pair.request", Value::Null).await;
        let paired = ok(
            &owner,
            "pair.approve",
            json!({"code": asked["code"], "scope": "trade", "expires_days": 1, "label": "desk"}),
        )
        .await;
        assert_eq!(paired["label"], json!("desk"));
        // Within every limit, a page's offer is parked all the same, and nothing is published.
        let parked = page_error(&door, &page, me, "lease.offer", offer.clone()).await;
        assert_eq!(parked["code"], json!("needs-approval"), "{parked}");
        let approval = parked["approval"].as_str().expect("its name").to_string();
        assert_eq!(bindings(&url).await, Vec::new());
        assert_eq!(lease_state(&owner).await, None);
        // Asked again at once: told to wait.
        assert_eq!(
            page_error(&door, &page, me, "lease.offer", offer.clone()).await["code"],
            json!("busy")
        );
        // The page sees its own parked request; the operator sees which page asked.
        let own = page_ok(&door, &page, me, "approvals", Value::Null).await;
        assert_eq!(own["approvals"][0]["approval"], json!(approval));
        let all = ok(&owner, "approvals", Value::Null).await;
        assert_eq!(all["approvals"][0]["asked_by"]["label"], json!("desk"));
        assert_eq!(
            all["approvals"][0]["asked_by"]["session"],
            json!(page.public_key().to_hex())
        );
        // Approved where the agent runs: the run names the approval, and is the page's.
        let started = ok(&owner, "approve", json!({"approval": approval})).await;
        assert_eq!(started["approval"], json!(approval));
        let run = started["run"].as_str().expect("a run").to_string();
        let listed = page_ok(&door, &page, me, "lease.list", Value::Null).await;
        assert_eq!(listed["runs"][0]["mine"], json!(true), "{listed}");
        assert!(listed["runs"][0].get("line").is_none(), "{listed}");
        assert_eq!(listed["refused"], json!([]));
        // The page may cancel what it asked for (here the run itself answers that there is nothing
        // to cancel yet: no instance ever took the offer), never what the operator asked for.
        let mine = page_error(&door, &page, me, "lease.cancel", json!({"run": run})).await;
        assert!(
            !mine["message"]
                .as_str()
                .unwrap_or_default()
                .contains("did not ask"),
            "{mine}"
        );
        let theirs = ok(&owner, "lease.offer", offer.clone()).await;
        let theirs = theirs["run"].as_str().expect("a run").to_string();
        assert_ne!(theirs, run);
        let not_mine = page_error(&door, &page, me, "lease.cancel", json!({"run": theirs})).await;
        assert!(
            not_mine["message"]
                .as_str()
                .unwrap_or_default()
                .contains("did not ask"),
            "{not_mine}"
        );
        let listed = page_ok(&door, &page, me, "lease.list", Value::Null).await;
        let flags: Vec<&Value> = listed["runs"]
            .as_array()
            .expect("runs")
            .iter()
            .map(|run| &run["mine"])
            .collect();
        assert_eq!(flags.len(), 2);
        assert!(
            flags.contains(&&json!(true)) && flags.contains(&&json!(false)),
            "{listed}"
        );

        // Its watches: two at most.
        let watch = signed(&page, me, "watch", Value::Null, unix_now());
        let mut first = UnixStream::connect(&door).await.expect("connect");
        first
            .write_all(format!("{watch}\n").as_bytes())
            .await
            .expect("write");
        let watch = signed(&page, me, "watch", Value::Null, unix_now());
        let mut second = UnixStream::connect(&door).await.expect("connect");
        second
            .write_all(format!("{watch}\n").as_bytes())
            .await
            .expect("write");
        tokio::time::sleep(Duration::from_millis(500)).await;
        let third = page_error(&door, &page, me, "watch", Value::Null).await;
        assert_eq!(third["code"], json!("busy"), "{third}");

        // Ended by the page itself: its watches close, and what it still had waiting goes.
        tokio::time::sleep(Duration::from_secs(START_EVERY_SECS)).await;
        let waiting = page_error(&door, &page, me, "lease.offer", offer.clone()).await;
        assert_eq!(waiting["code"], json!("needs-approval"));
        page_ok(&door, &page, me, "pair.end", Value::Null).await;
        assert_eq!(
            ok(&owner, "approvals", Value::Null).await["approvals"],
            json!([])
        );
        let mut rest = String::new();
        tokio::time::timeout(Duration::from_secs(5), first.read_to_string(&mut rest))
            .await
            .expect("the watch is closed")
            .expect("read");
        drop(second);
        assert_eq!(
            page_error(&door, &page, me, "status", Value::Null).await["code"],
            json!("unpaired")
        );
    };
    tokio::select! {
        end = agent.run(&world, "paged") => panic!("the daemon ended: {end:?}"),
        () = checks => {}
    }
}
