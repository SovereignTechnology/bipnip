//! The agent's configuration file (TOML). It names files that hold secrets; it never holds one.
//!
//! ```toml
//! network = "regtest"                 # bitcoin | testnet | testnet4 | signet | regtest
//! data_dir = "/home/me/.bipnip"       # holds the owner-only mnemonic file
//! relays = ["wss://relay.example"]
//!
//! [lnd]
//! address = "https://127.0.0.1:10009"
//! tls_cert = "/home/me/.lnd/tls.cert"
//! macaroon = "/home/me/.lnd/bipnip.macaroon"
//!
//! [ldk]                               # instead of [lnd]: an LDK Server (ldk-server)
//! address = "127.0.0.1:3536"          # its gRPC service, host:port
//! tls_cert = "/home/me/.ldk-server/tls.crt"
//! macaroon = "/home/me/.ldk-server/bitcoin/macaroons/bipnip.macaroon"
//!
//! [cln]                               # or: a Core Lightning node (with the `hold` plugin to sell)
//! rpc_socket = "/home/me/.lightning/bitcoin/lightning-rpc"
//!
//! [[instance]]                        # a bipnip instance to trade on; may appear more than once
//! pubkey = "npub1…"                   # its Nostr key, npub or hex
//! pow = 0                             # optional: proof of work, in bits. Left out, it is read
//!                                     # from the instance's own info event. That event also
//!                                     # says whether an offer or a take may go to it twice.
//!
//! [policy]                            # what the daemon may do unasked; every limit defaults to 0
//! max_fee_per_lease_sat = 0
//! max_fee_per_day_sat = 0
//! max_capacity_per_day_sat = 0
//! max_bond_sat = 0
//! max_runs = 0
//! allowed_peers = []                  # node keys (66 hex); empty means any
//! min_seller_channels = 0             # a take from a seller with fewer public channels parks
//! min_seller_capacity_sat = 0         # likewise for less public capacity, in satoshi
//! publish_outcomes = "announced"     # signed outcomes: "announced" channels, "all", "none"
//!
//! [web]                               # optional: the door a web host passes paired pages through
//! socket = "/run/bipnip-web/web.sock" # default <data_dir>/web.sock (only the agent's own user)
//! socket_mode = 0o660                 # default 0o600
//! allow_uids = [1001]                 # the web host's user id, besides the agent's own
//! ```
//!
//! A single `[instance]` table is read as one `[[instance]]`.

use std::path::PathBuf;
use std::str::FromStr;

use mostro_core::node_binding::Network;
use nostr_sdk::prelude::PublicKey;
use serde::Deserialize;

/// Name of the mnemonic file inside `data_dir`.
pub const MNEMONIC_FILE: &str = "mnemonic";
/// Name of the directory inside `data_dir` that holds lease runs.
pub const LEASES_DIR: &str = "leases";
/// Name of the directory inside `data_dir` that holds ring runs.
pub const RINGS_DIR: &str = "rings";
/// Name of the directory inside `data_dir` that holds what the daemon granted and what waits
/// for approval.
pub const POLICY_DIR: &str = "policy";
/// Name of the lock file inside `data_dir`: whoever holds it is the one process driving runs.
pub const LOCK_FILE: &str = "agent.lock";
/// Name of the daemon's socket inside `data_dir`.
pub const SOCKET_FILE: &str = "agent.sock";
/// Name of the web door's socket inside `data_dir`, when `[web]` names no other.
pub const WEB_SOCKET_FILE: &str = "web.sock";
/// Name of the directory inside `data_dir` that holds the paired pages' sessions.
pub const SESSIONS_DIR: &str = "sessions";
/// Most proof of work an instance may ask for: above this a message would take hours to make.
pub const MAX_POW_BITS: u8 = 32;

/// An instance as the configuration names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceEntry {
    /// The instance's Nostr key.
    pub pubkey: PublicKey,
    /// Proof of work to put on messages, in bits, when the configuration fixes it. Otherwise
    /// it is read from the instance's info event.
    pub pow: Option<u8>,
}

/// An instance to talk to, with its proof of work settled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceConfig {
    /// The instance's Nostr key.
    pub pubkey: PublicKey,
    /// Proof of work the instance asks for on messages, in bits.
    pub pow: u8,
    /// The liquidity revision the instance's newest info event advertises; `None` when the
    /// event has none or could not be read.
    pub liquidity_revision: Option<u32>,
    /// When the info event `liquidity_revision` was read from was made (unix seconds); `None`
    /// when none was read. A later read takes only an event at least as new (#115).
    pub info_at: Option<u64>,
}

impl InstanceConfig {
    /// Whether a run may send its offer or its take to this instance again ([`Repeats`]).
    pub fn repeats(&self) -> Repeats {
        Repeats::from_revision(self.liquidity_revision)
    }
}

/// The first liquidity revision (the `liquidity_revision` tag of an instance's info event,
/// kind 38385) whose instance answers a `lease-offer`, `ring-offer` or `take-ring-slot` sent
/// again with what its first copy made: the same order or the same seat.
pub const REPEATS_ANSWERED_FROM_REVISION: u32 = 1;

/// Whether an instance answers an offer or a take sent again with what its first copy made
/// (#115). Only then does a run send its `lease-offer`, `ring-offer` or `take-ring-slot` again
/// after a wait with no answer. An instance that reads each copy as a new request would make a
/// second order or take a second seat, so to any other instance each goes once: one that
/// reached a relay while the instance was down is then lost, as before #76, and the run ends
/// unanswered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Repeats {
    /// The instance does not say it answers a repeat, or its info event could not be read:
    /// an offer or a take goes once.
    #[default]
    Once,
    /// The instance advertises a revision that answers a repeat with what its first copy made.
    Answered,
}

impl Repeats {
    /// [`Repeats::Answered`] for [`REPEATS_ANSWERED_FROM_REVISION`] or later, otherwise
    /// [`Repeats::Once`].
    pub fn from_revision(revision: Option<u32>) -> Self {
        match revision {
            Some(revision) if revision >= REPEATS_ANSWERED_FROM_REVISION => Repeats::Answered,
            _ => Repeats::Once,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawInstance {
    pubkey: String,
    pow: Option<u8>,
}

/// `[instance]` (one table) or `[[instance]]` (several).
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawInstances {
    One(RawInstance),
    Many(Vec<RawInstance>),
}

/// How to reach an LND node.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LndConfig {
    /// gRPC address, `https://host:port`.
    pub address: String,
    /// LND's TLS certificate.
    pub tls_cert: PathBuf,
    /// A macaroon limited to what the agent needs (see `bipnip_ln::lnd`).
    pub macaroon: PathBuf,
}

/// How to reach an LDK Server.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LdkConfig {
    /// Its gRPC service, `host:port` (no scheme).
    pub address: String,
    /// The server's TLS certificate (`<storage_dir>/tls.crt`).
    pub tls_cert: PathBuf,
    /// A macaroon file as the server writes it (hex), limited to what the agent needs.
    pub macaroon: PathBuf,
}

/// How to reach a Core Lightning node.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ClnConfig {
    /// The node's JSON-RPC socket (`<lightning-dir>/<network>/lightning-rpc`). Whoever can open
    /// it controls the node; there is no narrower credential.
    pub rpc_socket: PathBuf,
}

/// Which of its finished leases and ring edges the agent writes up as signed outcomes
/// (kind 8735, `docs/nips/liquidity-outcomes.md`).
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum PublishOutcomes {
    /// Announced channels only: the graph already shows them and their ends.
    #[default]
    Announced,
    /// Every channel, unannounced ones too (with no outpoint).
    All,
    /// None.
    None,
}

impl PublishOutcomes {
    /// Whether an outcome about a channel that is (or is not) announced is written.
    pub fn allows(self, announced: bool) -> bool {
        match self {
            PublishOutcomes::Announced => announced,
            PublishOutcomes::All => true,
            PublishOutcomes::None => false,
        }
    }
}

fn owner_only() -> u32 {
    0o600
}

/// The web door: a second socket through which a web host passes on a paired page's signed
/// requests (`docs/decisions/0011-key-roles-pairing-and-session-keys.md`). Without a `[web]`
/// section there is none.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WebConfig {
    /// The socket. Left out, `<data_dir>/web.sock`: then only a web host running as the agent's
    /// own user can reach it, and that user can read the agent's files. Elsewhere, in a directory
    /// that belongs to the agent's user (or root) and that nobody else may write to, a web host of
    /// another user can be let in with `socket_mode` and `allow_uids`.
    #[serde(default)]
    pub socket: Option<PathBuf>,
    /// The socket's mode: `0o600` (the default) or `0o660` (its group may connect too).
    #[serde(default = "owner_only")]
    pub socket_mode: u32,
    /// User ids, besides the agent's own, that may connect.
    #[serde(default)]
    pub allow_uids: Vec<u32>,
}

/// Limits on what the agent does with the node's money without being asked again.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PolicyConfig {
    /// The most a buyer's whole fee for one lease may be, upfront and completion together, in
    /// satoshi.
    #[serde(default)]
    pub max_fee_per_lease_sat: u64,
    /// The most all leases taken within a day may cost in fees, in satoshi.
    #[serde(default)]
    pub max_fee_per_day_sat: u64,
    /// The most capacity this agent may put into channels it opens within a day (leases sold,
    /// rings), in satoshi.
    #[serde(default)]
    pub max_capacity_per_day_sat: u64,
    /// The largest bond the agent will lock at an instance, in satoshi. 0, the default, means
    /// it joins nothing that asks for a bond.
    #[serde(default)]
    pub max_bond_sat: u64,
    /// The most the bonds locked within a day may add up to, in satoshi. 0, the default, means
    /// every request with a bond is parked.
    #[serde(default)]
    pub max_bond_per_day_sat: u64,
    /// The highest fee rate the funding transaction of a channel this agent opens may pay, in
    /// sat/vB. 0, the default, means every request that would open a channel is parked.
    #[serde(default)]
    pub max_feerate_sat_vb: u64,
    /// The lowest price a lease this agent sells may go at: the fee per sat of capacity per
    /// block, in parts per billion (as the order book shows it), at the largest capacity
    /// offered. Unset, the default, means every offer is parked.
    #[serde(default)]
    pub min_sale_ppb_per_block: Option<u64>,
    /// How many runs may be under way at once.
    #[serde(default)]
    pub max_runs: u32,
    /// The only nodes this agent opens channels to or leases from (66 hex each); empty means
    /// any node.
    #[serde(default)]
    pub allowed_peers: Vec<String>,
    /// Fewest public channels a seller's node must show in our node's graph for a take to go
    /// ahead without approval; 0 for no such limit.
    #[serde(default)]
    pub min_seller_channels: u32,
    /// Least public capacity a seller's node must show in our node's graph, in satoshi; 0 for
    /// no such limit.
    #[serde(default)]
    pub min_seller_capacity_sat: u64,
    /// Which finished leases and ring edges are written up as signed outcomes.
    #[serde(default)]
    pub publish_outcomes: PublishOutcomes,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    network: String,
    data_dir: PathBuf,
    #[serde(default)]
    relays: Vec<String>,
    lnd: Option<LndConfig>,
    ldk: Option<LdkConfig>,
    cln: Option<ClnConfig>,
    instance: Option<RawInstances>,
    #[serde(default)]
    policy: PolicyConfig,
    web: Option<WebConfig>,
}

/// The parsed, checked configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// The network the node must be on.
    pub network: Network,
    /// Directory for the agent's own files.
    pub data_dir: PathBuf,
    /// Relays to publish to and read from (`ws://` or `wss://`).
    pub relays: Vec<String>,
    /// The LND node, if one is configured.
    pub lnd: Option<LndConfig>,
    /// The LDK Server, if one is configured. An agent has one node: never two.
    pub ldk: Option<LdkConfig>,
    /// The Core Lightning node, if one is configured.
    pub cln: Option<ClnConfig>,
    /// The instances to trade on, in the order the configuration lists them.
    pub instances: Vec<InstanceEntry>,
    /// Spending limits.
    pub policy: PolicyConfig,
    /// The web door, if there is one.
    pub web: Option<WebConfig>,
}

impl Config {
    /// Parses and checks a configuration. Unknown keys are errors, so a typo cannot silently
    /// leave a setting at its default.
    pub fn parse(text: &str) -> Result<Self, String> {
        let raw: Raw = toml::from_str(text).map_err(|e| format!("config: {}", e.message()))?;
        let network = Network::from_str(&raw.network).map_err(|_| {
            format!(
                "config: unknown network {:?} (bitcoin, testnet, testnet4, signet, regtest)",
                raw.network
            )
        })?;
        if !raw.data_dir.is_absolute() {
            return Err("config: data_dir must be an absolute path".into());
        }
        for relay in &raw.relays {
            if !(relay.starts_with("wss://") || relay.starts_with("ws://")) {
                return Err(format!(
                    "config: relay {relay:?} must start with wss:// or ws://"
                ));
            }
        }
        if let Some(lnd) = &raw.lnd {
            if !lnd.address.starts_with("https://") {
                return Err("config: lnd.address must start with https://".into());
            }
            if !lnd.tls_cert.is_absolute() || !lnd.macaroon.is_absolute() {
                return Err("config: lnd.tls_cert and lnd.macaroon must be absolute paths".into());
            }
        }
        let nodes = [raw.lnd.is_some(), raw.ldk.is_some(), raw.cln.is_some()];
        if nodes.iter().filter(|set| **set).count() > 1 {
            return Err("config: an agent has one node: one of [lnd], [ldk] and [cln]".into());
        }
        if let Some(cln) = &raw.cln
            && !cln.rpc_socket.is_absolute()
        {
            return Err("config: cln.rpc_socket must be an absolute path".into());
        }
        if let Some(ldk) = &raw.ldk {
            if ldk.address.contains("://") || !ldk.address.contains(':') {
                return Err("config: ldk.address must be host:port, without a scheme".into());
            }
            if !ldk.tls_cert.is_absolute() || !ldk.macaroon.is_absolute() {
                return Err("config: ldk.tls_cert and ldk.macaroon must be absolute paths".into());
            }
        }
        let raw_instances = match raw.instance {
            None => Vec::new(),
            Some(RawInstances::One(one)) => vec![one],
            Some(RawInstances::Many(many)) => many,
        };
        let mut instances: Vec<InstanceEntry> = Vec::new();
        for raw in raw_instances {
            if raw.pow.is_some_and(|pow| pow > MAX_POW_BITS) {
                return Err(format!(
                    "config: instance.pow is {} bits; at most {MAX_POW_BITS}",
                    raw.pow.unwrap_or_default()
                ));
            }
            let pubkey = PublicKey::parse(&raw.pubkey)
                .map_err(|_| "config: instance.pubkey must be an npub or 64 hex".to_string())?;
            if instances.iter().any(|known| known.pubkey == pubkey) {
                return Err("config: the same instance is listed twice".into());
            }
            instances.push(InstanceEntry {
                pubkey,
                pow: raw.pow,
            });
        }
        let mut policy = raw.policy;
        for peer in &mut policy.allowed_peers {
            *peer = peer.to_ascii_lowercase();
            let key = bipnip_ln::hexutil::node_key(peer)
                .ok()
                .and_then(|bytes| secp256k1::PublicKey::from_slice(&bytes).ok());
            if key.is_none() {
                return Err(
                    "config: policy.allowed_peers must be node public keys (66 hex)".into(),
                );
            }
        }
        if let Some(web) = &raw.web {
            if web.socket.as_ref().is_some_and(|path| !path.is_absolute()) {
                return Err("config: web.socket must be an absolute path".into());
            }
            if web.socket_mode != 0o600 && web.socket_mode != 0o660 {
                return Err("config: web.socket_mode is 0o600 or 0o660".into());
            }
        }
        Ok(Config {
            network,
            data_dir: raw.data_dir,
            relays: raw.relays,
            lnd: raw.lnd,
            ldk: raw.ldk,
            cln: raw.cln,
            instances,
            policy,
            web: raw.web,
        })
    }

    /// The web door's socket, if there is a web door.
    pub fn web_socket_path(&self) -> Option<PathBuf> {
        self.web.as_ref().map(|web| {
            web.socket
                .clone()
                .unwrap_or_else(|| self.data_dir.join(WEB_SOCKET_FILE))
        })
    }

    /// Where paired pages' sessions are stored.
    pub fn sessions_dir(&self) -> PathBuf {
        self.data_dir.join(SESSIONS_DIR)
    }

    /// Where lease runs are stored.
    pub fn leases_dir(&self) -> PathBuf {
        self.data_dir.join(LEASES_DIR)
    }

    /// Where ring runs are stored.
    pub fn rings_dir(&self) -> PathBuf {
        self.data_dir.join(RINGS_DIR)
    }

    /// Where the mnemonic lives.
    pub fn mnemonic_path(&self) -> PathBuf {
        self.data_dir.join(MNEMONIC_FILE)
    }

    /// Where grants and parked requests are stored.
    pub fn policy_dir(&self) -> PathBuf {
        self.data_dir.join(POLICY_DIR)
    }

    /// The lock file of the data directory.
    pub fn lock_path(&self) -> PathBuf {
        self.data_dir.join(LOCK_FILE)
    }

    /// The daemon's socket.
    pub fn socket_path(&self) -> PathBuf {
        self.data_dir.join(SOCKET_FILE)
    }

    /// The configured instance with this key, if any.
    pub fn instance(&self, pubkey: &PublicKey) -> Option<&InstanceEntry> {
        self.instances.iter().find(|entry| entry.pubkey == *pubkey)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: &str = r#"
network = "regtest"
data_dir = "/tmp/bipnip"
relays = ["wss://a.example", "ws://127.0.0.1:7777"]

[lnd]
address = "https://127.0.0.1:10009"
tls_cert = "/tmp/tls.cert"
macaroon = "/tmp/a.macaroon"
"#;

    #[test]
    fn parses_a_full_config() {
        let c = Config::parse(GOOD).expect("parses");
        assert_eq!(c.network, Network::Regtest);
        assert_eq!(c.relays.len(), 2);
        assert_eq!(c.mnemonic_path(), PathBuf::from("/tmp/bipnip/mnemonic"));
        assert_eq!(c.lnd.expect("lnd").address, "https://127.0.0.1:10009");
    }

    #[test]
    fn no_bond_is_locked_unless_the_config_sets_a_limit() {
        let c = Config::parse(GOOD).expect("parses");
        assert_eq!(c.policy.max_bond_sat, 0);
        let c =
            Config::parse(&format!("{GOOD}\n[policy]\nmax_bond_sat = 50000\n")).expect("parses");
        assert_eq!(c.policy.max_bond_sat, 50_000);
        assert!(Config::parse(&format!("{GOOD}\n[policy]\nmax_bond = 1\n")).is_err());
    }

    #[test]
    fn parses_the_instance() {
        // A fresh key's x-only hex: a literal one reads as an API key to the secret scanner.
        let key = nostr_sdk::prelude::Keys::generate().public_key().to_hex();
        let key = key.as_str();
        let text = format!("{GOOD}\n[instance]\npubkey = \"{key}\"\npow = 12\n");
        let c = Config::parse(&text).expect("parses");
        let [instance] = c.instances.as_slice() else {
            panic!("one instance");
        };
        assert_eq!(instance.pubkey.to_hex(), key);
        assert_eq!(instance.pow, Some(12));
        assert_eq!(c.leases_dir(), PathBuf::from("/tmp/bipnip/leases"));
        assert!(Config::parse(GOOD).expect("parses").instances.is_empty());
        for (bad, why) in [
            (text.replace(key, "not-a-key"), "pubkey"),
            (text.replace("pow = 12", "pow = 33"), "too much work"),
            (text.replace("pow = 12", "secret = \"x\""), "unknown key"),
        ] {
            assert!(Config::parse(&bad).is_err(), "{why}");
        }
    }

    /// Only an instance that advertises revision 1 or later answers an offer or a take sent
    /// again with what its first copy made (#115); no revision means each goes once.
    #[test]
    fn repeats_only_from_the_revision_that_answers_them() {
        assert_eq!(Repeats::from_revision(None), Repeats::Once);
        assert_eq!(Repeats::from_revision(Some(0)), Repeats::Once);
        assert_eq!(Repeats::from_revision(Some(1)), Repeats::Answered);
        assert_eq!(Repeats::from_revision(Some(7)), Repeats::Answered);
        assert_eq!(Repeats::default(), Repeats::Once);
        let instance = |liquidity_revision| InstanceConfig {
            pubkey: nostr_sdk::prelude::Keys::generate().public_key(),
            pow: 0,
            liquidity_revision,
            info_at: None,
        };
        assert_eq!(instance(None).repeats(), Repeats::Once);
        assert_eq!(instance(Some(1)).repeats(), Repeats::Answered);
    }

    #[test]
    fn several_instances_and_a_proof_of_work_left_to_the_instance() {
        let a = "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";
        let b = "c6047f9441ed7d6d3045406e95c07cd85c778e4b8cef3ca7abac09b95c709ee5";
        let text = format!(
            "{GOOD}\n[[instance]]\npubkey = \"{a}\"\n\n[[instance]]\npubkey = \"{b}\"\npow = 8\n"
        );
        let c = Config::parse(&text).expect("parses");
        assert_eq!(c.instances.len(), 2);
        assert_eq!(c.instances[0].pow, None);
        assert_eq!(c.instances[1].pow, Some(8));
        let second = PublicKey::parse(b).expect("key");
        assert_eq!(c.instance(&second).map(|entry| entry.pow), Some(Some(8)));
        // The same instance twice is a mistake, not two instances.
        assert!(Config::parse(&text.replace(b, a)).is_err());
    }

    #[test]
    fn every_limit_is_zero_unless_set_and_peers_must_be_node_keys() {
        let c = Config::parse(GOOD).expect("parses");
        assert_eq!(c.policy, PolicyConfig::default());
        assert_eq!(c.policy.max_runs, 0);
        let node = format!(
            "02{}",
            "79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798"
        );
        let text = format!(
            "{GOOD}\n[policy]\nmax_fee_per_lease_sat = 5000\nmax_fee_per_day_sat = 20000\n\
             max_capacity_per_day_sat = 3000000\nmax_runs = 4\nallowed_peers = [\"{node}\"]\n"
        );
        let c = Config::parse(&text).expect("parses");
        assert_eq!(c.policy.max_fee_per_lease_sat, 5_000);
        assert_eq!(c.policy.max_fee_per_day_sat, 20_000);
        assert_eq!(c.policy.max_capacity_per_day_sat, 3_000_000);
        assert_eq!(c.policy.max_runs, 4);
        // Stored in lower case, so it compares equal to what a node reports.
        assert_eq!(c.policy.allowed_peers, vec![node.to_ascii_lowercase()]);
        assert!(Config::parse(&text.replace(&node, "02abcd")).is_err());
        assert!(Config::parse(&text.replace(&node, &"zz".repeat(33))).is_err());
        assert_eq!(c.socket_path(), PathBuf::from("/tmp/bipnip/agent.sock"));
        assert_eq!(c.lock_path(), PathBuf::from("/tmp/bipnip/agent.lock"));
    }

    #[test]
    fn an_ldk_server_instead_of_lnd_and_never_both() {
        let ldk = "\n[ldk]\naddress = \"127.0.0.1:3536\"\ntls_cert = \"/tmp/tls.crt\"\n\
                   macaroon = \"/tmp/a.macaroon\"\n";
        let base = "network = \"regtest\"\ndata_dir = \"/tmp/bipnip\"\n";
        let c = Config::parse(&format!("{base}{ldk}")).expect("parses");
        assert!(c.lnd.is_none());
        assert_eq!(c.ldk.expect("ldk").address, "127.0.0.1:3536");
        let c =
            Config::parse(&format!("{base}\n[cln]\nrpc_socket = \"/tmp/rpc\"\n")).expect("parses");
        assert!(c.lnd.is_none() && c.ldk.is_none());
        assert_eq!(c.cln.expect("cln").rpc_socket, PathBuf::from("/tmp/rpc"));
        for (bad, why) in [
            (format!("{GOOD}{ldk}"), "two nodes"),
            (
                format!("{base}{ldk}\n[cln]\nrpc_socket = \"/tmp/rpc\"\n"),
                "two nodes",
            ),
            (
                format!("{base}\n[cln]\nrpc_socket = \"rpc\"\n"),
                "relative socket",
            ),
            (
                format!("{base}\n[cln]\nsocket = \"/tmp/rpc\"\n"),
                "unknown key",
            ),
            (
                format!(
                    "{base}{}",
                    ldk.replace("127.0.0.1:3536", "https://127.0.0.1:3536")
                ),
                "a scheme",
            ),
            (
                format!("{base}{}", ldk.replace("127.0.0.1:3536", "localhost")),
                "no port",
            ),
            (
                format!("{base}{}", ldk.replace("/tmp/tls.crt", "tls.crt")),
                "relative cert",
            ),
            (
                format!("{base}{}", ldk.replace("macaroon =", "token =")),
                "unknown key",
            ),
        ] {
            assert!(Config::parse(&bad).is_err(), "{why}");
        }
    }

    #[test]
    fn the_node_is_optional() {
        let c = Config::parse("network = \"bitcoin\"\ndata_dir = \"/x\"\n").expect("parses");
        assert_eq!(c.network, Network::Bitcoin);
        assert!(c.lnd.is_none() && c.relays.is_empty());
    }

    #[test]
    fn rejects_typos_and_bad_values() {
        for (bad, why) in [
            (
                GOOD.replace("network = \"regtest\"", "network = \"mainnet\""),
                "network",
            ),
            (
                GOOD.replace("data_dir = \"/tmp/bipnip\"", "data_dir = \"relative\""),
                "relative dir",
            ),
            (
                GOOD.replace("wss://a.example", "https://a.example"),
                "relay scheme",
            ),
            (
                GOOD.replace("https://127.0.0.1:10009", "127.0.0.1:10009"),
                "lnd scheme",
            ),
            (
                GOOD.replace("tls_cert = \"/tmp/tls.cert\"", "tls_cert = \"tls.cert\""),
                "relative cert",
            ),
            (GOOD.replace("relays =", "relay ="), "unknown key"),
            (format!("{GOOD}mnemonic = \"words\"\n"), "secret in config"),
            (
                format!("{GOOD}\n[web]\nsocket = \"web.sock\"\n"),
                "relative web socket",
            ),
            (
                format!("{GOOD}\n[web]\nsocket_mode = 0o666\n"),
                "a web socket anyone may open",
            ),
            (format!("{GOOD}\n[web]\nport = 8080\n"), "unknown web key"),
        ] {
            assert!(Config::parse(&bad).is_err(), "{why}");
        }
    }

    #[test]
    fn the_web_door_is_closed_unless_configured() {
        let none = Config::parse(GOOD).expect("parse");
        assert_eq!(none.web, None);
        assert_eq!(none.web_socket_path(), None);
        let inside = Config::parse(&format!("{GOOD}\n[web]\n")).expect("parse");
        assert_eq!(
            inside.web_socket_path(),
            Some(PathBuf::from("/tmp/bipnip/web.sock"))
        );
        assert_eq!(inside.web.as_ref().map(|web| web.socket_mode), Some(0o600));
        let apart = Config::parse(&format!(
            "{GOOD}\n[web]\nsocket = \"/run/bipnip-web/web.sock\"\nsocket_mode = 0o660\n\
             allow_uids = [1001]\n"
        ))
        .expect("parse");
        assert_eq!(
            apart.web_socket_path(),
            Some(PathBuf::from("/run/bipnip-web/web.sock"))
        );
        assert_eq!(
            apart.web.as_ref().map(|web| web.allow_uids.clone()),
            Some(vec![1001])
        );
        assert_eq!(apart.sessions_dir(), PathBuf::from("/tmp/bipnip/sessions"));
    }
}
