//! What the daemon may do with the node's money on a request alone, and the record of what it
//! was allowed (`docs/decisions/0010-agent-daemon-and-local-api.md`, point 5).
//!
//! Three things live here:
//!
//! - the rules ([`over`]): a request is weighed as an [`Ask`] (the fee it would pay, the
//!   capacity it would open, the bond it would lock, the peer) against the `[policy]` limits
//!   and what the last day already used;
//! - the record ([`PolicyStore`]): every run the daemon starts gets a [`Grant`], on disk before
//!   the run's first message leaves, so a day's use is counted from files and survives a
//!   restart; a request over a limit is stored as [`Parked`] until it is approved or denied;
//! - the second check ([`Guard`]): the node as a run sees it. A payment or a channel open that
//!   goes beyond the run's grant is refused at the node's door, whatever led the run there.
//!
//! Every limit defaults to zero, so with no `[policy]` section every request is parked.
//!
//! What this is not: a defence against the user account. Whoever can open the socket can also
//! approve. The limits bound what a request does *unseen*.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use bipnip_ln::{
    BackendError, ChannelView, ClosedChannel, GraphChannel, HoldInvoiceRequest, HoldState,
    InvoiceStatus, LightningBackend, NodeInfo, OpenRequest, PaymentState,
};
use lightning_invoice::Bolt11Invoice;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::api::is_name;
use crate::config::PolicyConfig;
use crate::secretfile::{self, SecretFileError};

/// How far back "a day" reaches, in seconds.
pub const DAY_SECS: u64 = 24 * 3600;

/// What a request would do with the node's money.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ask {
    /// The whole fee it would pay, upfront and completion, in satoshi (a lease taken).
    pub fee_sat: u64,
    /// The capacity it would put into a channel this node opens, in satoshi (a lease sold, a
    /// ring).
    pub capacity_sat: u64,
    /// The bond it would lock at the instance, in satoshi.
    pub bond_sat: u64,
    /// The node it would lease from, when that is known at the start (66 hex).
    pub peer: Option<String>,
    /// The fee rate of the funding transaction of a channel this node opens, in sat/vB; 0 when
    /// it opens none. A grant or parked request written before this was weighed has none, and
    /// reads as no limit, as it was then.
    #[serde(default = "no_feerate_limit")]
    pub feerate_sat_vb: u64,
    /// For a lease sold: the lowest price it may go at, the fee per sat of capacity per block in
    /// parts per billion (as the order book shows it), at the largest capacity offered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sale_ppb_per_block: Option<u64>,
    /// For a lease taken: what it gives for the fee.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<AskedLease>,
    /// For a ring: how it is made.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ring: Option<AskedRing>,
}

/// The terms of a lease to take that no limit weighs. An approval is for them all the same: they
/// come from the order, which can be published again with others while the request waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AskedLease {
    /// How long the channel is kept open, in blocks.
    pub duration_blocks: u32,
    /// Confirmations of the channel that we wait for before the seller is paid.
    pub min_confirmations: u32,
    /// The share of the fee that is paid upfront, in percent.
    pub upfront_percent: u8,
    /// Whether the channel is announced.
    pub announce: bool,
}

/// The same for a ring to create or join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AskedRing {
    /// How many members the ring has.
    pub slots: u8,
    /// How long they have to open their channels, in seconds.
    pub open_window_secs: u64,
    /// Whether the channels are announced.
    pub announce: bool,
    /// What every member's node must show in the public graph.
    pub rules: mostro_core::rules::Rules,
}

fn no_feerate_limit() -> u64 {
    u64::MAX
}

impl Ask {
    /// True when `self` asks for no more than `shown` did, of the same peer, and gives no less for
    /// it: what an approval of `shown` covers.
    pub fn within(&self, shown: &Ask) -> bool {
        let sale_within = match (self.sale_ppb_per_block, shown.sale_ppb_per_block) {
            (Some(now), Some(then)) => now >= then,
            (None, None) => true,
            _ => false,
        };
        // A request parked before these terms were kept shows none: it passes as it did then.
        let lease_within = match (&self.lease, &shown.lease) {
            (_, None) => true,
            (None, Some(_)) => false,
            (Some(now), Some(then)) => {
                now.duration_blocks >= then.duration_blocks
                    && now.min_confirmations >= then.min_confirmations
                    && now.upfront_percent <= then.upfront_percent
                    && now.announce == then.announce
            }
        };
        let ring_within = shown.ring.is_none() || self.ring == shown.ring;
        self.fee_sat <= shown.fee_sat
            && self.capacity_sat <= shown.capacity_sat
            && self.bond_sat <= shown.bond_sat
            && self.feerate_sat_vb <= shown.feerate_sat_vb
            && sale_within
            && lease_within
            && ring_within
            && self.peer == shown.peer
    }
}

/// What is already committed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    /// Fees of the leases taken within the last day, in satoshi.
    pub fee_day_sat: u64,
    /// Capacity of the channels this node was to open within the last day, in satoshi.
    pub capacity_day_sat: u64,
    /// Bonds locked within the last day, in satoshi.
    pub bond_day_sat: u64,
    /// Runs under way.
    pub runs: u32,
}

/// What the grants of the last day add up to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DayUse {
    /// Fees, in satoshi.
    pub fee_sat: u64,
    /// Capacity of channels this node was to open, in satoshi.
    pub capacity_sat: u64,
    /// Bonds, in satoshi.
    pub bond_sat: u64,
}

/// Why a take from a seller whose node our graph shows as `graph` (public channels, their
/// capacity; `None` for a node not in it) is over the policy's seller minimums; empty when it
/// is not, or when the policy sets none.
pub fn seller_reasons(policy: &PolicyConfig, graph: Option<(u32, u64)>) -> Vec<String> {
    let least = mostro_core::rules::Rules {
        min_channels: policy.min_seller_channels,
        min_capacity_sat: policy.min_seller_capacity_sat,
    };
    if least.met_by(graph) {
        return Vec::new();
    }
    let shown = match graph {
        Some((channels, capacity_sat)) => {
            format!("{channels} public channels and {capacity_sat} sat")
        }
        None => "no public channel".to_string(),
    };
    vec![format!(
        "the seller's node shows {shown} in our graph; min_seller_channels is {}, \
         min_seller_capacity_sat is {}",
        policy.min_seller_channels, policy.min_seller_capacity_sat
    )]
}

/// The limits `ask` is over, each named by its key in `[policy]`; empty when it is within all
/// of them.
pub fn over(policy: &PolicyConfig, ask: &Ask, usage: &Usage) -> Vec<String> {
    let mut reasons = Vec::new();
    if usage.runs >= policy.max_runs {
        reasons.push(format!(
            "{} runs are under way; max_runs is {}",
            usage.runs, policy.max_runs
        ));
    }
    if ask.fee_sat > policy.max_fee_per_lease_sat {
        reasons.push(format!(
            "the fee is {} sat; max_fee_per_lease_sat is {}",
            ask.fee_sat, policy.max_fee_per_lease_sat
        ));
    }
    if ask.fee_sat > 0 && usage.fee_day_sat.saturating_add(ask.fee_sat) > policy.max_fee_per_day_sat
    {
        reasons.push(format!(
            "the fee is {} sat on top of {} in the last day; max_fee_per_day_sat is {}",
            ask.fee_sat, usage.fee_day_sat, policy.max_fee_per_day_sat
        ));
    }
    if ask.capacity_sat > 0
        && usage.capacity_day_sat.saturating_add(ask.capacity_sat) > policy.max_capacity_per_day_sat
    {
        reasons.push(format!(
            "it would open {} sat on top of {} in the last day; max_capacity_per_day_sat is {}",
            ask.capacity_sat, usage.capacity_day_sat, policy.max_capacity_per_day_sat
        ));
    }
    if ask.bond_sat > policy.max_bond_sat {
        reasons.push(format!(
            "the bond is {} sat; max_bond_sat is {}",
            ask.bond_sat, policy.max_bond_sat
        ));
    }
    if ask.bond_sat > 0
        && usage.bond_day_sat.saturating_add(ask.bond_sat) > policy.max_bond_per_day_sat
    {
        reasons.push(format!(
            "the bond is {} sat on top of {} in the last day; max_bond_per_day_sat is {}",
            ask.bond_sat, usage.bond_day_sat, policy.max_bond_per_day_sat
        ));
    }
    if ask.feerate_sat_vb > policy.max_feerate_sat_vb {
        reasons.push(format!(
            "its funding transaction would pay {} sat/vB; max_feerate_sat_vb is {}",
            ask.feerate_sat_vb, policy.max_feerate_sat_vb
        ));
    }
    if let Some(price) = ask.sale_ppb_per_block {
        match policy.min_sale_ppb_per_block {
            None => reasons.push(format!(
                "it sells at {price} ppb per block; min_sale_ppb_per_block is not set"
            )),
            Some(floor) if price < floor => reasons.push(format!(
                "it sells at {price} ppb per block; min_sale_ppb_per_block is {floor}"
            )),
            Some(_) => {}
        }
    }
    if let Some(peer) = &ask.peer
        && !peer_allowed(policy, peer)
    {
        reasons.push(format!("node {peer} is not in allowed_peers"));
    }
    reasons
}

/// True when `[policy] allowed_peers` lets this node in: the list is empty, or names it.
pub fn peer_allowed(policy: &PolicyConfig, peer: &str) -> bool {
    policy.allowed_peers.is_empty() || policy.allowed_peers.iter().any(|allowed| allowed == peer)
}

/// A payment a run made, or set out to make.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Paid {
    /// The payment hash, 64 hex.
    pub hash: String,
    /// The invoice's amount, in millisatoshi (routing fees are capped apart, per payment).
    pub msat: u64,
    /// True once the node showed the payment out or made, until its record says that it failed: it
    /// then counts also when the node has no record of it any more (#139). Left out while false; an
    /// agent from before it was kept cannot read a grant that has it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub seen_out: bool,
}

/// What one run was allowed, and what it has used of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    /// The run, by the name it is stored under.
    pub run: String,
    /// When it was granted, unix seconds.
    pub at: u64,
    /// What the run asked for when it started. Its payments and its channel stay within this.
    pub ask: Ask,
    /// True when it was over a limit and a person approved it.
    pub approved: bool,
    /// The payments the run set out to make.
    pub paid: Vec<Paid>,
    /// The capacity of the channels the run opened, and of one its node may still open, in satoshi.
    pub opened_sat: u64,
    /// The run's last open, while the node has not said what came of it. It is in `opened_sat`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unanswered: Option<Unanswered>,
    /// The paired page that asked for the run (its session key), if a page did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// The parked request the run was approved from, if it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<String>,
    /// True while the file lacks something noted here, because it could not be saved.
    #[serde(skip)]
    unsaved: bool,
}

impl Grant {
    /// A grant for a run that starts now. The terms of its lease or its ring are left out: only an
    /// approval is for them, and an agent from before they were kept refuses a grant that has them.
    pub fn new(run: String, at: u64, ask: Ask, approved: bool) -> Self {
        Grant {
            run,
            at,
            ask: Ask {
                lease: None,
                ring: None,
                ..ask
            },
            approved,
            paid: Vec::new(),
            opened_sat: 0,
            unanswered: None,
            session: None,
            approval: None,
            unsaved: false,
        }
    }

    /// The most the run's invoices may add up to, in millisatoshi: its fee and its bond.
    pub fn pay_allowance_msat(&self) -> u64 {
        self.ask
            .fee_sat
            .saturating_add(self.ask.bond_sat)
            .saturating_mul(1_000)
    }
}

/// A channel a run asked its node for, with no answer from the node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unanswered {
    /// The node it would go to (66 hex).
    pub peer: String,
    /// Its capacity, in satoshi.
    pub capacity_sat: u64,
}

/// A request that was over a limit, kept as it was shown until a person decides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parked {
    /// Its name.
    pub approval: String,
    /// When it was parked, unix seconds.
    pub at: u64,
    /// The method asked for.
    pub method: String,
    /// Its parameters, as sent.
    pub params: Value,
    /// What it would do with the node's money.
    pub ask: Ask,
    /// The limits it is over.
    pub over: Vec<String>,
    /// The paired page that asked (its session key), if a page did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

/// Why the policy's files could not be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyError(String);

impl std::fmt::Display for PolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "policy records: {}", self.0)
    }
}

impl std::error::Error for PolicyError {}

fn file_error(path: &Path, error: SecretFileError) -> PolicyError {
    PolicyError(format!("{}: {error}", path.display()))
}

/// The grants and the parked requests, one owner-only file each.
#[derive(Debug, Clone)]
pub struct PolicyStore {
    dir: PathBuf,
}

impl PolicyStore {
    /// Opens the store, creating its directory if needed.
    pub fn open(dir: &Path) -> Result<Self, PolicyError> {
        secretfile::create_private_dir(dir).map_err(|e| file_error(dir, e))?;
        Ok(PolicyStore {
            dir: dir.to_path_buf(),
        })
    }

    fn grant_path(&self, run: &str) -> Result<PathBuf, PolicyError> {
        if !is_name(run) {
            return Err(PolicyError("that is not the name of a run".into()));
        }
        Ok(self.dir.join(format!("grant-{run}.json")))
    }

    fn parked_path(&self, approval: &str) -> Result<PathBuf, PolicyError> {
        if !is_name(approval) {
            return Err(PolicyError("that is not the name of an approval".into()));
        }
        Ok(self.dir.join(format!("approval-{approval}.json")))
    }

    /// Writes a grant, replacing the run's earlier one.
    pub fn save_grant(&self, grant: &Grant) -> Result<(), PolicyError> {
        let path = self.grant_path(&grant.run)?;
        let json = serde_json::to_string(grant).map_err(|e| PolicyError(e.to_string()))?;
        secretfile::replace_private(&path, &json).map_err(|e| file_error(&path, e))
    }

    /// The grant of `run`, if the daemon started it.
    pub fn grant(&self, run: &str) -> Result<Option<Grant>, PolicyError> {
        let path = self.grant_path(run)?;
        if !path.exists() {
            return Ok(None);
        }
        let json = secretfile::read_secret(&path).map_err(|e| file_error(&path, e))?;
        let grant: Grant = serde_json::from_str(&json)
            .map_err(|e| PolicyError(format!("{}: {e}", path.display())))?;
        if grant.run != run {
            return Err(PolicyError(format!(
                "{}: the file is not this run's grant",
                path.display()
            )));
        }
        Ok(Some(grant))
    }

    /// Moves a run's grant out of the way, into `done`, when the run itself was put away. It
    /// stays on disk and is no longer counted or read. A run without a grant is passed over.
    pub fn put_away_grant(&self, run: &str) -> Result<(), PolicyError> {
        let path = self.grant_path(run)?;
        let done = self.dir.join(crate::lease::store::DONE_DIR);
        secretfile::create_private_dir(&done).map_err(|e| file_error(&done, e))?;
        match std::fs::rename(&path, done.join(format!("grant-{run}.json"))) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(PolicyError(format!("{}: {e}", path.display()))),
        }
    }

    fn names(&self, prefix: &str) -> Result<Vec<String>, PolicyError> {
        let io = |e: std::io::Error| PolicyError(format!("{}: {e}", self.dir.display()));
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.dir).map_err(io)? {
            let name = entry
                .map_err(io)?
                .file_name()
                .to_string_lossy()
                .into_owned();
            if let Some(stem) = name
                .strip_prefix(prefix)
                .and_then(|rest| rest.strip_suffix(".json"))
                && is_name(stem)
            {
                names.push(stem.to_string());
            }
        }
        names.sort();
        Ok(names)
    }

    /// What the grants of the last day add up to at `now`. A grant that cannot be read is an
    /// error, not a zero: a limit is never passed because a file was unreadable.
    pub fn used_since(&self, now: u64) -> Result<DayUse, PolicyError> {
        let mut used = DayUse::default();
        for run in self.names("grant-")? {
            let Some(grant) = self.grant(&run)? else {
                continue;
            };
            if grant.at.saturating_add(DAY_SECS) > now {
                used.fee_sat = used.fee_sat.saturating_add(grant.ask.fee_sat);
                used.capacity_sat = used.capacity_sat.saturating_add(grant.ask.capacity_sat);
                used.bond_sat = used.bond_sat.saturating_add(grant.ask.bond_sat);
            }
        }
        Ok(used)
    }

    /// Stores a parked request.
    pub fn park(&self, parked: &Parked) -> Result<(), PolicyError> {
        let path = self.parked_path(&parked.approval)?;
        let json = serde_json::to_string(parked).map_err(|e| PolicyError(e.to_string()))?;
        secretfile::replace_private(&path, &json).map_err(|e| file_error(&path, e))
    }

    /// The parked request of that name, if there is one.
    pub fn parked(&self, approval: &str) -> Result<Option<Parked>, PolicyError> {
        let path = self.parked_path(approval)?;
        if !path.exists() {
            return Ok(None);
        }
        let json = secretfile::read_secret(&path).map_err(|e| file_error(&path, e))?;
        let parked: Parked = serde_json::from_str(&json)
            .map_err(|e| PolicyError(format!("{}: {e}", path.display())))?;
        if parked.approval != approval {
            return Err(PolicyError(format!(
                "{}: the file is not this approval",
                path.display()
            )));
        }
        Ok(Some(parked))
    }

    /// Every parked request, oldest first.
    pub fn all_parked(&self) -> Result<Vec<Parked>, PolicyError> {
        let mut all = Vec::new();
        for approval in self.names("approval-")? {
            if let Some(parked) = self.parked(&approval)? {
                all.push(parked);
            }
        }
        all.sort_by(|a, b| (a.at, &a.approval).cmp(&(b.at, &b.approval)));
        Ok(all)
    }

    /// Forgets a parked request: it was approved or denied.
    pub fn unpark(&self, approval: &str) -> Result<(), PolicyError> {
        let path = self.parked_path(approval)?;
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(PolicyError(format!("{}: {e}", path.display()))),
        }
    }
}

fn refused(why: String) -> BackendError {
    BackendError::Rejected(format!("policy: {why}"))
}

/// The node as one run sees it: everything passes through, except that a payment or a channel
/// open beyond the run's [`Grant`] is refused before it reaches the node. A run asks whom it may
/// open to before it promises a channel ([`LightningBackend::refuses_peer`]).
///
/// A payment or an open is written into the grant before the node is asked, so a crash cannot
/// forget it. A payment the node says failed no longer counts, nor does one it has no record of
/// that was never seen out: an invoice that expired and was replaced does not use the allowance
/// twice. One that was seen out may have been made, and counts without a record too (#139). An
/// open the node refused, or could not ask the other node for, no longer counts either. One it gave
/// no answer to ([`BackendError::MayOpen`]) counts for as long as it may still go through; once the
/// node says that is over ([`LightningBackend::may_still_open`]), the run may open another in its
/// place. The run looks first whether the node has the channel after all.
pub struct Guard<'a> {
    inner: &'a dyn LightningBackend,
    store: &'a PolicyStore,
    policy: &'a PolicyConfig,
    grant: Mutex<Grant>,
    /// The node said that it opens nothing more for the grant's unanswered open.
    unanswered_is_over: AtomicBool,
}

impl<'a> Guard<'a> {
    /// A guard over `inner` for the run `grant` belongs to.
    pub fn new(
        inner: &'a dyn LightningBackend,
        store: &'a PolicyStore,
        policy: &'a PolicyConfig,
        grant: Grant,
    ) -> Self {
        Guard {
            inner,
            store,
            policy,
            grant: Mutex::new(grant),
            unanswered_is_over: AtomicBool::new(false),
        }
    }

    /// The grant as it now stands, to keep for the run's next step.
    pub fn into_grant(self) -> Grant {
        self.grant
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn snapshot(&self) -> Grant {
        self.grant
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, change: impl FnOnce(&mut Grant)) -> Result<(), BackendError> {
        let mut grant = self.grant.lock().unwrap_or_else(PoisonError::into_inner);
        let mut next = grant.clone();
        change(&mut next);
        next.unsaved = false;
        self.store
            .save_grant(&next)
            .map_err(|e| BackendError::Unavailable(format!("policy: {e}")))?;
        *grant = next;
        Ok(())
    }

    /// Notes in the grant whether the payment `hash` is out or made, as `state`, the node's own
    /// record, shows it, if it is one of the run's. One that failed is no longer: the run may
    /// replace it then, also once the node has deleted that record.
    ///
    /// The node's answer stands also when this cannot be saved. A payment that is out counts from
    /// now on all the same, and the next answer saves it; one that failed counts until it is saved.
    fn note_seen(&self, hash: &str, state: &PaymentState) {
        let seen_out = !matches!(state, PaymentState::Failed { .. });
        let differs = |paid: &Paid| paid.hash == hash && paid.seen_out != seen_out;
        let grant = self.snapshot();
        let news = grant.paid.iter().any(differs);
        if !news && !grant.unsaved {
            return;
        }
        let note = |grant: &mut Grant| {
            for paid in grant.paid.iter_mut().filter(|paid| paid.hash == hash) {
                paid.seen_out = seen_out;
            }
        };
        if self.record(note).is_err() && news && seen_out {
            let mut grant = self.grant.lock().unwrap_or_else(PoisonError::into_inner);
            note(&mut grant);
            grant.unsaved = true;
        }
    }
}

#[async_trait]
impl LightningBackend for Guard<'_> {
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

    async fn hold_invoice_state(&self, payment_hash: &str) -> Result<HoldState, BackendError> {
        self.inner.hold_invoice_state(payment_hash).await
    }

    async fn settle_hold_invoice(&self, preimage: &str) -> Result<(), BackendError> {
        self.inner.settle_hold_invoice(preimage).await
    }

    async fn cancel_hold_invoice(&self, payment_hash: &str) -> Result<(), BackendError> {
        self.inner.cancel_hold_invoice(payment_hash).await
    }
    // Forwarded, not left to the trait's default: a guard that answered "cannot tell" would
    // keep a seller waiting past its payment's lock (#67).
    async fn hold_htlc_expiry(&self, payment_hash: &str) -> Result<Option<u32>, BackendError> {
        self.inner.hold_htlc_expiry(payment_hash).await
    }

    async fn pay_invoice(
        &self,
        bolt11: &str,
        max_fee_msat: u64,
        wait_secs: u32,
    ) -> Result<PaymentState, BackendError> {
        let invoice = Bolt11Invoice::from_str(bolt11)
            .map_err(|_| refused("that is not an invoice".into()))?;
        let hash = invoice.payment_hash().to_string();
        let msat = invoice
            .amount_milli_satoshis()
            .ok_or_else(|| refused("the invoice names no amount".into()))?;
        let grant = self.snapshot();
        let mut committed = 0u64;
        for paid in grant.paid.iter().filter(|paid| paid.hash != hash) {
            match self.payment_lookup(&paid.hash).await {
                // It failed: nothing left the wallet.
                Ok(Some(PaymentState::Failed { .. })) => {}
                // The node has no record of it, and it was never seen out: the same.
                Ok(None) if !paid.seen_out => {}
                // Paid, under way, or the node could not say, or no longer can: it counts.
                _ => committed = committed.saturating_add(paid.msat),
            }
        }
        let allowance = grant.pay_allowance_msat();
        if committed.saturating_add(msat) > allowance {
            return Err(refused(format!(
                "this run was granted {allowance} msat of payments; {committed} are committed \
                 and this invoice asks for {msat}"
            )));
        }
        self.record(|grant| {
            // The same invoice paid again: that it was seen out before stands.
            let seen_out = (grant.paid.iter()).any(|paid| paid.hash == hash && paid.seen_out);
            grant.paid.retain(|paid| paid.hash != hash);
            grant.paid.push(Paid {
                hash: hash.clone(),
                msat,
                seen_out,
            });
        })?;
        let state = self
            .inner
            .pay_invoice(bolt11, max_fee_msat, wait_secs)
            .await?;
        // That this try failed says nothing of one before it: only the record does.
        if !matches!(state, PaymentState::Failed { .. }) {
            self.note_seen(&hash, &state);
        }
        Ok(state)
    }

    async fn payment_state(&self, payment_hash: &str) -> Result<PaymentState, BackendError> {
        let state = self.inner.payment_state(payment_hash).await?;
        self.note_seen(payment_hash, &state);
        Ok(state)
    }

    async fn payment_lookup(
        &self,
        payment_hash: &str,
    ) -> Result<Option<PaymentState>, BackendError> {
        let known = self.inner.payment_lookup(payment_hash).await?;
        if let Some(state) = &known {
            self.note_seen(payment_hash, state);
        }
        Ok(known)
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

    // Forwarded, not left to the trait's default: a granted run waiting on a stalled channel
    // would never reach its node (#92). It opens nothing and pays nothing, so no grant limits it.
    async fn reconnect(&self, remote_pubkey: &str) -> Result<(), BackendError> {
        self.inner.reconnect(remote_pubkey).await
    }

    fn refuses_peer(&self, remote_pubkey: &str) -> Option<String> {
        (!peer_allowed(self.policy, remote_pubkey))
            .then(|| format!("node {remote_pubkey} is not in allowed_peers"))
    }

    async fn open_channel(&self, req: &OpenRequest) -> Result<String, BackendError> {
        if let Some(why) = self.refuses_peer(&req.remote_pubkey) {
            return Err(refused(why));
        }
        let grant = self.snapshot();
        if req.feerate_sat_vb > grant.ask.feerate_sat_vb {
            return Err(refused(format!(
                "this run was granted a funding fee rate of {} sat/vB; this asks for {}",
                grant.ask.feerate_sat_vb, req.feerate_sat_vb
            )));
        }
        // An open that is over without an answer makes room for this one.
        let over = self.unanswered_is_over.load(Ordering::Relaxed);
        let opened_sat = match &grant.unanswered {
            Some(open) if over => grant.opened_sat.saturating_sub(open.capacity_sat),
            _ => grant.opened_sat,
        };
        if opened_sat.saturating_add(req.capacity_sat) > grant.ask.capacity_sat {
            return Err(refused(format!(
                "this run was granted {} sat of channel capacity; {opened_sat} are opened and \
                 this asks for {}",
                grant.ask.capacity_sat, req.capacity_sat
            )));
        }
        // Counted before the node is asked, as a payment is: a crash cannot forget it.
        self.record(|grant| {
            grant.opened_sat = opened_sat.saturating_add(req.capacity_sat);
            grant.unanswered = Some(Unanswered {
                peer: req.remote_pubkey.clone(),
                capacity_sat: req.capacity_sat,
            });
        })?;
        self.unanswered_is_over.store(false, Ordering::Relaxed);
        let answer = self.inner.open_channel(req).await;
        match &answer {
            // The answer stands, also if this cannot be saved.
            Ok(_) => {
                let _ = self.record(|grant| grant.unanswered = None);
            }
            Err(BackendError::MayOpen(_)) => {}
            Err(_) => self.record(|grant| {
                grant.opened_sat = opened_sat;
                grant.unanswered = None;
            })?,
        }
        answer
    }

    // Forwarded, not left to the trait's default: a run would never open again on a node that
    // gives an unanswered open up (#154).
    async fn may_still_open(
        &self,
        remote_pubkey: &str,
        ago: std::time::Duration,
    ) -> Result<bool, BackendError> {
        let may = self.inner.may_still_open(remote_pubkey, ago).await?;
        let grant = self.snapshot();
        let asked = |open: &Unanswered| open.peer == remote_pubkey;
        let over = !may && grant.unanswered.as_ref().is_some_and(asked);
        self.unanswered_is_over.store(over, Ordering::Relaxed);
        Ok(may)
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
    use std::sync::Arc;

    use mostro_core::rules::Rules;

    use super::*;
    use crate::lease::tests::{Node, World, secret};

    fn policy() -> PolicyConfig {
        PolicyConfig {
            max_fee_per_lease_sat: 5_000,
            max_fee_per_day_sat: 12_000,
            max_capacity_per_day_sat: 2_000_000,
            max_bond_sat: 20_000,
            max_bond_per_day_sat: 30_000,
            max_feerate_sat_vb: 10,
            min_sale_ppb_per_block: Some(500),
            max_runs: 2,
            allowed_peers: Vec::new(),
            min_seller_channels: 0,
            min_seller_capacity_sat: 0,
            publish_outcomes: Default::default(),
        }
    }

    fn ask(fee_sat: u64, capacity_sat: u64, bond_sat: u64) -> Ask {
        Ask {
            fee_sat,
            capacity_sat,
            bond_sat,
            peer: None,
            feerate_sat_vb: 0,
            sale_ppb_per_block: None,
            lease: None,
            ring: None,
        }
    }

    /// A lease offer's ask: capacity, funding fee rate and price.
    fn sale(capacity_sat: u64, feerate_sat_vb: u64, ppb: u64) -> Ask {
        Ask {
            feerate_sat_vb,
            sale_ppb_per_block: Some(ppb),
            ..ask(0, capacity_sat, 0)
        }
    }

    fn store(name: &str) -> PolicyStore {
        let dir = std::env::temp_dir().join(format!("bipnip-policy-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        PolicyStore::open(&dir).expect("store")
    }

    #[test]
    fn a_seller_below_the_minimums_in_our_graph_is_a_reason_to_park() {
        let none = policy();
        assert!(seller_reasons(&none, None).is_empty());
        let strict = PolicyConfig {
            min_seller_channels: 3,
            min_seller_capacity_sat: 10_000_000,
            ..policy()
        };
        assert_eq!(seller_reasons(&strict, None).len(), 1);
        assert_eq!(seller_reasons(&strict, Some((2, 50_000_000))).len(), 1);
        assert_eq!(seller_reasons(&strict, Some((9, 9_999_999))).len(), 1);
        assert!(seller_reasons(&strict, Some((3, 10_000_000))).is_empty());
        let reason = &seller_reasons(&strict, Some((1, 5))).pop().expect("reason");
        assert!(reason.contains("min_seller_channels"), "{reason}");
    }

    #[test]
    fn a_fresh_agent_lets_nothing_through() {
        let nothing = PolicyConfig::default();
        let idle = Usage::default();
        // Even a request that moves no money needs a run, and no run is allowed.
        assert_eq!(over(&nothing, &ask(0, 0, 0), &idle).len(), 1);
        let reasons = over(&nothing, &ask(1, 1, 1), &idle);
        for key in [
            "max_runs",
            "max_fee_per_lease_sat",
            "max_fee_per_day_sat",
            "max_capacity_per_day_sat",
            "max_bond_sat",
            "max_bond_per_day_sat",
        ] {
            assert!(reasons.iter().any(|reason| reason.contains(key)), "{key}");
        }
        // An offer: no fee rate is allowed and no sale price is set.
        let reasons = over(&nothing, &sale(1, 1, 1_000_000), &idle);
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("max_feerate_sat_vb is 0")),
            "{reasons:?}"
        );
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("min_sale_ppb_per_block is not set")),
            "{reasons:?}"
        );
    }

    #[test]
    fn the_funding_fee_rate_the_sale_price_and_a_days_bonds_are_weighed() {
        let policy = policy();
        let idle = Usage::default();
        assert!(over(&policy, &sale(1_000_000, 10, 500), &idle).is_empty());
        for (ask, usage, key) in [
            (sale(1_000_000, 11, 500), idle, "max_feerate_sat_vb is 10"),
            (
                sale(1_000_000, 10, 499),
                idle,
                "min_sale_ppb_per_block is 500",
            ),
            (
                ask(0, 0, 10_000),
                Usage {
                    bond_day_sat: 20_001,
                    ..idle
                },
                "max_bond_per_day_sat",
            ),
        ] {
            let reasons = over(&policy, &ask, &usage);
            assert_eq!(reasons.len(), 1, "{key}: {reasons:?}");
            assert!(reasons[0].contains(key), "{key}: {reasons:?}");
        }
        // A day's bonds stand in the way of a bond only.
        let bonded = Usage {
            bond_day_sat: 30_000,
            ..idle
        };
        assert!(over(&policy, &ask(1_000, 0, 0), &bonded).is_empty());
        assert!(
            over(
                &policy,
                &ask(0, 0, 10_000),
                &Usage {
                    bond_day_sat: 20_000,
                    ..idle
                }
            )
            .is_empty()
        );
        // A floor of zero lets any price through, once someone has set it.
        let any_price = PolicyConfig {
            min_sale_ppb_per_block: Some(0),
            ..policy
        };
        assert!(over(&any_price, &sale(1_000_000, 1, 0), &idle).is_empty());
    }

    #[test]
    fn a_grant_or_request_stored_before_fee_rates_were_weighed_still_loads() {
        let old = r#"{"fee_sat":0,"capacity_sat":500000,"bond_sat":0,"peer":null}"#;
        let ask: Ask = serde_json::from_str(old).expect("an old ask");
        assert_eq!(ask.feerate_sat_vb, u64::MAX, "no limit, as it was then");
        assert_eq!(ask.sale_ppb_per_block, None);
        // And what is written now says both.
        let json = serde_json::to_string(&sale(1_000_000, 2, 810)).expect("json");
        assert!(
            json.contains("\"feerate_sat_vb\":2") && json.contains("\"sale_ppb_per_block\":810"),
            "{json}"
        );
        let back: Ask = serde_json::from_str(&json).expect("back");
        assert_eq!(back, sale(1_000_000, 2, 810));
    }

    #[test]
    fn each_limit_is_exact() {
        let policy = policy();
        let idle = Usage::default();
        assert!(over(&policy, &ask(5_000, 2_000_000, 20_000), &idle).is_empty());
        for (ask, usage, key) in [
            (ask(5_001, 0, 0), idle, "max_fee_per_lease_sat"),
            (ask(0, 2_000_001, 0), idle, "max_capacity_per_day_sat"),
            (ask(0, 0, 20_001), idle, "max_bond_sat"),
            (
                ask(4_000, 0, 0),
                Usage {
                    fee_day_sat: 8_001,
                    ..idle
                },
                "max_fee_per_day_sat",
            ),
            (
                ask(0, 500_000, 0),
                Usage {
                    capacity_day_sat: 1_500_001,
                    ..idle
                },
                "max_capacity_per_day_sat",
            ),
            (ask(0, 0, 0), Usage { runs: 2, ..idle }, "max_runs"),
        ] {
            let reasons = over(&policy, &ask, &usage);
            assert_eq!(reasons.len(), 1, "{key}: {reasons:?}");
            assert!(reasons[0].contains(key), "{key}: {reasons:?}");
        }
        // A day's fee already used does not stand in the way of a request that pays none.
        let spent = Usage {
            fee_day_sat: 1_000_000,
            ..idle
        };
        assert!(over(&policy, &ask(0, 100_000, 0), &spent).is_empty());
        // Amounts near the top of the range do not wrap around a limit.
        let full = Usage {
            fee_day_sat: u64::MAX,
            capacity_day_sat: u64::MAX,
            bond_day_sat: u64::MAX,
            runs: 0,
        };
        assert_eq!(over(&policy, &ask(1, 1, 0), &full).len(), 2);
        assert_eq!(over(&policy, &ask(1, 1, 1), &full).len(), 3);
    }

    #[test]
    fn only_listed_peers_when_there_is_a_list() {
        let a = format!("02{}", "11".repeat(32));
        let b = format!("03{}", "22".repeat(32));
        let mut policy = policy();
        let with_peer = |peer: &str| Ask {
            peer: Some(peer.to_string()),
            ..ask(1_000, 0, 0)
        };
        assert!(over(&policy, &with_peer(&a), &Usage::default()).is_empty());
        policy.allowed_peers = vec![a.clone()];
        assert!(over(&policy, &with_peer(&a), &Usage::default()).is_empty());
        let reasons = over(&policy, &with_peer(&b), &Usage::default());
        assert!(reasons.iter().any(|r| r.contains("allowed_peers")));
        // A request that does not know its peer yet is held to the list when it opens.
        assert!(over(&policy, &ask(0, 100_000, 0), &Usage::default()).is_empty());
    }

    #[test]
    fn an_approval_covers_what_was_shown_and_no_more() {
        let shown = Ask {
            peer: Some("02aa".into()),
            ..ask(3_000, 0, 10_000)
        };
        assert!(shown.within(&shown));
        assert!(
            Ask {
                fee_sat: 2_999,
                ..shown.clone()
            }
            .within(&shown)
        );
        for more in [
            Ask {
                fee_sat: 3_001,
                ..shown.clone()
            },
            Ask {
                bond_sat: 10_001,
                ..shown.clone()
            },
            Ask {
                capacity_sat: 1,
                ..shown.clone()
            },
            Ask {
                peer: Some("02bb".into()),
                ..shown.clone()
            },
            Ask {
                peer: None,
                ..shown.clone()
            },
        ] {
            assert!(!more.within(&shown), "{more:?}");
        }
        // An offer approved as shown covers the same offer, a lower fee rate and a higher price;
        // not a higher fee rate, a lower price, or the same request without a price.
        let offer = sale(1_000_000, 2, 810);
        assert!(offer.within(&offer));
        assert!(sale(1_000_000, 1, 900).within(&offer));
        for more in [
            sale(1_000_000, 3, 810),
            sale(1_000_000, 2, 809),
            Ask {
                sale_ppb_per_block: None,
                ..offer.clone()
            },
        ] {
            assert!(!more.within(&offer), "{more:?}");
        }
        assert!(!offer.within(&ask(0, 1_000_000, 0)));
    }

    const A_LEASE: AskedLease = AskedLease {
        duration_blocks: 4_320,
        min_confirmations: 3,
        upfront_percent: 50,
        announce: true,
    };

    const A_RING: AskedRing = AskedRing {
        slots: 3,
        open_window_secs: 172_800,
        announce: true,
        rules: Rules {
            min_channels: 5,
            min_capacity_sat: 0,
        },
    };

    fn take(lease: AskedLease) -> Ask {
        Ask {
            peer: Some("02aa".into()),
            lease: Some(lease),
            ..ask(3_000, 0, 0)
        }
    }

    fn slot(ring: AskedRing) -> Ask {
        Ask {
            feerate_sat_vb: 2,
            ring: Some(ring),
            ..ask(0, 300_000, 10_000)
        }
    }

    #[test]
    fn an_approval_of_a_take_covers_a_lease_that_is_no_worse() {
        type Change = fn(&mut AskedLease);
        let changed = |change: Change| {
            let mut lease = A_LEASE;
            change(&mut lease);
            lease
        };
        let covered: [Change; 4] = [
            |_| {},
            |lease| lease.duration_blocks += 1,
            |lease| lease.min_confirmations += 1,
            |lease| lease.upfront_percent -= 1,
        ];
        for lease in covered.map(changed) {
            assert!(take(lease).within(&take(A_LEASE)), "{lease:?}");
        }
        let not_covered: [Change; 4] = [
            |lease| lease.duration_blocks -= 1,
            |lease| lease.min_confirmations -= 1,
            |lease| lease.upfront_percent += 1,
            |lease| lease.announce = false,
        ];
        for lease in not_covered.map(changed) {
            assert!(!take(lease).within(&take(A_LEASE)), "{lease:?}");
        }
    }

    #[test]
    fn an_approval_of_a_ring_covers_that_ring_only() {
        assert!(slot(A_RING).within(&slot(A_RING)));
        let others: [fn(&mut AskedRing); 5] = [
            |ring| ring.slots += 1,
            |ring| ring.slots -= 1,
            |ring| ring.open_window_secs -= 1,
            |ring| ring.announce = false,
            |ring| ring.rules = Rules::default(),
        ];
        for change in others {
            let mut ring = A_RING;
            change(&mut ring);
            assert!(!slot(ring).within(&slot(A_RING)), "{ring:?}");
        }
    }

    #[test]
    fn an_older_agent_s_request_and_grant_know_no_terms() {
        // Parked before the terms were kept, a request is held to the amounts and the node alone.
        let without: Ask = serde_json::from_str(
            r#"{"fee_sat":3000,"capacity_sat":0,"bond_sat":0,"peer":"02aa","feerate_sat_vb":0}"#,
        )
        .expect("an older ask");
        assert!(take(A_LEASE).within(&without));
        assert!(slot(A_RING).within(&Ask {
            ring: None,
            ..slot(A_RING)
        }));

        // They are kept with a parked request, and left out of a grant: an older agent refuses a
        // grant with a field it does not know, and starts nothing while there is one.
        let store = store("terms");
        for asked in [take(A_LEASE), slot(A_RING)] {
            let parked = Parked {
                approval: "aa".into(),
                at: 5,
                method: "lease.take".into(),
                params: serde_json::json!({}),
                ask: asked.clone(),
                over: vec!["max_runs".into()],
                session: None,
            };
            store.park(&parked).expect("park");
            assert_eq!(store.parked("aa").expect("read"), Some(parked));

            let grant = Grant::new("run-1".into(), 5, asked.clone(), true);
            store.save_grant(&grant).expect("save");
            let grant = store.grant("run-1").expect("read").expect("there");
            let without = Ask {
                lease: None,
                ring: None,
                ..asked
            };
            assert_eq!(grant.ask, without);
            let written = std::fs::read_to_string(store.dir.join("grant-run-1.json"));
            let written = written.expect("read");
            assert!(!written.contains("\"lease\"") && !written.contains("\"ring\""));
        }
    }

    #[test]
    fn a_days_use_is_counted_from_the_grants_on_disk() {
        let store = store("usage");
        let now = 1_800_000_000;
        store
            .save_grant(&Grant::new(
                "buyer-01".into(),
                now - 100,
                ask(3_000, 0, 0),
                false,
            ))
            .expect("save");
        store
            .save_grant(&Grant::new(
                "ring-02".into(),
                now - 200,
                ask(0, 400_000, 5_000),
                true,
            ))
            .expect("save");
        // Older than a day: no longer counted.
        store
            .save_grant(&Grant::new(
                "buyer-03".into(),
                now - DAY_SECS - 1,
                ask(9_000, 0, 0),
                false,
            ))
            .expect("save");
        let day = DayUse {
            fee_sat: 3_000,
            capacity_sat: 400_000,
            bond_sat: 5_000,
        };
        assert_eq!(store.used_since(now), Ok(day));
        // Read again from disk by a new handle, as after a restart.
        let again = PolicyStore::open(&store.dir).expect("open");
        assert_eq!(again.used_since(now), Ok(day));
        assert_eq!(
            again.grant("ring-02").expect("read").map(|g| g.approved),
            Some(true)
        );
        assert_eq!(again.grant("ring-99"), Ok(None));
        // A grant that cannot be read stops the count; it is not counted as nothing.
        std::fs::write(store.dir.join("grant-buyer-04.json"), "{").expect("write");
        std::fs::set_permissions(
            store.dir.join("grant-buyer-04.json"),
            std::os::unix::fs::PermissionsExt::from_mode(0o600),
        )
        .expect("chmod");
        assert!(again.used_since(now).is_err());
        // Names that are not ours never become paths.
        assert!(again.grant("../mnemonic").is_err());
        assert!(again.parked("a/b").is_err());
    }

    #[test]
    fn a_grant_put_away_is_kept_and_no_longer_counted() {
        let store = store("put-away");
        let now = 1_800_000_000;
        store
            .save_grant(&Grant::new(
                "buyer-01".into(),
                now - 100,
                ask(3_000, 0, 0),
                false,
            ))
            .expect("save");
        assert_eq!(
            store.used_since(now),
            Ok(DayUse {
                fee_sat: 3_000,
                ..DayUse::default()
            })
        );
        store.put_away_grant("buyer-01").expect("put away");
        store.put_away_grant("buyer-01").expect("twice is fine");
        store
            .put_away_grant("buyer-02")
            .expect("a run without a grant");
        assert_eq!(store.used_since(now), Ok(DayUse::default()));
        assert_eq!(store.grant("buyer-01"), Ok(None));
        assert!(store.dir.join("done").join("grant-buyer-01.json").exists());
        assert!(store.put_away_grant("../x").is_err());
    }

    #[test]
    fn parked_requests_are_kept_until_decided() {
        let store = store("parked");
        let parked = |approval: &str, at: u64| Parked {
            approval: approval.into(),
            at,
            method: "lease.take".into(),
            params: serde_json::json!({"capacity_sat": 600_000}),
            ask: ask(3_000, 0, 0),
            over: vec!["max_runs".into()],
            session: None,
        };
        store.park(&parked("bb", 20)).expect("park");
        store.park(&parked("aa", 30)).expect("park");
        let all = store.all_parked().expect("list");
        assert_eq!(
            all.iter().map(|p| p.approval.as_str()).collect::<Vec<_>>(),
            vec!["bb", "aa"],
            "oldest first"
        );
        assert_eq!(store.parked("aa").expect("read"), Some(parked("aa", 30)));
        store.unpark("aa").expect("unpark");
        store.unpark("aa").expect("twice is fine");
        assert_eq!(store.parked("aa"), Ok(None));
        assert_eq!(store.all_parked().expect("list").len(), 1);
    }

    #[test]
    fn files_from_before_pages_load_and_a_page_s_files_name_it() {
        let store = store("pages");
        // A grant and a parked request as the agent wrote them before pages were paired: no
        // `session`, no `approval`.
        std::fs::create_dir_all(&store.dir).expect("dir");
        for (name, json) in [
            (
                "grant-buyer-01.json",
                r#"{"run":"buyer-01","at":5,"ask":{"fee_sat":3000,"capacity_sat":0,"bond_sat":0,"peer":null},"approved":false,"paid":[],"opened_sat":0}"#,
            ),
            (
                "approval-aa.json",
                r#"{"approval":"aa","at":5,"method":"lease.take","params":{},"ask":{"fee_sat":3000,"capacity_sat":0,"bond_sat":0,"peer":null},"over":["max_runs"]}"#,
            ),
        ] {
            let path = store.dir.join(name);
            std::fs::write(&path, json).expect("write");
            std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o600))
                .expect("chmod");
        }
        let old = store.grant("buyer-01").expect("read").expect("there");
        assert_eq!((old.session, old.approval), (None, None));
        assert_eq!(
            store.parked("aa").expect("read").expect("there").session,
            None
        );
        // Written again without a page, a file is as before: nothing new in it.
        store
            .save_grant(&Grant::new("buyer-02".into(), 5, ask(1, 0, 0), false))
            .expect("save");
        let text = std::fs::read_to_string(store.dir.join("grant-buyer-02.json")).expect("read");
        assert!(
            !text.contains("session") && !text.contains("approval") && !text.contains("unanswered"),
            "{text}"
        );
        // A page's run names the page and the approval it came from.
        let mut grant = Grant::new("buyer-03".into(), 5, ask(1, 0, 0), true);
        grant.session = Some("ab".repeat(32));
        grant.approval = Some("aa".into());
        store.save_grant(&grant).expect("save");
        assert_eq!(store.grant("buyer-03"), Ok(Some(grant)));
    }

    fn nodes() -> (Node, Node) {
        let world = Arc::new(Mutex::new(World::default()));
        (
            Node {
                world: world.clone(),
                secret: secret(1),
                network: "regtest",
            },
            Node {
                world,
                secret: secret(2),
                network: "regtest",
            },
        )
    }

    #[tokio::test]
    async fn a_granted_run_reaches_its_node_to_reconnect_a_peer() {
        // Before, the guard left `reconnect` to the trait's default, `Unsupported`, so a run with
        // a grant could never set a stalled channel going again (CodeRabbit on #96).
        let (ours, theirs) = nodes();
        let store = store("guard-reconnect");
        let policy = policy();
        let grant = Grant::new("buyer-0r".into(), 10, ask(3_000, 0, 0), false);
        let guard = Guard::new(&ours, &store, &policy, grant);
        let peer = theirs.node_info().await.expect("info").node_pubkey;
        guard.reconnect(&peer).await.expect("forwarded");
        assert_eq!(ours.world.lock().expect("world").reconnects, 1);
    }

    #[tokio::test]
    async fn a_run_pays_what_it_was_granted_and_not_a_millisatoshi_more() {
        let (ours, theirs) = nodes();
        let store = store("guard-pay");
        let policy = policy();
        // A lease with a fee of 3000 sat and a bond of 1000.
        let grant = Grant::new("buyer-0a".into(), 10, ask(3_000, 0, 1_000), false);
        let guard = Guard::new(&ours, &store, &policy, grant);
        let upfront = theirs
            .add_invoice(2_000_000, 600, "")
            .await
            .expect("invoice");
        let bond = theirs
            .add_invoice(1_000_000, 600, "")
            .await
            .expect("invoice");
        let rest = theirs
            .add_invoice(1_000_000, 600, "")
            .await
            .expect("invoice");
        let extra = theirs.add_invoice(1, 600, "").await.expect("invoice");
        for invoice in [&upfront, &bond, &rest] {
            guard
                .pay_invoice(invoice, 10, 5)
                .await
                .expect("within the grant");
        }
        // Paying the same invoice again is the same payment, not a new one.
        guard.pay_invoice(&bond, 10, 5).await.expect("again");
        let refused = guard.pay_invoice(&extra, 10, 5).await.expect_err("over");
        assert!(refused.to_string().contains("policy"), "{refused}");
        // The refusal happened before the node was asked.
        let hash = Bolt11Invoice::from_str(&extra)
            .expect("invoice")
            .payment_hash()
            .to_string();
        assert!(ours.payment_state(&hash).await.is_err());
        // What was paid is on disk, for the next step and the next start.
        let kept = guard.into_grant();
        assert_eq!(kept.paid.len(), 3);
        assert_eq!(store.grant("buyer-0a").expect("read"), Some(kept));
    }

    #[tokio::test]
    async fn a_payment_that_failed_gives_its_share_back() {
        let (ours, theirs) = nodes();
        let store = store("guard-failed");
        let policy = policy();
        let grant = Grant::new("buyer-0b".into(), 10, ask(1_000, 0, 0), false);
        let guard = Guard::new(&ours, &store, &policy, grant);
        let first = theirs
            .add_invoice(1_000_000, 600, "")
            .await
            .expect("invoice");
        let second = theirs
            .add_invoice(1_000_000, 600, "")
            .await
            .expect("invoice");
        guard.pay_invoice(&first, 10, 5).await.expect("pay");
        // While the first stands, a second of the same size is over the grant.
        assert!(guard.pay_invoice(&second, 10, 5).await.is_err());
        // The node now says the first failed: the invoice that replaces it may be paid.
        let hash = Bolt11Invoice::from_str(&first)
            .expect("invoice")
            .payment_hash()
            .to_string();
        ours.world.lock().expect("world").payments.insert(
            hash,
            PaymentState::Failed {
                reason: "expired".into(),
            },
        );
        guard
            .pay_invoice(&second, 10, 5)
            .await
            .expect("replacement");
    }

    /// The payment hash of `bolt11`.
    fn hash_of(bolt11: &str) -> String {
        let parsed = Bolt11Invoice::from_str(bolt11).expect("invoice");
        parsed.payment_hash().to_string()
    }

    #[tokio::test]
    async fn a_payment_seen_out_counts_without_a_record_of_it() {
        // Nobody can tell whether it was made (#139), so what it takes of the grant stays taken.
        let (ours, theirs) = nodes();
        let store = store("guard-no-record");
        let policy = policy();
        let mut invoices = Vec::new();
        for _ in 0..2 {
            let made = theirs.add_invoice(1_000_000, 600, "").await;
            invoices.push(made.expect("invoice"));
        }
        let (first, second) = (&invoices[0], &invoices[1]);
        let hash = hash_of(first);
        let world = || ours.world.lock().expect("world");
        let failed = || PaymentState::Failed {
            reason: "no route".into(),
        };
        let stored = |run: &str| store.grant(run).expect("read").expect("a grant");
        let seen_out = |run: &str| stored(run).paid[0].seen_out;

        // The node's answer to the payment shows it, or a later look does: here the agent stopped
        // before it had the answer.
        for (run, answer) in [
            ("buyer-1a", Ok(PaymentState::InFlight)),
            (
                "buyer-1b",
                Err(BackendError::Unavailable("no answer".into())),
            ),
        ] {
            let grant = Grant::new(run.into(), 10, ask(1_000, 0, 0), false);
            let guard = Guard::new(&ours, &store, &policy, grant);
            let at_once = answer.is_ok();
            world().pays_nothing = Some(answer);
            let _ = guard.pay_invoice(first, 10, 5).await;
            assert_eq!(seen_out(run), at_once, "{run}");
            if !at_once {
                world()
                    .payments
                    .insert(hash.clone(), PaymentState::InFlight);
                guard.payment_lookup(&hash).await.expect("lookup");
                assert!(seen_out(run), "{run}");
                world().payments.remove(&hash);
            }
            // After a restart, too.
            let guard = Guard::new(&ours, &store, &policy, stored(run));
            world().pays_nothing = None;
            let refused = guard.pay_invoice(second, 10, 5).await;
            assert!(refused.is_err(), "{run}: {refused:?}");

            // The same invoice may be paid again, and stays noted when that comes to nothing.
            world().pays_nothing = Some(Ok(failed()));
            guard.pay_invoice(first, 10, 5).await.expect("the same");
            assert!(seen_out(run), "{run}");
            world().pays_nothing = None;
            let refused = guard.pay_invoice(second, 10, 5).await;
            assert!(refused.is_err(), "{run}: {refused:?}");

            // The node's record says that it failed: another may be paid.
            world().payments.insert(hash.clone(), failed());
            let paid = guard.pay_invoice(second, 10, 5).await;
            paid.expect("a replacement");
            world().payments.clear();
        }
    }

    #[tokio::test]
    async fn a_payment_whose_record_said_that_it_failed_does_not_count_once_that_is_deleted() {
        // The run was told that it failed, and takes another invoice for what it owes.
        let (ours, theirs) = nodes();
        let store = store("guard-failed-deleted");
        let policy = policy();
        let grant = Grant::new("buyer-1e".into(), 10, ask(1_000, 0, 0), false);
        let guard = Guard::new(&ours, &store, &policy, grant);
        let first = theirs.add_invoice(1_000_000, 600, "").await;
        let first = first.expect("invoice");
        let second = theirs.add_invoice(1_000_000, 600, "").await;
        let hash = hash_of(&first);
        let world = || ours.world.lock().expect("world");
        let stored = || store.grant("buyer-1e").expect("read").expect("a grant");
        world().pays_nothing = Some(Ok(PaymentState::InFlight));
        guard.pay_invoice(&first, 10, 5).await.expect("under way");
        assert!(stored().paid[0].seen_out);
        let failed = PaymentState::Failed {
            reason: "no route".into(),
        };
        world().payments.insert(hash.clone(), failed);
        // While that cannot be saved, it counts.
        let away = store.dir.with_extension("away");
        let _ = std::fs::remove_dir_all(&away);
        std::fs::rename(&store.dir, &away).expect("move the store away");
        guard.payment_lookup(&hash).await.expect("lookup");
        std::fs::rename(&away, &store.dir).expect("move it back");
        assert!(guard.snapshot().paid[0].seen_out && stored().paid[0].seen_out);
        guard.payment_lookup(&hash).await.expect("lookup");
        assert!(!stored().paid[0].seen_out);
        world().payments.remove(&hash);
        world().pays_nothing = None;
        let guard = Guard::new(&ours, &store, &policy, stored());
        let paid = guard.pay_invoice(&second.expect("invoice"), 10, 5).await;
        paid.expect("a replacement");
    }

    #[tokio::test]
    async fn a_payment_never_seen_out_does_not_count_without_a_record_of_it() {
        // One that found no route may leave none.
        let (ours, theirs) = nodes();
        let store = store("guard-unseen");
        let policy = policy();
        let grant = Grant::new("buyer-1c".into(), 10, ask(1_000, 0, 0), false);
        let guard = Guard::new(&ours, &store, &policy, grant);
        let first = theirs.add_invoice(1_000_000, 600, "").await;
        let second = theirs.add_invoice(1_000_000, 600, "").await;
        let no_route = PaymentState::Failed {
            reason: "no route".into(),
        };
        ours.world.lock().expect("world").pays_nothing = Some(Ok(no_route));
        let first = first.expect("invoice");
        guard.pay_invoice(&first, 10, 5).await.expect("no route");
        // Left out of the file, so an agent from before the note reads it, and one of its files
        // is read here.
        let grant = store.grant("buyer-1c").expect("read").expect("a grant");
        assert_eq!((grant.paid.len(), grant.paid[0].seen_out), (1, false));
        assert!(
            !serde_json::to_string(&grant)
                .expect("json")
                .contains("seen_out")
        );
        ours.world.lock().expect("world").pays_nothing = None;
        let paid = guard.pay_invoice(&second.expect("invoice"), 10, 5).await;
        paid.expect("a replacement");
    }

    #[tokio::test]
    async fn a_note_that_cannot_be_saved_leaves_the_nodes_answer_standing() {
        let (ours, theirs) = nodes();
        let store = store("guard-unsaved");
        let policy = policy();
        let invoice = theirs.add_invoice(1_000_000, 600, "").await;
        let invoice = invoice.expect("invoice");
        let hash = hash_of(&invoice);
        let mut grant = Grant::new("buyer-1d".into(), 10, ask(1_000, 0, 0), false);
        grant.paid.push(Paid {
            hash: hash.clone(),
            msat: 1_000_000,
            seen_out: false,
        });
        let guard = Guard::new(&ours, &store, &policy, grant);
        let world = || ours.world.lock().expect("world");
        world()
            .payments
            .insert(hash.clone(), PaymentState::InFlight);
        let away = store.dir.with_extension("away");
        let _ = std::fs::remove_dir_all(&away);
        std::fs::rename(&store.dir, &away).expect("move the store away");
        let answer = guard.payment_lookup(&hash).await;
        assert_eq!(answer.expect("lookup"), Some(PaymentState::InFlight));
        let answer = guard.payment_state(&hash).await;
        assert_eq!(answer.expect("state"), PaymentState::InFlight);
        // It counts at once, also in the run's next step and without a record of it.
        let guard = Guard::new(&ours, &store, &policy, guard.into_grant());
        assert!(guard.snapshot().paid[0].seen_out);
        std::fs::rename(&away, &store.dir).expect("move it back");
        world().payments.remove(&hash);
        let second = theirs.add_invoice(1_000_000, 600, "").await;
        let second = second.expect("invoice");
        let refused = guard.pay_invoice(&second, 10, 5).await;
        assert!(refused.is_err(), "{refused:?}");
        assert_eq!(store.grant("buyer-1d").expect("read"), None);
        // Saved at the next answer that shows it.
        world()
            .payments
            .insert(hash.clone(), PaymentState::InFlight);
        guard.payment_state(&hash).await.expect("state");
        let grant = store.grant("buyer-1d").expect("read").expect("a grant");
        assert!(grant.paid[0].seen_out);
        assert_eq!(guard.into_grant(), grant);
    }

    #[tokio::test]
    async fn a_run_opens_the_capacity_it_was_granted_to_peers_that_are_allowed() {
        let (ours, theirs) = nodes();
        let store = store("guard-open");
        let mut policy = policy();
        let open = |capacity_sat: u64, peer: &str| OpenRequest {
            remote_pubkey: peer.to_string(),
            remote_addr: None,
            capacity_sat,
            announce: true,
            feerate_sat_vb: 2,
        };
        let stranger = format!("03{}", "33".repeat(32));

        let at_2 = |capacity_sat| Ask {
            feerate_sat_vb: 2,
            ..ask(0, capacity_sat, 0)
        };
        let grant = Grant::new("ring-0c".into(), 10, at_2(500_000), false);
        let guard = Guard::new(&ours, &store, &policy, grant);
        assert!(
            guard
                .open_channel(&open(500_001, &theirs.id()))
                .await
                .is_err()
        );
        // Nor at a higher funding fee rate than granted.
        let dearer = guard
            .open_channel(&OpenRequest {
                feerate_sat_vb: 3,
                ..open(500_000, &theirs.id())
            })
            .await
            .expect_err("a higher fee rate");
        assert!(dearer.to_string().contains("fee rate"), "{dearer}");
        assert_eq!(ours.world.lock().expect("world").channels.len(), 0);
        guard
            .open_channel(&open(500_000, &theirs.id()))
            .await
            .expect("as granted");
        // The grant is used up: no second channel, also when the node has no open under way.
        let after = std::time::Duration::from_secs(7);
        ours.world.lock().expect("world").open_ends_after = Some(after);
        assert_eq!(guard.may_still_open(&theirs.id(), after).await, Ok(false));
        assert!(guard.open_channel(&open(1, &theirs.id())).await.is_err());
        assert_eq!(ours.world.lock().expect("world").channels.len(), 1);
        assert_eq!(guard.into_grant().opened_sat, 500_000);

        // The other node refuses the channel, or our node cannot reach it: nothing was opened, so
        // the grant comes back and the run may ask again (#140).
        for refuses in [true, false] {
            let grant = Grant::new("ring-0e".into(), 10, at_2(500_000), false);
            let guard = Guard::new(&ours, &store, &policy, grant);
            match refuses {
                true => ours.world.lock().expect("world").refuse_opens = 1,
                false => ours.world.lock().expect("world").fail_opens = 1,
            }
            match guard.open_channel(&open(500_000, &theirs.id())).await {
                Err(BackendError::Rejected(_)) if refuses => {}
                Err(BackendError::Unavailable(_)) if !refuses => {}
                other => panic!("{other:?}"),
            }
            assert_eq!(guard.snapshot().opened_sat, 0);
            guard
                .open_channel(&open(500_000, &theirs.id()))
                .await
                .expect("asked again");
            assert_eq!(guard.into_grant().opened_sat, 500_000);
        }

        // No answer: the node may still open it, so the grant stays used up, and the run learns how
        // long that can take from the node itself (#154).
        let grant = Grant::new("ring-0f".into(), 10, at_2(500_000), false);
        let guard = Guard::new(&ours, &store, &policy, grant);
        ours.world.lock().expect("world").unanswered_opens = 1;
        let unanswered = guard.open_channel(&open(500_000, &theirs.id())).await;
        assert!(
            matches!(unanswered, Err(BackendError::MayOpen(_))),
            "{unanswered:?}"
        );
        assert_eq!(guard.snapshot().opened_sat, 500_000);
        let before = ours.world.lock().expect("world").opens_asked;
        // The next step, or the agent after a restart, has a guard of its own.
        let saved = || store.grant("ring-0f").expect("read").expect("there");
        let guard = Guard::new(&ours, &store, &policy, saved());
        for (ends_after, may) in [(None, true), (Some(after), false)] {
            assert!(
                guard
                    .open_channel(&open(500_000, &theirs.id()))
                    .await
                    .is_err()
            );
            ours.world.lock().expect("world").open_ends_after = ends_after;
            assert_eq!(guard.may_still_open(&theirs.id(), after).await, Ok(may));
        }
        // It is over, by the node's word. That says nothing of an open to another node.
        assert_eq!(guard.may_still_open(&stranger, after).await, Ok(false));
        let again = open(500_000, &theirs.id());
        assert!(guard.open_channel(&again).await.is_err());
        assert_eq!(ours.world.lock().expect("world").opens_asked, before);
        // Another may take its place, and counts like the first: also when the agent stops before
        // the node has answered.
        assert_eq!(guard.may_still_open(&theirs.id(), after).await, Ok(false));
        ours.world.lock().expect("world").silent_opens = true;
        tokio::select! {
            biased;
            answer = guard.open_channel(&again) => panic!("{answer:?}"),
            () = std::future::ready(()) => {}
        }
        ours.world.lock().expect("world").silent_opens = false;
        assert!(guard.open_channel(&again).await.is_err());
        let guard = Guard::new(&ours, &store, &policy, saved());
        assert!(guard.open_channel(&again).await.is_err());
        assert_eq!(ours.world.lock().expect("world").opens_asked, before + 1);
        // A channel uses the grant up.
        assert_eq!(guard.may_still_open(&theirs.id(), after).await, Ok(false));
        guard.open_channel(&again).await.expect("in its place");
        assert_eq!(guard.may_still_open(&theirs.id(), after).await, Ok(false));
        assert!(guard.open_channel(&again).await.is_err());
        assert_eq!(guard.into_grant(), saved());
        assert_eq!(saved().opened_sat, 500_000);

        // With a list of peers, a node outside it gets no channel, whatever was granted. A run
        // that asks first gets the same answer.
        assert_eq!(guard.refuses_peer(&stranger), None, "no list");
        policy.allowed_peers = vec![theirs.id()];
        let grant = Grant::new("ring-0d".into(), 10, at_2(500_000), true);
        let guard = Guard::new(&ours, &store, &policy, grant);
        let why = guard.refuses_peer(&stranger).expect("not listed");
        assert!(
            why.contains(&stranger) && why.contains("allowed_peers"),
            "{why}"
        );
        assert_eq!(guard.refuses_peer(&theirs.id()), None);
        let refused = guard
            .open_channel(&open(100_000, &stranger))
            .await
            .expect_err("not listed");
        assert!(refused.to_string().contains("allowed_peers"), "{refused}");
        guard
            .open_channel(&open(100_000, &theirs.id()))
            .await
            .expect("listed");
        // A run that was granted no payments makes none.
        let invoice = theirs.add_invoice(1_000, 600, "").await.expect("invoice");
        assert!(guard.pay_invoice(&invoice, 10, 5).await.is_err());
    }
}
