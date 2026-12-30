//! The Core Lightning backend: `lightningd`'s JSON-RPC socket (`lightning-rpc`, the one
//! `lightning-cli` uses), with the [`hold`](https://github.com/BoltzExchange/hold) plugin for hold
//! invoices. Measured against a real node in `spikes/cln-m3/RESULTS.md`.
//!
//! - **The socket is the whole node.** Whoever can open it can do anything `lightning-cli` can;
//!   there is no narrower credential for a local client. The agent runs as the node's user, or
//!   as one that user lets in.
//! - **Hold invoices need the `hold` plugin** (`holdinvoice`, `listholdinvoices`,
//!   `settleholdinvoice`, `cancelholdinvoice`). Without it those four methods fail, and the node
//!   can still buy a lease or sit in a ring. Through the plugin's RPC a hold invoice always
//!   locks for [`HOLD_PLUGIN_CLTV_DELTA`] blocks, expires after an hour and has no description:
//!   a request for a longer lock is refused (and
//!   [`LightningBackend::max_hold_cltv_delta`] says so beforehand); the expiry and the
//!   description asked for are not used. The plugin gives a held payment back 3 blocks before
//!   it would expire.
//! - **Payments** are started with `pay` on a connection of its own and followed with
//!   `listpays`: `pay` answers only when the payment is over, which for a hold invoice is when
//!   the payee settles. While it looks for a route nothing is out, and it may end that way: until
//!   the node shows a payment out, the answer is that this cannot be told yet.
//! - **Confirmations** of a channel are counted from its short channel id and the node's own
//!   height; a channel that has no short channel id yet counts as unconfirmed.
//! - **`graph_channels` is not supported**: the node's graph names channels by short channel
//!   id, never by funding outpoint. Only an instance needs it.
//! - Core Lightning follows the chain by polling: for a few seconds after a block its height,
//!   and what depends on it, lags.
//!
//! Every RPC has a deadline (except the `pay` that is left running). Errors carry the node's
//! own text only.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use cln_rpc::ClnRpc;
use serde_json::{Value, json};

use crate::hexutil::{hash32, node_key};
use crate::{
    BackendError, ChannelType, ChannelView, ClosedChannel, Closer, GraphChannel,
    HoldInvoiceRequest, HoldState, InvoiceStatus, LightningBackend, NodeInfo, OpenRequest,
    PaymentState,
};

/// Deadline for one RPC.
const RPC_TIMEOUT: Duration = Duration::from_secs(30);
/// Deadline for opening a channel, which waits for the other node.
const OPEN_TIMEOUT: Duration = Duration::from_secs(120);
/// How long an open that Core Lightning goes on with may be missing from its list of channels: it
/// is there from the first message to the other node on ([`OPENING_STATES`]), and before that
/// Core Lightning only connects to that node, which takes it a minute at most for each address it
/// knows of. We have connected by then, so there is seldom anything left to do.
const OPEN_LISTED_AFTER: Duration = Duration::from_secs(30 * 60);
/// How often a payment is looked at while waiting for it.
const POLL: Duration = Duration::from_millis(500);
/// The lock time the `hold` plugin's `holdinvoice` gives every invoice, in blocks. It cannot be
/// set through the plugin's RPC; each invoice made is checked against what was asked.
pub const HOLD_PLUGIN_CLTV_DELTA: u32 = 80;
/// JSON-RPC's "invalid params": how the node answers a node id it cannot parse.
const INVALID_PARAMS: i32 = -32602;

/// One call on a connection of its own, as `lightning-cli` makes it.
async fn call_on(socket: &Path, method: &str, params: Value) -> Result<Value, BackendError> {
    call(&mut connected(socket).await?, method, params).await
}

/// A connection to the node. Where it fails, the node was not asked for anything.
async fn connected(socket: &Path) -> Result<ClnRpc, BackendError> {
    // Whoever can connect to this socket is the node: refuse one that is
    // writable by group or others before opening it.
    crate::secret::check_cln_socket(socket).map_err(|e| {
        BackendError::Unavailable(format!(
            "Core Lightning's RPC socket {}: {e}",
            socket.display()
        ))
    })?;
    ClnRpc::new(socket).await.map_err(|_| {
        BackendError::Unavailable("Core Lightning's RPC socket cannot be opened".into())
    })
}

async fn call(rpc: &mut ClnRpc, method: &str, params: Value) -> Result<Value, BackendError> {
    rpc.call_raw::<Value, Value>(method, &params)
        .await
        .map_err(|e| match e.code {
            // No code: the socket or the answer failed, not the request.
            None => BackendError::Unavailable(e.message),
            Some(INVALID_PARAMS) => {
                BackendError::Rejected(format!("invalid request: {}", e.message))
            }
            Some(_) => BackendError::Rejected(e.message),
        })
}

fn text<'a>(value: &'a Value, key: &str, what: &str) -> Result<&'a str, BackendError> {
    value[key]
        .as_str()
        .ok_or_else(|| BackendError::Unavailable(format!("Core Lightning's answer has no {what}")))
}

/// A millisatoshi amount, which older nodes wrote as `"123msat"`.
fn msat(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str()?.strip_suffix("msat")?.parse().ok())
}

/// Channel states in which a lease or a ring can count on a channel; any other state is closing
/// or gone.
const LIVE_STATES: [&str; 5] = [
    "OPENINGD",
    "CHANNELD_AWAITING_LOCKIN",
    "DUALOPEND_AWAITING_LOCKIN",
    "CHANNELD_NORMAL",
    "CHANNELD_AWAITING_SPLICE",
];

/// The states of a channel that is still being agreed on. Core Lightning waits for the other node
/// in these for as long as it stays connected.
const OPENING_STATES: [&str; 4] = [
    "OPENINGD",
    "DUALOPEND_OPEN_INIT",
    "DUALOPEND_OPEN_COMMIT_READY",
    "DUALOPEND_OPEN_COMMITTED",
];

/// Who closed a channel, from a `closer` field (`local` or `remote`, absent when unknown).
fn closer_of(value: &Value) -> Closer {
    match value.as_str() {
        Some("local") => Closer::Local,
        Some("remote") => Closer::Remote,
        _ => Closer::Unknown,
    }
}

/// `txid:vout` split into its parts.
fn outpoint_parts(outpoint: &str) -> Result<(&str, u64), BackendError> {
    outpoint
        .rsplit_once(':')
        .and_then(|(txid, vout)| Some((txid, vout.parse().ok()?)))
        .filter(|(txid, _)| txid.len() == 64 && txid.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| BackendError::Rejected("a funding outpoint must be txid:vout".into()))
}

/// Unix seconds now.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The block a short channel id (`block x tx x output`) names.
fn scid_block(scid: &str) -> Option<u32> {
    scid.split('x').next()?.parse().ok()
}

/// A Core Lightning node reached over its JSON-RPC socket.
pub struct ClnBackend {
    socket: PathBuf,
    labels: AtomicU64,
    gap: crate::ReconnectGap,
    /// The `pay` calls left running, by payment hash.
    paying: Mutex<HashMap<String, tokio::task::AbortHandle>>,
}

impl ClnBackend {
    /// A backend for the node whose RPC socket is at `rpc_socket`
    /// (`<lightning-dir>/<network>/lightning-rpc`). Nothing is opened yet: a wrong path shows
    /// up on the first call.
    pub fn connect(rpc_socket: &Path) -> Self {
        ClnBackend {
            socket: rpc_socket.to_path_buf(),
            labels: AtomicU64::new(0),
            gap: crate::ReconnectGap::default(),
            paying: Mutex::default(),
        }
    }

    async fn rpc(&self, method: &str, params: Value) -> Result<Value, BackendError> {
        match tokio::time::timeout(RPC_TIMEOUT, call_on(&self.socket, method, params)).await {
            Ok(answer) => answer,
            Err(_) => Err(BackendError::Unavailable(
                "Core Lightning did not answer in time".into(),
            )),
        }
    }

    /// True while a `pay` of ours for `payment_hash` still runs.
    fn still_paying(&self, payment_hash: &str) -> bool {
        let mut paying = self.paying.lock().unwrap_or_else(PoisonError::into_inner);
        paying.retain(|_, call| !call.is_finished());
        paying.contains_key(payment_hash)
    }

    /// The node's record of an outbound payment, if it has one. While a `pay` of ours still runs,
    /// that there is none, or that it failed, is an error: the next try may go out yet.
    async fn pay_record(&self, payment_hash: &str) -> Result<Option<PaymentState>, BackendError> {
        // Before the record is read: what a `pay` that ends meanwhile came to is in that record.
        let still_paying = self.still_paying(payment_hash);
        let answer = self
            .rpc("listpays", json!({"payment_hash": payment_hash}))
            .await?;
        // An empty list says that the node has no such payment. An answer without the list says
        // nothing, and must not be taken for that.
        let pays = answer["pays"].as_array().ok_or_else(|| {
            BackendError::Unavailable("Core Lightning's answer has no list of payments".into())
        })?;
        let pay = pays.last();
        if still_paying && pay.is_none_or(|pay| pay["status"] == "failed") {
            return Err(BackendError::Undecided(
                "Core Lightning is still looking for a route for the payment".into(),
            ));
        }
        let Some(pay) = pay else {
            return Ok(None);
        };
        Ok(Some(match pay["status"].as_str() {
            Some("complete") => match pay["preimage"].as_str() {
                Some(preimage) => PaymentState::Succeeded {
                    preimage: preimage.to_string(),
                },
                None => PaymentState::InFlight,
            },
            Some("failed") => PaymentState::Failed {
                reason: "the payment failed".into(),
            },
            _ => PaymentState::InFlight,
        }))
    }

    async fn height(&self) -> Result<u32, BackendError> {
        let info = self.rpc("getinfo", json!({})).await?;
        let height = info["blockheight"].as_u64().unwrap_or(0);
        Ok(u32::try_from(height).unwrap_or(u32::MAX))
    }
}

#[async_trait]
impl LightningBackend for ClnBackend {
    async fn node_info(&self) -> Result<NodeInfo, BackendError> {
        let info = self.rpc("getinfo", json!({})).await?;
        let height = info["blockheight"].as_u64().unwrap_or(0);
        Ok(NodeInfo {
            node_pubkey: text(&info, "id", "node id")?.to_string(),
            network: text(&info, "network", "network")?.to_string(),
            block_height: u32::try_from(height).unwrap_or(u32::MAX),
            // The node says so itself while it is behind.
            synced: info.get("warning_bitcoind_sync").is_none()
                && info.get("warning_lightningd_sync").is_none(),
        })
    }

    async fn sign_message(&self, msg: &[u8]) -> Result<String, BackendError> {
        let message = std::str::from_utf8(msg).map_err(|_| {
            BackendError::Rejected("Core Lightning signs text only; the message is not text".into())
        })?;
        let answer = self.rpc("signmessage", json!({"message": message})).await?;
        Ok(text(&answer, "zbase", "signature")?.to_string())
    }

    fn max_hold_cltv_delta(&self) -> Option<u32> {
        Some(HOLD_PLUGIN_CLTV_DELTA)
    }

    async fn add_hold_invoice(&self, req: &HoldInvoiceRequest) -> Result<String, BackendError> {
        hash32(&req.payment_hash, "payment hash")?;
        if req.cltv_delta > HOLD_PLUGIN_CLTV_DELTA {
            return Err(BackendError::Rejected(format!(
                "the hold plugin locks a payment for {HOLD_PLUGIN_CLTV_DELTA} blocks; {} were \
                 asked for",
                req.cltv_delta
            )));
        }
        let made = self
            .rpc(
                "holdinvoice",
                json!({"payment_hash": req.payment_hash, "amount": req.amount_msat}),
            )
            .await?;
        let bolt11 = text(&made, "bolt11", "invoice")?.to_string();
        // What the plugin gave is what counts, not what it is known to give: a shorter lock
        // than asked for is not what the caller agreed to.
        let decoded = self.rpc("decode", json!({"string": bolt11})).await?;
        let lock = decoded["min_final_cltv_expiry"].as_u64().unwrap_or(0);
        if lock < u64::from(req.cltv_delta) {
            let _ = self
                .rpc(
                    "cancelholdinvoice",
                    json!({"payment_hash": req.payment_hash}),
                )
                .await;
            return Err(BackendError::Rejected(format!(
                "the hold plugin made an invoice that locks for {lock} blocks; {} were asked for",
                req.cltv_delta
            )));
        }
        Ok(bolt11)
    }

    async fn hold_invoice_state(&self, payment_hash: &str) -> Result<HoldState, BackendError> {
        hash32(payment_hash, "payment hash")?;
        let answer = self
            .rpc("listholdinvoices", json!({"payment_hash": payment_hash}))
            .await?;
        let Some(invoice) = answer["holdinvoices"]
            .as_array()
            .and_then(|all| all.first())
        else {
            return Err(BackendError::Rejected(
                "Core Lightning's hold plugin reported no such invoice".into(),
            ));
        };
        match invoice["state"].as_str() {
            Some("unpaid") => Ok(HoldState::Open),
            Some("accepted") => Ok(HoldState::Accepted),
            Some("paid") => Ok(HoldState::Settled),
            Some("cancelled") => Ok(HoldState::Canceled),
            _ => Err(BackendError::Unavailable(
                "the hold plugin reported a state this backend does not know".into(),
            )),
        }
    }

    async fn hold_htlc_expiry(&self, payment_hash: &str) -> Result<Option<u32>, BackendError> {
        hash32(payment_hash, "payment hash")?;
        let answer = self
            .rpc("listholdinvoices", json!({"payment_hash": payment_hash}))
            .await?;
        let Some(invoice) = answer["holdinvoices"]
            .as_array()
            .and_then(|all| all.first())
        else {
            return Err(BackendError::Rejected(
                "Core Lightning's hold plugin reported no such invoice".into(),
            ));
        };
        if invoice["state"].as_str() != Some("accepted") {
            return Ok(None);
        }
        Ok(invoice["htlcs"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|htlc| htlc["state"].as_str() == Some("accepted"))
            .filter_map(|htlc| htlc["cltv_expiry"].as_u64())
            .filter_map(|expiry| u32::try_from(expiry).ok())
            .min())
    }

    async fn settle_hold_invoice(&self, preimage: &str) -> Result<(), BackendError> {
        hash32(preimage, "preimage")?;
        self.rpc("settleholdinvoice", json!({"preimage": preimage}))
            .await
            .map(|_| ())
    }

    async fn cancel_hold_invoice(&self, payment_hash: &str) -> Result<(), BackendError> {
        hash32(payment_hash, "payment hash")?;
        self.rpc("cancelholdinvoice", json!({"payment_hash": payment_hash}))
            .await
            .map(|_| ())
    }

    async fn pay_invoice(
        &self,
        bolt11: &str,
        max_fee_msat: u64,
        wait_secs: u32,
    ) -> Result<PaymentState, BackendError> {
        let decoded = self.rpc("decode", json!({"string": bolt11})).await?;
        let payment_hash = text(&decoded, "payment_hash", "payment hash")?.to_string();
        // By the trait's rule, paying again while the payment is under way or once it is made
        // starts nothing and answers where it stands. (The node itself refuses the first and
        // answers the second.)
        match self.pay_record(&payment_hash).await? {
            Some(PaymentState::Failed { .. }) | None => {}
            Some(standing) => return Ok(standing),
        }
        // `pay` answers only when the payment is over; for a hold invoice that is when the
        // payee settles. It is left running on its own connection and followed from here.
        let socket = self.socket.clone();
        let params = json!({"bolt11": bolt11, "maxfee": max_fee_msat});
        let paying = tokio::spawn(async move { call_on(&socket, "pay", params).await });
        self.paying
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(payment_hash.clone(), paying.abort_handle());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(u64::from(wait_secs));
        loop {
            if paying.is_finished() {
                // Over, one way or the other: the node's record says which. A refusal with no
                // payment made (no route, not enough funds) is passed on.
                let outcome = paying.await;
                return match (self.pay_record(&payment_hash).await?, outcome) {
                    (Some(state), _) => Ok(state),
                    (None, Ok(Err(refusal))) => Err(refusal),
                    (None, _) => Err(BackendError::Unavailable(
                        "Core Lightning made no record of the payment".into(),
                    )),
                };
            }
            // Still unresolved when the caller's wait ran out: the node keeps paying. Only its
            // record says that the payment is out: `pay` may yet end without having sent any. So
            // while the record cannot be read, it is not known either.
            if tokio::time::Instant::now() >= deadline {
                match self.pay_record(&payment_hash).await {
                    Ok(Some(state)) => return Ok(state),
                    // `pay` ended just now: the next round looks at what it came to.
                    Ok(None) => {}
                    Err(e @ BackendError::Undecided(_)) => return Err(e),
                    Err(e) => return Err(BackendError::Undecided(e.to_string())),
                }
            }
            tokio::time::sleep(POLL).await;
        }
    }

    async fn payment_state(&self, payment_hash: &str) -> Result<PaymentState, BackendError> {
        hash32(payment_hash, "payment hash")?;
        self.pay_record(payment_hash)
            .await?
            .ok_or_else(|| BackendError::Rejected("Core Lightning reported no such payment".into()))
    }

    async fn payment_lookup(
        &self,
        payment_hash: &str,
    ) -> Result<Option<PaymentState>, BackendError> {
        hash32(payment_hash, "payment hash")?;
        // `listpays` answers an empty list for a hash this node never paid.
        self.pay_record(payment_hash).await
    }

    async fn add_invoice(
        &self,
        amount_msat: u64,
        expiry_secs: u32,
        description: &str,
    ) -> Result<String, BackendError> {
        // A label must be new; the time and a counter make it so.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let label = format!(
            "bipnip-{now}-{}",
            self.labels.fetch_add(1, Ordering::Relaxed)
        );
        let answer = self
            .rpc(
                "invoice",
                json!({
                    "amount_msat": amount_msat,
                    "label": label,
                    "description": description,
                    "expiry": expiry_secs,
                }),
            )
            .await?;
        Ok(text(&answer, "bolt11", "invoice")?.to_string())
    }

    async fn invoice_state(&self, bolt11: &str) -> Result<InvoiceStatus, BackendError> {
        let answer = self
            .rpc("listinvoices", json!({"invstring": bolt11}))
            .await?;
        let Some(invoice) = answer["invoices"].as_array().and_then(|all| all.first()) else {
            // Its plugin `autoclean` or its user can delete an old invoice, a paid one too. Past the
            // time it names itself it can no longer be paid, but it may have been.
            let decoded = self.rpc("decode", json!({"string": bolt11})).await?;
            let created_at = decoded["created_at"].as_u64();
            let expires_at = created_at.zip(decoded["expiry"].as_u64());
            if expires_at.is_some_and(|(at, for_secs)| unix_now() >= at.saturating_add(for_secs)) {
                return Ok(InvoiceStatus::Unknown);
            }
            return Err(BackendError::Rejected(
                "Core Lightning reported no such invoice".into(),
            ));
        };
        match invoice["status"].as_str() {
            Some("paid") => Ok(InvoiceStatus::Paid),
            Some("expired") => Ok(InvoiceStatus::Expired),
            Some("unpaid") => match invoice["expires_at"].as_u64() {
                Some(at) if unix_now() >= at => Ok(InvoiceStatus::Expired),
                _ => Ok(InvoiceStatus::Unpaid),
            },
            _ => Err(BackendError::Unavailable(
                "Core Lightning reported an invoice state this backend does not know".into(),
            )),
        }
    }

    async fn connect(&self, remote_pubkey: &str, remote_addr: &str) -> Result<(), BackendError> {
        node_key(remote_pubkey)?;
        let Some((host, port)) = remote_addr.rsplit_once(':') else {
            return Err(BackendError::Rejected(
                "a peer's address must be host:port".into(),
            ));
        };
        let port: u16 = port
            .parse()
            .map_err(|_| BackendError::Rejected("a peer's address must be host:port".into()))?;
        self.rpc(
            "connect",
            json!({"id": remote_pubkey, "host": host, "port": port}),
        )
        .await
        .map(|_| ())
    }

    async fn reconnect(&self, remote_pubkey: &str) -> Result<(), BackendError> {
        node_key(remote_pubkey)?;
        self.gap.take(remote_pubkey, std::time::Instant::now())?;
        // Core Lightning connects again by itself to a peer it has a channel with.
        self.rpc("disconnect", json!({"id": remote_pubkey, "force": true}))
            .await
            .map(|_| ())
    }

    async fn open_channel(&self, req: &OpenRequest) -> Result<String, BackendError> {
        node_key(&req.remote_pubkey)?;
        if let Some(address) = &req.remote_addr {
            self.connect(&req.remote_pubkey, address).await?;
        }
        // Core Lightning takes a fee rate per 1000 vbytes.
        let feerate = format!("{}perkb", req.feerate_sat_vb.saturating_mul(1000));
        // Without an answer the node goes on with it, for as long as the other node stays
        // connected ([`LightningBackend::may_still_open`]).
        let params = json!({
            "id": req.remote_pubkey,
            "amount": req.capacity_sat,
            "feerate": feerate,
            "announce": req.announce,
        });
        let mut rpc = connected(&self.socket).await?;
        let asked = call(&mut rpc, "fundchannel", params);
        let Ok(answer) = tokio::time::timeout(OPEN_TIMEOUT, asked).await else {
            return Err(BackendError::MayOpen(
                "Core Lightning did not answer in time".into(),
            ));
        };
        // Nor is it over if the connection ends: Core Lightning goes on with a call nobody waits
        // for any more. A node that stopped looks the same from here, and its list tells later.
        let answer = answer.map_err(BackendError::after_open)?;
        let txid =
            text(&answer, "txid", "funding transaction").map_err(BackendError::after_open)?;
        let Some(output) = answer["outnum"].as_u64() else {
            return Err(BackendError::MayOpen(
                "Core Lightning's answer has no funding output".into(),
            ));
        };
        Ok(format!("{txid}:{output}"))
    }

    async fn may_still_open(
        &self,
        remote_pubkey: &str,
        ago: Duration,
    ) -> Result<bool, BackendError> {
        node_key(remote_pubkey)?;
        if ago < OPEN_LISTED_AFTER {
            return Ok(true);
        }
        let answer = self
            .rpc("listpeerchannels", json!({"id": remote_pubkey}))
            .await?;
        let channels = answer["channels"].as_array().ok_or_else(|| {
            BackendError::Unavailable("Core Lightning's answer has no channels".into())
        })?;
        Ok(channels.iter().any(|channel| {
            channel["opener"].as_str() != Some("remote")
                && channel["state"]
                    .as_str()
                    .is_none_or(|state| OPENING_STATES.contains(&state))
        }))
    }

    async fn channels_with(&self, remote_pubkey: &str) -> Result<Vec<ChannelView>, BackendError> {
        node_key(remote_pubkey)?;
        let answer = self
            .rpc("listpeerchannels", json!({"id": remote_pubkey}))
            .await?;
        let height = self.height().await?;
        let channels = answer["channels"].as_array().cloned().unwrap_or_default();
        Ok(channels
            .iter()
            .filter_map(|channel| live_channel(channel, remote_pubkey, height))
            .collect())
    }

    async fn closed_channel(
        &self,
        remote_pubkey: &str,
        funding_outpoint: &str,
    ) -> Result<Option<ClosedChannel>, BackendError> {
        node_key(remote_pubkey)?;
        let (txid, vout) = outpoint_parts(funding_outpoint)?;
        let funded_at = |channel: &&Value| {
            channel["funding_txid"].as_str() == Some(txid)
                && channel["funding_outnum"].as_u64() == Some(vout)
        };
        // A channel that is still closing is listed with its peer, in a closing state.
        let peer = self
            .rpc("listpeerchannels", json!({"id": remote_pubkey}))
            .await?;
        if let Some(channel) = peer["channels"]
            .as_array()
            .and_then(|all| all.iter().find(funded_at))
        {
            let state = channel["state"].as_str().unwrap_or_default();
            if LIVE_STATES.contains(&state) {
                return Ok(None);
            }
            return Ok(Some(ClosedChannel {
                closer: closer_of(&channel["closer"]),
                close_height: None,
                settling: false,
            }));
        }
        // Once its outputs are settled it moves to the closed list, which gives no height.
        let closed = self
            .rpc("listclosedchannels", json!({"id": remote_pubkey}))
            .await?;
        Ok(closed["closedchannels"]
            .as_array()
            .and_then(|all| all.iter().find(funded_at))
            .map(|channel| ClosedChannel {
                closer: closer_of(&channel["closer"]),
                close_height: None,
                settling: false,
            }))
    }

    /// A channel leaves the live states the moment Core Lightning sees its close.
    fn close_lag_blocks(&self) -> u32 {
        0
    }

    async fn graph_node(&self, node_pubkey: &str) -> Result<Option<(u32, u64)>, BackendError> {
        node_key(node_pubkey)?;
        let listed = match self
            .rpc("listchannels", json!({"source": node_pubkey}))
            .await
        {
            Ok(answer) => answer,
            // Hex of the right length that is no point on the curve: the node refuses to look
            // it up. It is in nobody's graph.
            Err(BackendError::Rejected(why)) if why.starts_with("invalid request") => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let channels = listed["channels"].as_array().cloned().unwrap_or_default();
        if channels.is_empty() {
            // A node the graph knows without a public channel, or one it has never heard of.
            let nodes = self.rpc("listnodes", json!({"id": node_pubkey})).await?;
            let known = nodes["nodes"].as_array().is_some_and(|all| !all.is_empty());
            return Ok(known.then_some((0, 0)));
        }
        let capacity_sat = channels
            .iter()
            .filter_map(|channel| msat(&channel["amount_msat"]))
            .fold(0u64, |sum, amount| sum.saturating_add(amount / 1000));
        let count = u32::try_from(channels.len()).unwrap_or(u32::MAX);
        Ok(Some((count, capacity_sat)))
    }

    async fn graph_channels(&self, node_pubkey: &str) -> Result<Vec<GraphChannel>, BackendError> {
        node_key(node_pubkey)?;
        Err(BackendError::Unsupported(
            "Core Lightning's graph names channels by short channel id, not by funding outpoint",
        ))
    }
}

/// A channel with `remote_pubkey` in `listpeerchannels`, while our node's best block is `height`.
/// `None` when it is closing or gone: a lease or a ring cannot count on it.
fn live_channel(channel: &Value, remote_pubkey: &str, height: u32) -> Option<ChannelView> {
    let state = channel["state"].as_str()?;
    if !LIVE_STATES.contains(&state) {
        return None;
    }
    let txid = channel["funding_txid"].as_str()?;
    let output = channel["funding_outnum"].as_u64()?;
    let confirmations = channel["short_channel_id"]
        .as_str()
        .and_then(scid_block)
        .map_or(0, |block| height.saturating_add(1).saturating_sub(block));
    Some(ChannelView {
        remote_pubkey: remote_pubkey.to_string(),
        funding_outpoint: format!("{txid}:{output}"),
        channel_id: channel["channel_id"].as_str().map(str::to_string),
        capacity_sat: msat(&channel["total_msat"])? / 1000,
        local_initiator: channel["opener"].as_str() == Some("local"),
        announced: channel["private"].as_bool() == Some(false),
        confirmations,
        active: state == "CHANNELD_NORMAL" && channel["peer_connected"].as_bool() == Some(true),
        channel_type: channel_type(&channel["channel_type"]),
    })
}

/// The channel type in `listpeerchannels`' `channel_type`: its feature bits. A channel without
/// one (a node too old to say) is of a type not reported.
fn channel_type(channel_type: &Value) -> ChannelType {
    let Some(bits) = channel_type["bits"].as_array() else {
        return ChannelType::Unknown;
    };
    let mut read = Vec::with_capacity(bits.len());
    for bit in bits {
        match bit.as_u64().and_then(|bit| u32::try_from(bit).ok()) {
            Some(bit) => read.push(bit),
            None => return ChannelType::Unknown,
        }
    }
    ChannelType::from_feature_bits(read)
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;

    use super::*;

    #[test]
    fn channel_types_come_from_the_feature_bits() {
        let anchors = json!({"bits": [12, 22], "names": ["static_remotekey/even", "anchors/even"]});
        assert_eq!(channel_type(&anchors), ChannelType::Anchors);
        assert_eq!(
            channel_type(&json!({"bits": [12]})),
            ChannelType::Other("static_remotekey")
        );
        assert_eq!(
            channel_type(&json!({"bits": []})),
            ChannelType::Other("legacy")
        );
        assert_eq!(channel_type(&Value::Null), ChannelType::Unknown);
        assert_eq!(channel_type(&json!({"bits": ["22"]})), ChannelType::Unknown);
    }

    /// Core Lightning lists a spliced channel under its new funding transaction, with the short
    /// channel id and the capacity that go with it. Its `channel_id` stays.
    #[test]
    fn a_spliced_channel_keeps_its_id() {
        let mut channel = json!({
            "state": "CHANNELD_NORMAL", "peer_connected": true, "opener": "local",
            "private": false, "total_msat": 2_000_000_000u64, "short_channel_id": "101x1x0",
            "channel_id": "5a".repeat(32), "funding_txid": "ab".repeat(32), "funding_outnum": 0,
        });
        let view = |channel: &Value| live_channel(channel, "02", 210).expect("it is open");
        let before = view(&channel);
        assert_eq!(
            (before.confirmations, before.capacity_sat),
            (110, 2_000_000)
        );
        // While the splice waits for its confirmations the channel is open as before.
        channel["state"] = json!("CHANNELD_AWAITING_SPLICE");
        assert_eq!(view(&channel).channel_id, before.channel_id);
        channel["state"] = json!("CHANNELD_NORMAL");
        channel["funding_txid"] = json!("cd".repeat(32));
        channel["short_channel_id"] = json!("201x4x0");
        channel["total_msat"] = json!(3_000_000_000u64);
        let after = view(&channel);
        assert_eq!((after.confirmations, after.capacity_sat), (10, 3_000_000));
        assert_ne!(after.funding_outpoint, before.funding_outpoint);
        assert_eq!(after.channel_id, before.channel_id);
        assert!(
            after
                .names()
                .any(|name| before.names().any(|known| known == name))
        );
        // A node that gives no id is known by its outpoint alone.
        channel["channel_id"] = Value::Null;
        let names: Vec<_> = view(&channel).names().map(str::to_string).collect();
        assert_eq!(names, [after.funding_outpoint]);
        channel["state"] = json!("ONCHAIN");
        assert_eq!(live_channel(&channel, "02", 210), None);
    }

    #[test]
    fn outpoints_and_closers_are_read_strictly() {
        let txid = "ab".repeat(32);
        assert_eq!(outpoint_parts(&format!("{txid}:1")), Ok((txid.as_str(), 1)));
        let (no_vout, bad_vout) = (format!("{txid}:"), format!("{txid}:x"));
        for bad in [
            "",
            ":1",
            "ab:1",
            no_vout.as_str(),
            bad_vout.as_str(),
            txid.as_str(),
        ] {
            assert!(outpoint_parts(bad).is_err(), "{bad}");
        }
        assert_eq!(closer_of(&json!("local")), Closer::Local);
        assert_eq!(closer_of(&json!("remote")), Closer::Remote);
        assert_eq!(closer_of(&Value::Null), Closer::Unknown);
        assert_eq!(closer_of(&json!("mutual")), Closer::Unknown);
    }

    /// A node that gives each call the next of these answers to its method, and none where that is
    /// null. Returns its RPC socket, and the calls left without an answer: to drop one ends it.
    fn node_answering(
        name: &str,
        mut answers: Vec<(&'static str, Value)>,
    ) -> (PathBuf, Arc<Mutex<Vec<UnixStream>>>) {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("bipnip-cln-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let socket = dir.join("lightning-rpc");
        let _ = std::fs::remove_file(&socket);
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600)).expect("mode");
        let unanswered = Arc::new(Mutex::new(Vec::new()));
        let held = unanswered.clone();
        std::thread::spawn(move || {
            while !answers.is_empty() {
                let (mut stream, _) = listener.accept().expect("accept");
                let mut requests = serde_json::Deserializer::from_reader(&stream).into_iter();
                let request: Value = requests.next().expect("a request").expect("JSON");
                let next = (answers.iter()).position(|(method, _)| request["method"] == **method);
                let (_, answer) = answers.remove(next.expect("an answer for the method"));
                if answer.is_null() {
                    held.lock().expect("held").push(stream);
                    continue;
                }
                let line = json!({"jsonrpc": "2.0", "id": request["id"], "result": answer});
                let line = format!("{line}\n\n");
                stream.write_all(line.as_bytes()).expect("write");
            }
        });
        (socket, unanswered)
    }

    #[test]
    fn an_answer_without_a_list_of_payments_is_not_no_record() {
        let answers = vec![
            json!({"pays": []}),
            json!({}),
            json!({"pays": null}),
            json!({"pays": [{"status": "pending"}]}),
        ];
        let answers = answers.into_iter().map(|answer| ("listpays", answer));
        let node = ClnBackend::connect(&node_answering("pays", answers.collect()).0);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let lookup = || runtime.block_on(node.payment_lookup(&"11".repeat(32)));
        assert_eq!(lookup(), Ok(None));
        for _ in 0..2 {
            let unclear = lookup();
            assert!(
                matches!(unclear, Err(BackendError::Unavailable(_))),
                "{unclear:?}"
            );
        }
        assert_eq!(lookup(), Ok(Some(PaymentState::InFlight)));
    }

    #[test]
    fn a_payment_the_node_has_is_undecided_while_its_record_cannot_be_read() {
        let answers = vec![
            ("decode", json!({"payment_hash": "33".repeat(32)})),
            ("listpays", json!({"pays": []})),
            ("pay", Value::Null),
            ("listpays", json!({})),
        ];
        let (socket, unanswered) = node_answering("unread", answers);
        let node = ClnBackend::connect(&socket);
        let paid = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(node.pay_invoice("lnbcrt1", 0, 0));
        assert!(matches!(paid, Err(BackendError::Undecided(_))), "{paid:?}");
        drop(unanswered);
    }

    #[test]
    fn a_payment_is_out_only_once_the_nodes_record_shows_it() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(out_once_recorded());
    }

    async fn out_once_recorded() {
        let hash = "22".repeat(32);
        let pays = |records: Value| ("listpays", json!({"pays": records}));
        let decoded = || ("decode", json!({"payment_hash": hash}));
        let failed = || pays(json!([{"status": "failed"}]));
        // The node is asked to pay twice in all: any more, and the fake has no answer.
        let (socket, unanswered) = node_answering(
            "paying",
            vec![
                decoded(),
                pays(json!([])),
                ("pay", Value::Null),
                pays(json!([])),
                pays(json!([])),
                failed(),
                decoded(),
                failed(),
                pays(json!([{"status": "pending"}])),
                failed(),
                pays(json!([])),
                decoded(),
                pays(json!([])),
                ("pay", Value::Null),
                pays(json!([{"status": "pending"}])),
            ],
        );
        let node = ClnBackend::connect(&socket);
        let unknown = |answer: Result<Option<PaymentState>, BackendError>| {
            assert!(
                matches!(answer, Err(BackendError::Undecided(_))),
                "{answer:?}"
            );
        };
        // The wait is over while `pay` looks for a route: the node has no record of a payment, and
        // `pay` may end without one. Nor is one try that failed the end of it.
        unknown(node.pay_invoice("lnbcrt1", 0, 0).await.map(Some));
        unknown(node.payment_lookup(&hash).await);
        unknown(node.payment_lookup(&hash).await);
        // Asked to pay again meanwhile, it starts no second `pay`.
        unknown(node.pay_invoice("lnbcrt1", 0, 0).await.map(Some));
        assert_eq!(unanswered.lock().expect("held").len(), 1);
        let out = node.payment_lookup(&hash).await;
        assert_eq!(out, Ok(Some(PaymentState::InFlight)));

        // Once `pay` is over the record stands as it is, and so does that there is none.
        unanswered.lock().expect("held").clear();
        while node.still_paying(&hash) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let over = node.payment_lookup(&hash).await;
        assert!(
            matches!(over, Ok(Some(PaymentState::Failed { .. }))),
            "{over:?}"
        );
        assert_eq!(node.payment_lookup(&hash).await, Ok(None));
        // Out by the time the wait is over.
        let paid = node.pay_invoice("lnbcrt1", 0, 0).await;
        assert_eq!(paid, Ok(PaymentState::InFlight));
    }

    #[test]
    fn amounts_and_short_channel_ids_are_read_in_both_forms() {
        assert_eq!(msat(&json!(1_500_000)), Some(1_500_000));
        assert_eq!(msat(&json!("1500000msat")), Some(1_500_000));
        assert_eq!(msat(&json!("1500000")), None);
        assert_eq!(msat(&json!(null)), None);
        assert_eq!(scid_block("108x1x0"), Some(108));
        assert_eq!(scid_block("x1x0"), None);
        assert_eq!(scid_block(""), None);
    }

    #[tokio::test(start_paused = true)]
    async fn an_open_the_node_did_not_answer_may_still_happen() {
        // #154: a node that takes the request and says nothing.
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("bipnip-cln-154-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir).expect("dir");
        let socket = dir.join("lightning-rpc");
        let _listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600)).expect("mode");
        let node = ClnBackend::connect(&socket);
        let request = OpenRequest {
            remote_pubkey: "02".repeat(33),
            remote_addr: None,
            capacity_sat: 100_000,
            announce: true,
            feerate_sat_vb: 1,
        };
        let start = tokio::time::Instant::now();
        let answer = node.open_channel(&request).await;
        assert_eq!(start.elapsed(), OPEN_TIMEOUT);
        assert!(
            matches!(answer, Err(BackendError::MayOpen(_))),
            "{answer:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn an_open_may_go_on_for_as_long_as_the_node_lists_it() {
        // #154: what Core Lightning says of its channels with the other node, half an hour and
        // more after an open that nobody heard of again.
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("bipnip-cln-lists-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir).expect("dir");
        let socket = dir.join("lightning-rpc");
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600)).expect("mode");
        let channel = |opener, state| json!([{"opener": opener, "state": state}]);
        let cases = [
            (json!([]), Ok(false)),
            (channel("local", "OPENINGD"), Ok(true)),
            (channel("local", "DUALOPEND_OPEN_INIT"), Ok(true)),
            (channel("local", "DUALOPEND_OPEN_COMMIT_READY"), Ok(true)),
            (channel("local", "DUALOPEND_OPEN_COMMITTED"), Ok(true)),
            (channel("local", "CHANNELD_AWAITING_LOCKIN"), Ok(false)),
            (channel("local", "ONCHAIN"), Ok(false)),
            // The other node's own open to us.
            (channel("remote", "OPENINGD"), Ok(false)),
            // A state nobody can read.
            (json!([{"opener": "local"}]), Ok(true)),
            (Value::Null, Err(())),
        ];
        let answers = cases.clone().map(|(channels, _)| channels);
        let answering = std::thread::spawn(move || {
            for channels in answers {
                let (stream, _) = listener.accept().expect("accept");
                let mut asked = serde_json::Deserializer::from_reader(&stream).into_iter::<Value>();
                let asked = asked.next().expect("a request").expect("json");
                assert_eq!(asked["method"], "listpeerchannels");
                assert_eq!(asked["params"]["id"], "02".repeat(33));
                let result = json!({"channels": channels});
                let answer = json!({"jsonrpc": "2.0", "id": asked["id"], "result": result});
                std::io::Write::write_all(&mut &stream, format!("{answer}\n\n").as_bytes())
                    .expect("answer");
            }
        });
        let node = ClnBackend::connect(&socket);
        let other = "02".repeat(33);
        for (channels, may) in cases {
            let said = node.may_still_open(&other, OPEN_LISTED_AFTER).await;
            assert_eq!(said.map_err(|_| ()), may, "{channels}");
        }
        answering.join().expect("node");
        // Before that it may be missing from the list, so the list is not asked for: nobody
        // answers here.
        let soon = OPEN_LISTED_AFTER - Duration::from_secs(1);
        assert_eq!(node.may_still_open(&other, soon).await, Ok(true));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn an_open_whose_connection_ends_may_go_on_and_one_not_asked_for_does_not() {
        // #154: Core Lightning only forgets whom to answer.
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("bipnip-cln-stop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir).expect("dir");
        let socket = dir.join("lightning-rpc");
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600)).expect("mode");
        let node = ClnBackend::connect(&socket);
        let request = OpenRequest {
            remote_pubkey: "02".repeat(33),
            remote_addr: None,
            capacity_sat: 100_000,
            announce: true,
            feerate_sat_vb: 1,
        };
        let stops = std::thread::spawn(move || drop(listener.accept().expect("accept")));
        let answer = node.open_channel(&request).await;
        assert!(
            matches!(answer, Err(BackendError::MayOpen(_))),
            "{answer:?}"
        );
        stops.join().expect("node");
        let answer = node.open_channel(&request).await;
        assert!(
            matches!(answer, Err(BackendError::Unavailable(_))),
            "{answer:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A stand-in for the node: its RPC socket, which answers each call with what `answers` has
    /// for the method.
    fn fake_node(name: &str, answers: Vec<(&'static str, Value)>) -> std::path::PathBuf {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("bipnip-cln-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let socket = dir.join("lightning-rpc");
        let _ = std::fs::remove_file(&socket);
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600)).expect("mode");
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.expect("accept");
                let mut requests = serde_json::Deserializer::from_reader(&stream).into_iter();
                let request: Value = requests.next().expect("a request").expect("JSON");
                let answer = answers
                    .iter()
                    .find(|(method, _)| request["method"] == **method)
                    .map(|(_, answer)| answer)
                    .expect("an answer for the method");
                let line = json!({"jsonrpc": "2.0", "id": request["id"], "result": answer});
                stream
                    .write_all(format!("{line}\n\n").as_bytes())
                    .expect("write");
            }
        });
        socket
    }

    #[test]
    fn an_old_invoice_the_node_no_longer_has_may_have_been_paid() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let state = |name: &str, created_at: u64| {
            // That the node itself deletes no paid ones says little: its user can delete any.
            let kept = json!({"paidinvoices": {"enabled": false, "cleaned": 0}});
            let socket = fake_node(
                name,
                vec![
                    ("listinvoices", json!({"invoices": []})),
                    ("decode", json!({"created_at": created_at, "expiry": 3_600})),
                    ("autoclean-status", json!({"autoclean": kept})),
                ],
            );
            runtime.block_on(ClnBackend::connect(&socket).invoice_state("lnbcrt1"))
        };
        assert!(matches!(
            state("past", unix_now() - 3_600),
            Ok(InvoiceStatus::Unknown)
        ));
        // One that could still be paid is not on this node: something else is wrong.
        assert!(matches!(
            state("open", unix_now()),
            Err(BackendError::Rejected(_))
        ));
    }

    #[test]
    fn arguments_are_checked_before_the_socket_is_touched() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(checked_before_the_socket());
    }

    async fn checked_before_the_socket() {
        // No socket at this path: a call that reached it would say "unavailable".
        let node = ClnBackend::connect(Path::new("/nonexistent/lightning-rpc"));
        for refused in [
            node.hold_invoice_state("zz").await.map(|_| ()),
            node.settle_hold_invoice("abc").await,
            node.cancel_hold_invoice("").await,
            node.channels_with("02abc").await.map(|_| ()),
            node.graph_node("nope").await.map(|_| ()),
            node.connect(&format!("02{}", "11".repeat(32)), "no-port")
                .await,
            node.add_hold_invoice(&HoldInvoiceRequest {
                payment_hash: "11".repeat(32),
                amount_msat: 1_000,
                expiry_secs: 60,
                cltv_delta: HOLD_PLUGIN_CLTV_DELTA + 1,
                description: String::new(),
            })
            .await
            .map(|_| ()),
        ] {
            assert!(
                matches!(refused, Err(BackendError::Rejected(_))),
                "{refused:?}"
            );
        }
        assert!(matches!(
            node.node_info().await,
            Err(BackendError::Unavailable(_))
        ));
        assert!(matches!(
            node.graph_channels(&format!("02{}", "11".repeat(32))).await,
            Err(BackendError::Unsupported(_))
        ));
        assert_eq!(node.max_hold_cltv_delta(), Some(HOLD_PLUGIN_CLTV_DELTA));
    }
}
