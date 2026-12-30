//! The LND backend (gRPC through `fedimint-tonic-lnd`, the client mostrod uses).
//!
//! - Every RPC has a deadline (the client sets none of its own).
//! - Hold-invoice state is read by lookup, never from a long-lived subscription, so an LND restart
//!   loses nothing (Mostro issue #1078).
//! - A payment that outlives `wait_secs` is reported `InFlight`, never cancelled: dropping the
//!   stream does not stop LND from completing it, and callers follow it by hash.
//! - Paying an invoice LND is already paying, or has paid, is answered with that payment's state:
//!   LND's own `AlreadyExists` refusal is not passed on as an error (the trait's rule).
//! - Errors carry LND's own status text only; no credential or invoice is ever put in one.
//!
//! A macaroon for this backend needs: `info:read`, `message:write` (signmessage), `invoices:read`,
//! `invoices:write`, `offchain:read`, `offchain:write`, `peers:write`, `onchain:write` (opens),
//! `onchain:read` (the wallet's record of the funding transactions of channels it funded, and the chain
//! RPC's blocks for the others: [`chain`], #106).

use std::future::Future;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use fedimint_tonic_lnd::Client;
use fedimint_tonic_lnd::invoicesrpc::{AddHoldInvoiceRequest, CancelInvoiceMsg, SettleInvoiceMsg};
use fedimint_tonic_lnd::lnrpc::channel_point::FundingTxid;
use fedimint_tonic_lnd::lnrpc::invoice::InvoiceState;
use fedimint_tonic_lnd::lnrpc::payment::PaymentStatus;
use fedimint_tonic_lnd::lnrpc::{
    ChannelPoint, ClosedChannelsRequest, CommitmentType, ConnectPeerRequest, DisconnectPeerRequest,
    GetInfoRequest, GetTransactionsRequest, Initiator, Invoice, InvoiceHtlcState, LightningAddress,
    ListChannelsRequest, ListPeersRequest, NodeInfoRequest, OpenChannelRequest, PayReqString,
    Payment, PaymentHash, PendingChannelsRequest, SignMessageRequest, Transaction,
};
use fedimint_tonic_lnd::routerrpc::{SendPaymentRequest, TrackPaymentRequest};
use fedimint_tonic_lnd::tonic::{Code, Status};

use crate::hexutil::{self, hash32, node_key};

mod chain;
use crate::{
    BackendError, ChannelType, ChannelView, ClosedChannel, Closer, GraphChannel,
    HoldInvoiceRequest, HoldState, InvoiceStatus, LightningBackend, NodeInfo, OpenRequest,
    PaymentState,
};

/// Deadline for an ordinary RPC.
const RPC_TIMEOUT: Duration = Duration::from_secs(30);
/// Deadline for a channel open (peer negotiation and funding broadcast).
const OPEN_TIMEOUT: Duration = Duration::from_secs(120);
/// How long LND may still go through with an open it did not answer. It gives up on a peer that
/// is silent for ten minutes, and looks for such peers once a minute. The peer has two messages
/// to send before the channel is funded, so it can take that long twice.
const OPEN_ENDS_AFTER: Duration = Duration::from_secs(30 * 60);
/// Seconds LND keeps trying routes for a payment.
const ROUTE_TIMEOUT_SECS: i32 = 60;

/// A connection to one LND node.
#[derive(Clone)]
pub struct LndBackend {
    client: Client,
    /// LND's chain RPC, and where it last found the funding transactions of channels the wallet has
    /// no record of (#106).
    chain: chain::ChainKit,
    funding: chain::Funding,
    gap: crate::ReconnectGap,
    redial: crate::Redial,
}

fn status_error(s: Status) -> BackendError {
    match s.code() {
        Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled | Code::Aborted => {
            BackendError::Unavailable(s.message().to_string())
        }
        _ => BackendError::Rejected(s.message().to_string()),
    }
}

async fn call<T, F>(limit: Duration, fut: F) -> Result<T, BackendError>
where
    F: Future<Output = Result<fedimint_tonic_lnd::tonic::Response<T>, Status>>,
{
    match tokio::time::timeout(limit, fut).await {
        Ok(Ok(resp)) => Ok(resp.into_inner()),
        Ok(Err(status)) => Err(status_error(status)),
        Err(_) => Err(BackendError::Unavailable(
            "LND did not answer in time".into(),
        )),
    }
}

fn to_i64(v: u64, what: &'static str) -> Result<i64, BackendError> {
    i64::try_from(v).map_err(|_| BackendError::Rejected(format!("{what} is out of range")))
}

/// LND's network name, in the names bindings use (`mainnet` is `bitcoin`).
pub fn network_name(lnd: &str) -> String {
    match lnd {
        "mainnet" => "bitcoin".to_string(),
        other => other.to_string(),
    }
}

/// Confirmations of an open channel from its short channel id (block height in the top 3 bytes).
/// Alias ids of zero-conf channels carry heights above the chain tip and count as 0. LND keeps a
/// channel's id when a reorganisation moves its funding transaction to another block, so after
/// one this count can run over: the backend counts from the funding transaction itself (#104, #106).
pub fn confirmations_from_scid(chan_id: u64, tip: u32) -> u32 {
    if chan_id == 0 {
        return 0;
    }
    confirmations_at(scid_height(chan_id), tip)
}

/// The block height in a short channel id.
fn scid_height(chan_id: u64) -> u32 {
    (chan_id >> 40) as u32
}

/// Confirmations at `tip` of a transaction in block `height`; 0 for no block, or one above the tip.
fn confirmations_at(height: u32, tip: u32) -> u32 {
    if height == 0 || height > tip {
        0
    } else {
        tip - height + 1
    }
}

/// How far either side of the block a channel's id names the wallet is read for its funding
/// transaction: a reorganisation deeper than this, or a funding transaction mined again more than
/// this many blocks later, is not looked for, and the count falls back to the chain's blocks.
const REORG_WINDOW_BLOCKS: u32 = 144;

/// The block ranges (`GetTransactions`' start and end heights) to read the wallet in for the
/// funding transactions of channels whose ids name blocks `heights`, at `tip`: a window of
/// [`REORG_WINDOW_BLOCKS`] either side of each, merged where they meet. A window that reaches the
/// tip runs on to the unconfirmed transactions (end -1), where a funding transaction a
/// reorganisation took out of the chain waits. Ids that name no block, or one above the tip
/// (aliases), are left out. Reading windows rather than everything from the oldest channel up
/// keeps each answer small on a busy node.
fn wallet_windows(heights: &[u32], tip: u32) -> Vec<(i32, i32)> {
    let mut windows: Vec<(u32, u32)> = heights
        .iter()
        .filter(|&&height| height > 0 && height <= tip)
        .map(|&height| {
            (
                height.saturating_sub(REORG_WINDOW_BLOCKS),
                height.saturating_add(REORG_WINDOW_BLOCKS),
            )
        })
        .collect();
    windows.sort_unstable();
    let mut merged: Vec<(u32, u32)> = Vec::new();
    for (start, end) in windows {
        match merged.last_mut() {
            Some(last) if start <= last.1.saturating_add(1) => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    merged
        .into_iter()
        .map(|(start, end)| {
            let start = i32::try_from(start).unwrap_or(i32::MAX);
            let end = if end >= tip {
                -1
            } else {
                i32::try_from(end).unwrap_or(-1)
            };
            (start, end)
        })
        .collect()
}

/// Confirmations at `tip` of the funding transaction of the channel funded at `channel_point`, by
/// us when `initiator`, from the block the wallet puts it in: 0 while it is unconfirmed (out of the
/// chain for now). The wallet follows a funding transaction of ours through a reorganisation, the
/// short channel id does not (#104). `None` when the wallet has no record of it: a channel we did
/// not fund, or funded from another wallet, is counted from the chain's blocks instead (#106).
pub fn wallet_confirmations(
    channel_point: &str,
    initiator: bool,
    wallet: &[Transaction],
    tip: u32,
) -> Option<u32> {
    let txid = channel_point.split(':').next().unwrap_or_default();
    let tx = wallet.iter().find(|tx| initiator && tx.tx_hash == txid)?;
    Some(u32::try_from(tx.block_height).map_or(0, |height| confirmations_at(height, tip)))
}

/// What LND is asked for `req`. A fee rate of 0 is refused: LND takes it for "not set" and picks a
/// rate itself, however high.
fn open_message(req: &OpenRequest) -> Result<OpenChannelRequest, BackendError> {
    if req.feerate_sat_vb == 0 {
        return Err(BackendError::Rejected(
            "the funding fee rate must be at least 1 sat/vB".into(),
        ));
    }
    Ok(OpenChannelRequest {
        node_pubkey: node_key(&req.remote_pubkey)?,
        local_funding_amount: to_i64(req.capacity_sat, "capacity")?,
        private: !req.announce,
        sat_per_vbyte: req.feerate_sat_vb,
        ..Default::default()
    })
}

/// What LND's `answer` to an open tells of the channel. One that does not name it comes from a
/// node that has opened it.
fn opened(answer: Result<ChannelPoint, BackendError>) -> Result<String, BackendError> {
    let point = answer.map_err(BackendError::after_open)?;
    outpoint(point.funding_txid, point.output_index)
        .map_err(|e| BackendError::MayOpen(e.to_string()))
}

/// `txid:vout` from LND's channel point (its txid bytes are in internal, reversed order).
fn outpoint(txid: Option<FundingTxid>, vout: u32) -> Result<String, BackendError> {
    let txid = match txid {
        Some(FundingTxid::FundingTxidStr(s)) => s,
        Some(FundingTxid::FundingTxidBytes(mut b)) => {
            b.reverse();
            hexutil::encode(&b)
        }
        None => {
            return Err(BackendError::Rejected(
                "LND returned no funding txid".into(),
            ));
        }
    };
    Ok(format!("{txid}:{vout}"))
}

/// Unix seconds now, as LND counts invoice times.
fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

fn payment_state(p: &Payment) -> PaymentState {
    match PaymentStatus::try_from(p.status) {
        Ok(PaymentStatus::Succeeded) => PaymentState::Succeeded {
            preimage: p.payment_preimage.clone(),
        },
        Ok(PaymentStatus::Failed) => PaymentState::Failed {
            reason: format!("failure reason {}", p.failure_reason),
        },
        _ => PaymentState::InFlight,
    }
}

impl LndBackend {
    /// Connects to LND's gRPC at `address` (`https://host:port`) with its TLS certificate and a
    /// macaroon file. The connection is lazy: a wrong address shows up on the first call.
    pub async fn connect(
        address: &str,
        tls_cert: &Path,
        macaroon: &Path,
    ) -> Result<Self, BackendError> {
        // rustls needs a process-wide provider; installing it twice is harmless.
        let _ = rustls::crypto::ring::default_provider().install_default();
        // Refuse credentials any other user can read (a macaroon is the node).
        let checked = crate::secret::open_node_credential(macaroon).map_err(|e| {
            BackendError::Unavailable(format!("LND macaroon {}: {e}", macaroon.display()))
        })?;
        // Both connectors take a path and read it themselves. Hand them the file already opened
        // and checked, through its descriptor, so a file swapped in at the path after the check
        // is never the one sent to LND.
        let checked_path =
            std::path::PathBuf::from(format!("/proc/self/fd/{}", checked.as_raw_fd()));
        let chain = chain::ChainKit::connect(address, tls_cert, &checked_path, RPC_TIMEOUT).await?;
        // The TLS cert is public: only regular-file-ness is required, via the connector.
        let connected =
            fedimint_tonic_lnd::connect(address.to_string(), tls_cert.to_path_buf(), checked_path)
                .await;
        drop(checked);
        let client = connected
            .map_err(|e| BackendError::Unavailable(format!("LND connection setup: {e}")))?;
        Ok(LndBackend {
            client,
            chain,
            funding: chain::Funding::default(),
            gap: crate::ReconnectGap::default(),
            redial: crate::Redial::default(),
        })
    }

    async fn tip(&self) -> Result<u32, BackendError> {
        Ok(self.node_info().await?.block_height)
    }

    /// Confirmations at `tip` of the funding transaction of the channel `chan_id` at `point`, which
    /// the wallet has no record of, from the block the chain holds it in (#106): 0 while no block
    /// near the one its id names holds it, and while a search over several looks has not found it.
    async fn chain_confirmations(
        &self,
        chan_id: u64,
        point: &str,
        tip: u32,
    ) -> Result<u32, BackendError> {
        if chan_id == 0 {
            return Ok(0);
        }
        let txid = point.split(':').next().unwrap_or_default();
        let height = self
            .funding
            .height(&self.chain, point, txid, scid_height(chan_id), tip)
            .await
            .map_err(|e| match e {
                BackendError::Rejected(m) => BackendError::Rejected(format!(
                    "LND's chain RPC (chainrpc, macaroon onchain:read): {m}"
                )),
                other => other,
            })?;
        Ok(height.map_or(0, |h| confirmations_at(h, tip)))
    }

    /// The payment for `payment_hash`, or `None` when LND answers that it has none
    /// (`NotFound`: the payment was never started).
    async fn track(&self, payment_hash: &str) -> Result<Option<PaymentState>, BackendError> {
        let payment_hash = hash32(payment_hash, "payment hash")?;
        let mut c = self.client.clone();
        let req = TrackPaymentRequest {
            payment_hash,
            no_inflight_updates: false,
        };
        let late = || BackendError::Unavailable("LND did not answer in time".into());
        let mut stream =
            match tokio::time::timeout(RPC_TIMEOUT, c.router().track_payment_v2(req)).await {
                Ok(Ok(resp)) => resp.into_inner(),
                Ok(Err(status)) if status.code() == Code::NotFound => return Ok(None),
                Ok(Err(status)) => return Err(status_error(status)),
                Err(_) => return Err(late()),
            };
        match tokio::time::timeout(RPC_TIMEOUT, stream.message()).await {
            Ok(Ok(Some(payment))) => Ok(Some(payment_state(&payment))),
            Ok(Ok(None)) => Err(BackendError::Rejected(
                "LND ended the payment stream without an answer".into(),
            )),
            Ok(Err(status)) if status.code() == Code::NotFound => Ok(None),
            Ok(Err(status)) => Err(status_error(status)),
            Err(_) => Err(late()),
        }
    }

    /// What to answer when LND refuses to send a payment. For an invoice it is already paying,
    /// or has paid, LND answers `AlreadyExists`: that is not this payment failing, and by the
    /// trait's rule the answer is where the payment stands. Any other refusal is passed on.
    async fn repeated_payment(
        &self,
        bolt11: &str,
        status: Status,
    ) -> Result<PaymentState, BackendError> {
        if status.code() != Code::AlreadyExists {
            return Err(status_error(status));
        }
        let mut c = self.client.clone();
        let decoded = call(
            RPC_TIMEOUT,
            c.lightning().decode_pay_req(PayReqString {
                pay_req: bolt11.to_string(),
            }),
        )
        .await?;
        self.payment_state(&decoded.payment_hash).await
    }
}

#[async_trait]
impl LightningBackend for LndBackend {
    async fn node_info(&self) -> Result<NodeInfo, BackendError> {
        let mut c = self.client.clone();
        let info = call(RPC_TIMEOUT, c.lightning().get_info(GetInfoRequest {})).await?;
        let network = info
            .chains
            .first()
            .map(|c| network_name(&c.network))
            .unwrap_or_default();
        Ok(NodeInfo {
            node_pubkey: info.identity_pubkey,
            network,
            block_height: info.block_height,
            synced: info.synced_to_chain && info.synced_to_graph,
        })
    }

    async fn sign_message(&self, msg: &[u8]) -> Result<String, BackendError> {
        let mut c = self.client.clone();
        let req = SignMessageRequest {
            msg: msg.to_vec(),
            ..Default::default()
        };
        Ok(call(RPC_TIMEOUT, c.lightning().sign_message(req))
            .await?
            .signature)
    }

    async fn add_hold_invoice(&self, req: &HoldInvoiceRequest) -> Result<String, BackendError> {
        let hash = hash32(&req.payment_hash, "payment hash")?;
        let mut c = self.client.clone();
        let msg = AddHoldInvoiceRequest {
            memo: req.description.clone(),
            hash,
            value_msat: to_i64(req.amount_msat, "amount")?,
            expiry: i64::from(req.expiry_secs),
            cltv_expiry: u64::from(req.cltv_delta),
            ..Default::default()
        };
        Ok(call(RPC_TIMEOUT, c.invoices().add_hold_invoice(msg))
            .await?
            .payment_request)
    }

    async fn hold_invoice_state(&self, payment_hash: &str) -> Result<HoldState, BackendError> {
        let r_hash = hash32(payment_hash, "payment hash")?;
        let mut c = self.client.clone();
        let req = PaymentHash {
            r_hash,
            ..Default::default()
        };
        let invoice = call(RPC_TIMEOUT, c.lightning().lookup_invoice(req)).await?;
        Ok(match InvoiceState::try_from(invoice.state) {
            Ok(InvoiceState::Open) => HoldState::Open,
            Ok(InvoiceState::Accepted) => HoldState::Accepted,
            Ok(InvoiceState::Settled) => HoldState::Settled,
            Ok(InvoiceState::Canceled) => HoldState::Canceled,
            Err(_) => return Err(BackendError::Rejected("unknown invoice state".into())),
        })
    }

    async fn settle_hold_invoice(&self, preimage: &str) -> Result<(), BackendError> {
        let preimage = hash32(preimage, "preimage")?;
        let mut c = self.client.clone();
        call(
            RPC_TIMEOUT,
            c.invoices().settle_invoice(SettleInvoiceMsg { preimage }),
        )
        .await?;
        Ok(())
    }

    async fn cancel_hold_invoice(&self, payment_hash: &str) -> Result<(), BackendError> {
        let payment_hash = hash32(payment_hash, "payment hash")?;
        let mut c = self.client.clone();
        call(
            RPC_TIMEOUT,
            c.invoices()
                .cancel_invoice(CancelInvoiceMsg { payment_hash }),
        )
        .await?;
        Ok(())
    }

    async fn hold_htlc_expiry(&self, payment_hash: &str) -> Result<Option<u32>, BackendError> {
        let r_hash = hash32(payment_hash, "payment hash")?;
        let mut c = self.client.clone();
        let req = PaymentHash {
            r_hash,
            ..Default::default()
        };
        let invoice = call(RPC_TIMEOUT, c.lightning().lookup_invoice(req)).await?;
        if !matches!(
            InvoiceState::try_from(invoice.state),
            Ok(InvoiceState::Accepted)
        ) {
            return Ok(None);
        }
        Ok(invoice
            .htlcs
            .iter()
            .filter(|htlc| {
                matches!(
                    InvoiceHtlcState::try_from(htlc.state),
                    Ok(InvoiceHtlcState::Accepted)
                )
            })
            .filter_map(|htlc| u32::try_from(htlc.expiry_height).ok())
            .min())
    }

    async fn pay_invoice(
        &self,
        bolt11: &str,
        max_fee_msat: u64,
        wait_secs: u32,
    ) -> Result<PaymentState, BackendError> {
        let mut c = self.client.clone();
        let req = SendPaymentRequest {
            payment_request: bolt11.to_string(),
            timeout_seconds: ROUTE_TIMEOUT_SECS,
            fee_limit_msat: to_i64(max_fee_msat, "fee limit")?,
            ..Default::default()
        };
        let sending = tokio::time::timeout(RPC_TIMEOUT, c.router().send_payment_v2(req)).await;
        let mut stream = match sending {
            Ok(Ok(response)) => response.into_inner(),
            Ok(Err(status)) => return self.repeated_payment(bolt11, status).await,
            Err(_) => {
                return Err(BackendError::Unavailable(
                    "LND did not answer in time".into(),
                ));
            }
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(u64::from(wait_secs));
        loop {
            match tokio::time::timeout_at(deadline, stream.message()).await {
                // Still unresolved when the caller's wait ran out: LND keeps the payment going.
                Err(_) => return Ok(PaymentState::InFlight),
                Ok(Err(status)) => return self.repeated_payment(bolt11, status).await,
                Ok(Ok(None)) => return Ok(PaymentState::InFlight),
                Ok(Ok(Some(payment))) => match payment_state(&payment) {
                    PaymentState::InFlight => continue,
                    done => return Ok(done),
                },
            }
        }
    }

    async fn payment_state(&self, payment_hash: &str) -> Result<PaymentState, BackendError> {
        self.track(payment_hash)
            .await?
            .ok_or_else(|| BackendError::Rejected("LND reported no such payment".into()))
    }

    async fn payment_lookup(
        &self,
        payment_hash: &str,
    ) -> Result<Option<PaymentState>, BackendError> {
        self.track(payment_hash).await
    }

    async fn add_invoice(
        &self,
        amount_msat: u64,
        expiry_secs: u32,
        description: &str,
    ) -> Result<String, BackendError> {
        let mut c = self.client.clone();
        let invoice = Invoice {
            memo: description.to_string(),
            value_msat: to_i64(amount_msat, "amount")?,
            expiry: i64::from(expiry_secs),
            ..Default::default()
        };
        Ok(call(RPC_TIMEOUT, c.lightning().add_invoice(invoice))
            .await?
            .payment_request)
    }

    async fn invoice_state(&self, bolt11: &str) -> Result<InvoiceStatus, BackendError> {
        let mut c = self.client.clone();
        let decoded = call(
            RPC_TIMEOUT,
            c.lightning().decode_pay_req(PayReqString {
                pay_req: bolt11.to_string(),
            }),
        )
        .await?;
        let r_hash = hash32(&decoded.payment_hash, "payment hash")?;
        let req = PaymentHash {
            r_hash,
            ..Default::default()
        };
        let limit = tokio::time::timeout(RPC_TIMEOUT, c.lightning().lookup_invoice(req)).await;
        let invoice = match limit {
            Ok(Ok(resp)) => resp.into_inner(),
            // LND deletes an invoice that expired where its operator set `gc-canceled-invoices-…`.
            // Past the time it names itself it can no longer be paid.
            Ok(Err(status))
                if status.code() == Code::NotFound
                    && unix_now() >= decoded.timestamp.saturating_add(decoded.expiry) =>
            {
                return Ok(InvoiceStatus::Expired);
            }
            Ok(Err(status)) => return Err(status_error(status)),
            Err(_) => {
                return Err(BackendError::Unavailable(
                    "LND did not answer in time".into(),
                ));
            }
        };
        Ok(match InvoiceState::try_from(invoice.state) {
            Ok(InvoiceState::Settled) => InvoiceStatus::Paid,
            // LND cancels an invoice that expired unpaid.
            Ok(InvoiceState::Canceled) => InvoiceStatus::Expired,
            Ok(InvoiceState::Open)
                if unix_now() >= invoice.creation_date.saturating_add(invoice.expiry) =>
            {
                InvoiceStatus::Expired
            }
            Ok(InvoiceState::Open | InvoiceState::Accepted) => InvoiceStatus::Unpaid,
            Err(_) => return Err(BackendError::Rejected("unknown invoice state".into())),
        })
    }

    async fn connect(&self, remote_pubkey: &str, remote_addr: &str) -> Result<(), BackendError> {
        node_key(remote_pubkey)?;
        let mut c = self.client.clone();
        let req = ConnectPeerRequest {
            addr: Some(LightningAddress {
                pubkey: remote_pubkey.to_string(),
                host: remote_addr.to_string(),
            }),
            perm: false,
            timeout: 20,
        };
        match call(RPC_TIMEOUT, c.lightning().connect_peer(req)).await {
            Ok(_) => Ok(()),
            // Being connected already is the state the caller asked for.
            Err(BackendError::Rejected(m)) if m.contains("already connected") => Ok(()),
            Err(e) => Err(e),
        }
    }

    async fn open_channel(&self, req: &OpenRequest) -> Result<String, BackendError> {
        let msg = open_message(req)?;
        if let Some(addr) = &req.remote_addr {
            self.connect(&req.remote_pubkey, addr).await?;
        }
        let mut c = self.client.clone();
        opened(call(OPEN_TIMEOUT, c.lightning().open_channel_sync(msg)).await)
    }

    async fn may_still_open(&self, _: &str, ago: Duration) -> Result<bool, BackendError> {
        Ok(ago < OPEN_ENDS_AFTER)
    }

    async fn reconnect(&self, remote_pubkey: &str) -> Result<(), BackendError> {
        node_key(remote_pubkey)?;
        let mut c = self.client.clone();
        // LND forgets a peer it is told to drop and never dials it again by itself. So where our
        // node made the connection, it dials the same address afterwards (kept until LND accepts
        // the dial: `Redial`); where the peer made it, the peer's side dials again (its agent
        // knows the address).
        let peers = call(
            RPC_TIMEOUT,
            c.lightning()
                .list_peers(ListPeersRequest { latest_error: true }),
        )
        .await?;
        let peer = peers.peers.iter().find(|p| p.pub_key == remote_pubkey);
        let mut reset = self.redial.plan(
            remote_pubkey,
            peer.is_some(),
            peer.filter(|p| !p.inbound).map(|p| p.address.clone()),
        )?;
        if reset.drop {
            // The gap is taken right before the drop, so it lies between drops however long the
            // lookup took, and a lookup that failed doesn't use it up (CodeRabbit on #96).
            self.gap.take(remote_pubkey, std::time::Instant::now())?;
            call(
                RPC_TIMEOUT,
                c.lightning().disconnect_peer(DisconnectPeerRequest {
                    pub_key: remote_pubkey.to_string(),
                }),
            )
            .await?;
        }
        let Some(host) = reset.dial.take() else {
            return Ok(());
        };
        let req = ConnectPeerRequest {
            addr: Some(LightningAddress {
                pubkey: remote_pubkey.to_string(),
                host,
            }),
            // Persistent: LND dials in the background, and again whenever the peer drops.
            perm: true,
            timeout: 0,
        };
        // The disconnect finishes in the background; until it has, the peer is still connected,
        // and LND refuses the dial before it records it. A refusal that outlasts the tries
        // leaves the address kept, for the next reconnect to dial.
        let mut tries = 0;
        loop {
            match call(RPC_TIMEOUT, c.lightning().connect_peer(req.clone())).await {
                Err(BackendError::Rejected(m)) if m.contains("already connected") && tries < 20 => {
                    tries += 1;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Ok(_) => {
                    self.redial.dialed(remote_pubkey, reset.ticket);
                    return Ok(());
                }
                Err(e) => return Err(reset.dial_failed(e)),
            }
        }
    }

    async fn channels_with(&self, remote_pubkey: &str) -> Result<Vec<ChannelView>, BackendError> {
        let peer = node_key(remote_pubkey)?;
        let tip = self.tip().await?;
        let mut c = self.client.clone();
        let open = call(
            RPC_TIMEOUT,
            c.lightning().list_channels(ListChannelsRequest {
                peer,
                ..Default::default()
            }),
        )
        .await?;
        // The wallet's record of the funding transactions of the channels we funded, read in a
        // window around the block each one's id names (#104).
        let funded: Vec<u32> = open
            .channels
            .iter()
            .filter(|ch| ch.initiator && ch.chan_id != 0)
            .map(|ch| scid_height(ch.chan_id))
            .collect();
        let mut wallet = Vec::new();
        for (start_height, end_height) in wallet_windows(&funded, tip) {
            let request = GetTransactionsRequest {
                start_height,
                end_height,
                ..Default::default()
            };
            wallet.extend(
                call(RPC_TIMEOUT, c.lightning().get_transactions(request))
                    .await?
                    .transactions,
            );
        }
        let mut out: Vec<ChannelView> = Vec::with_capacity(open.channels.len());
        for ch in open.channels {
            let confirmations =
                match wallet_confirmations(&ch.channel_point, ch.initiator, &wallet, tip) {
                    Some(n) => n,
                    None => {
                        self.chain_confirmations(ch.chan_id, &ch.channel_point, tip)
                            .await?
                    }
                };
            out.push(ChannelView {
                confirmations,
                remote_pubkey: ch.remote_pubkey,
                funding_outpoint: ch.channel_point,
                channel_id: None,
                capacity_sat: u64::try_from(ch.capacity).unwrap_or(0),
                local_initiator: ch.initiator,
                announced: !ch.private,
                active: ch.active,
                channel_type: channel_type(ch.commitment_type),
            });
        }
        let pending = call(
            RPC_TIMEOUT,
            c.lightning()
                .pending_channels(PendingChannelsRequest::default()),
        )
        .await?;
        for p in pending.pending_open_channels {
            let Some(ch) = p.channel else { continue };
            if ch.remote_node_pub != remote_pubkey {
                continue;
            }
            out.push(ChannelView {
                remote_pubkey: ch.remote_node_pub,
                funding_outpoint: ch.channel_point,
                channel_id: None,
                capacity_sat: u64::try_from(ch.capacity).unwrap_or(0),
                local_initiator: ch.initiator == Initiator::Local as i32,
                announced: !ch.private,
                confirmations: 0,
                active: false,
                channel_type: channel_type(ch.commitment_type),
            });
        }
        Ok(out)
    }

    async fn closed_channel(
        &self,
        remote_pubkey: &str,
        funding_outpoint: &str,
    ) -> Result<Option<ClosedChannel>, BackendError> {
        node_key(remote_pubkey)?;
        let mut c = self.client.clone();
        let closed = call(
            RPC_TIMEOUT,
            c.lightning()
                .closed_channels(ClosedChannelsRequest::default()),
        )
        .await?;
        if let Some(summary) = closed.channels.iter().find(|summary| {
            summary.channel_point == funding_outpoint && summary.remote_pubkey == remote_pubkey
        }) {
            let closer = match Initiator::try_from(summary.close_initiator) {
                Ok(Initiator::Local) => Closer::Local,
                Ok(Initiator::Remote) => Closer::Remote,
                _ => Closer::Unknown,
            };
            return Ok(Some(ClosedChannel {
                closer,
                close_height: (summary.close_height > 0).then_some(summary.close_height),
                settling: false,
            }));
        }
        // Not closed yet, but closing: its close is waiting to confirm, or a force close is
        // waiting for its outputs. LND does not say here who closed it, nor when; it lists the
        // channel as closed, with the height, from the close's third confirmation.
        let pending = call(
            RPC_TIMEOUT,
            c.lightning()
                .pending_channels(PendingChannelsRequest::default()),
        )
        .await?;
        let waiting = pending
            .waiting_close_channels
            .iter()
            .filter_map(|channel| channel.channel.as_ref());
        let forced = pending
            .pending_force_closing_channels
            .iter()
            .filter_map(|channel| channel.channel.as_ref());
        let closing = waiting.chain(forced).any(|channel| {
            channel.channel_point == funding_outpoint && channel.remote_node_pub == remote_pubkey
        });
        Ok(closing.then_some(ClosedChannel {
            closer: Closer::Unknown,
            close_height: None,
            settling: true,
        }))
    }

    /// LND notices a close by its peer only at the close's third confirmation, and lists the
    /// channel as open, active, until then (`itest/ln/lnd-reorg-watch.sh`, v0.21.5).
    fn close_lag_blocks(&self) -> u32 {
        2
    }

    async fn graph_node(&self, node_pubkey: &str) -> Result<Option<(u32, u64)>, BackendError> {
        node_key(node_pubkey)?;
        let mut c = self.client.clone();
        let req = NodeInfoRequest {
            pub_key: node_pubkey.to_string(),
            include_channels: false,
        };
        let limit = tokio::time::timeout(RPC_TIMEOUT, c.lightning().get_node_info(req)).await;
        match limit {
            Ok(Ok(resp)) => {
                let info = resp.into_inner();
                Ok(Some((
                    info.num_channels,
                    u64::try_from(info.total_capacity).unwrap_or(0),
                )))
            }
            Ok(Err(status)) if status.code() == Code::NotFound => Ok(None),
            Ok(Err(status)) => Err(status_error(status)),
            Err(_) => Err(BackendError::Unavailable(
                "LND did not answer in time".into(),
            )),
        }
    }

    async fn graph_channels(&self, node_pubkey: &str) -> Result<Vec<GraphChannel>, BackendError> {
        node_key(node_pubkey)?;
        let mut c = self.client.clone();
        let req = NodeInfoRequest {
            pub_key: node_pubkey.to_string(),
            include_channels: true,
        };
        let limit = tokio::time::timeout(RPC_TIMEOUT, c.lightning().get_node_info(req)).await;
        match limit {
            Ok(Ok(resp)) => Ok(resp
                .into_inner()
                .channels
                .into_iter()
                .map(|edge| GraphChannel {
                    peer: if edge.node1_pub == node_pubkey {
                        edge.node2_pub
                    } else {
                        edge.node1_pub
                    },
                    capacity_sat: u64::try_from(edge.capacity).unwrap_or(0),
                    funding_outpoint: edge.chan_point,
                })
                .collect()),
            Ok(Err(status)) if status.code() == Code::NotFound => Ok(Vec::new()),
            Ok(Err(status)) => Err(status_error(status)),
            Err(_) => Err(BackendError::Unavailable(
                "LND did not answer in time".into(),
            )),
        }
    }
}

/// The channel type LND's `commitment_type` names.
fn channel_type(commitment_type: i32) -> ChannelType {
    match CommitmentType::try_from(commitment_type) {
        Ok(CommitmentType::Anchors) => ChannelType::Anchors,
        Ok(CommitmentType::SimpleTaproot) => ChannelType::Taproot,
        Ok(CommitmentType::Legacy) => ChannelType::Other("legacy"),
        Ok(CommitmentType::StaticRemoteKey) => ChannelType::Other("static_remotekey"),
        Ok(CommitmentType::ScriptEnforcedLease) => ChannelType::Other("script_enforced_lease"),
        Ok(CommitmentType::SimpleTaprootOverlay) => ChannelType::Other("taproot_overlay"),
        Ok(CommitmentType::UnknownCommitmentType) | Err(_) => ChannelType::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commitment_types_name_channel_types() {
        let of = |t: CommitmentType| channel_type(t as i32);
        assert_eq!(of(CommitmentType::Anchors), ChannelType::Anchors);
        assert_eq!(of(CommitmentType::SimpleTaproot), ChannelType::Taproot);
        assert_eq!(of(CommitmentType::Legacy), ChannelType::Other("legacy"));
        assert_eq!(
            of(CommitmentType::StaticRemoteKey),
            ChannelType::Other("static_remotekey")
        );
        assert_eq!(
            of(CommitmentType::ScriptEnforcedLease),
            ChannelType::Other("script_enforced_lease")
        );
        assert_eq!(
            of(CommitmentType::SimpleTaprootOverlay),
            ChannelType::Other("taproot_overlay")
        );
        assert_eq!(
            of(CommitmentType::UnknownCommitmentType),
            ChannelType::Unknown
        );
        assert_eq!(channel_type(99), ChannelType::Unknown);
    }

    #[test]
    fn mainnet_is_named_bitcoin() {
        assert_eq!(network_name("mainnet"), "bitcoin");
        assert_eq!(network_name("regtest"), "regtest");
        assert_eq!(network_name("signet"), "signet");
    }

    #[test]
    fn confirmations_come_from_the_scid_height() {
        let scid = |height: u64| (height << 40) | (1 << 16);
        assert_eq!(confirmations_from_scid(scid(100), 100), 1);
        assert_eq!(confirmations_from_scid(scid(100), 105), 6);
        assert_eq!(
            confirmations_from_scid(scid(16_000_001), 105),
            0,
            "zero-conf alias"
        );
        assert_eq!(confirmations_from_scid(0, 105), 0);
    }

    #[test]
    fn a_channel_we_funded_counts_from_where_the_wallet_has_its_funding_tx() {
        // What lnd-reorg-watch.sh saw on v0.21.5: the channel's id still says block 108, the
        // funding tx is in block 111 since a reorganisation, and the wallet says so (#104).
        let scid = (108u64 << 40) | (1 << 16);
        let point = format!("{}:0", "ab".repeat(32));
        let at = |height: i32| Transaction {
            tx_hash: "ab".repeat(32),
            block_height: height,
            ..Default::default()
        };
        assert_eq!(confirmations_from_scid(scid, 114), 7);
        assert_eq!(wallet_confirmations(&point, true, &[at(111)], 114), Some(4));
        // Out of the chain for now: unconfirmed.
        assert_eq!(wallet_confirmations(&point, true, &[at(0)], 114), Some(0));
        // A block above the tip (a wallet a block ahead of the tip read): not yet counted.
        assert_eq!(wallet_confirmations(&point, true, &[at(115)], 114), Some(0));
        // Not in the wallet (funded from elsewhere), or not ours to fund: the wallet cannot say,
        // and the chain's blocks are read instead (chain.rs, #106).
        let other = Transaction {
            tx_hash: "cd".repeat(32),
            block_height: 111,
            ..Default::default()
        };
        assert_eq!(wallet_confirmations(&point, true, &[other], 114), None);
        assert_eq!(wallet_confirmations(&point, false, &[at(111)], 114), None);
    }

    #[test]
    fn the_wallet_is_read_in_windows_around_the_funded_channels() {
        // A young channel: from a day below it on to the unconfirmed transactions.
        assert_eq!(wallet_windows(&[1_000], 1_010), vec![(856, -1)]);
        // An old one and a young one far apart: two windows, the old one closed at both ends.
        assert_eq!(
            wallet_windows(&[1_000, 50_000], 50_010),
            vec![(856, 1_144), (49_856, -1)]
        );
        // Windows that meet are read as one.
        assert_eq!(wallet_windows(&[1_000, 1_200], 1_210), vec![(856, -1)]);
        // Near the chain's start, and ids that name no block or one above the tip (aliases).
        assert_eq!(wallet_windows(&[100, 0, 16_000_001], 120), vec![(0, -1)]);
        assert_eq!(wallet_windows(&[], 120), vec![]);
    }

    #[test]
    fn outpoints_use_display_txid_order() {
        let mut bytes = vec![0u8; 32];
        bytes[0] = 0xaa;
        bytes[31] = 0x01;
        let got = outpoint(Some(FundingTxid::FundingTxidBytes(bytes)), 1).expect("outpoint");
        assert!(got.starts_with("01") && got.ends_with("aa:1"), "{got}");
        assert!(outpoint(None, 0).is_err());
    }

    #[test]
    fn an_open_without_a_clear_answer_may_still_happen() {
        // #154
        let point = |txid| ChannelPoint {
            funding_txid: txid,
            output_index: 1,
        };
        let txid = Some(FundingTxid::FundingTxidBytes(vec![0x11; 32]));
        assert!(opened(Ok(point(txid))).is_ok());
        let unclear = [
            Err(BackendError::Unavailable(
                "LND did not answer in time".into(),
            )),
            Ok(point(None)),
        ];
        for answer in unclear.map(opened) {
            assert!(
                matches!(answer, Err(BackendError::MayOpen(_))),
                "{answer:?}"
            );
        }
        let refused = opened(Err(BackendError::Rejected("no".into())));
        assert!(
            matches!(refused, Err(BackendError::Rejected(_))),
            "{refused:?}"
        );
        // Longer than LND waits for the other node's two messages, ten minutes each, and for the
        // look once a minute that ends it.
        assert!(OPEN_ENDS_AFTER > Duration::from_secs(22 * 60));
    }

    #[test]
    fn a_channel_is_never_opened_at_a_rate_lnd_would_pick() {
        let at = |feerate_sat_vb| {
            open_message(&OpenRequest {
                remote_pubkey: "02".repeat(33),
                remote_addr: None,
                capacity_sat: 100_000,
                announce: true,
                feerate_sat_vb,
            })
        };
        let refused = at(0);
        assert!(
            matches!(refused, Err(BackendError::Rejected(_))),
            "{refused:?}"
        );
        assert_eq!(at(1).expect("a rate").sat_per_vbyte, 1);
    }

    #[test]
    fn status_codes_map_to_retryable_or_not() {
        assert!(matches!(
            status_error(Status::unavailable("down")),
            BackendError::Unavailable(_)
        ));
        assert!(matches!(
            status_error(Status::invalid_argument("bad")),
            BackendError::Rejected(_)
        ));
    }

    #[test]
    fn payments_map_by_status() {
        let mut p = Payment {
            status: PaymentStatus::InFlight as i32,
            ..Default::default()
        };
        assert_eq!(payment_state(&p), PaymentState::InFlight);
        p.status = PaymentStatus::Succeeded as i32;
        p.payment_preimage = "ab".repeat(32);
        assert_eq!(
            payment_state(&p),
            PaymentState::Succeeded {
                preimage: "ab".repeat(32)
            }
        );
        p.status = PaymentStatus::Failed as i32;
        assert!(matches!(payment_state(&p), PaymentState::Failed { .. }));
    }
}
