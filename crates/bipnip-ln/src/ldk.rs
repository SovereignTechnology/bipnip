//! The LDK backend: an [LDK Server](https://github.com/lightningdevkit/ldk-server) next to the
//! agent, over its gRPC API (`ldk-server-client`). The agent stays beside the node, as with LND;
//! it does not embed one.
//!
//! What LDK Server gives and what it does not, as measured against a real one
//! (`spikes/ldk-m3/RESULTS.md`):
//!
//! - **Paying, channels, signing** map onto the trait directly. An outbound payment is kept
//!   under its payment hash, so its state is a lookup.
//! - **Hold invoices are not supported**, so an LDK node can buy a lease or sit in a ring but
//!   cannot sell a lease. The server can make an invoice on a caller's hash and claim it with
//!   the preimage, but it cannot yet do it safely for a seller:
//!   - the lock time cannot be set: its hold invoices ask for 42 blocks, and the node gives a
//!     held payment back about 39 blocks before it expires, which left 6 blocks when measured:
//!     not enough to open a channel, see it confirmed and settle;
//!   - whether a payment is held can only be learned from an event stream that is best-effort
//!     and never replayed. The payment list does show a held payment, but shows it the same
//!     way after the node has given it back, so it cannot answer "is it still held?";
//!   - an unpaid hold invoice cannot be cancelled.
//!
//!   A seller that opened a channel on such an answer could find the payment gone. Rather
//!   than offer that, the hold methods answer [`BackendError::Unsupported`]. Two additions to
//!   LDK Server would lift this: a lock time on `Bolt11ReceiveForHash`, and a lookup of a held
//!   payment by its hash that says until which block it can be claimed.
//! - **`graph_node`** counts a node's public channels; their capacity is known only where the
//!   server's graph has it, or the channel is this node's own. Read the capacity as a floor.
//! - **`graph_channels` is not supported**: the server's graph names channels by short channel
//!   id, never by funding outpoint. Only an instance needs it.
//! - **Channel opens** take the node's own fee estimate; the request's fee rate is not used.
//!   The peer's address is required. Whether a channel got its funding or the other node refused
//!   it is told only by the event stream, so the macaroon needs `events:read`. Without it a
//!   refused channel counts as one that may have been opened, which uses up what the owner allowed
//!   the run to open (#140).
//!
//! Every RPC has a deadline. Errors carry the server's own text only; the macaroon and
//! invoices are never put in one.

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use ldk_server_client::client::{EventStream, LdkServerClient};
use ldk_server_client::error::{LdkServerError, LdkServerErrorCode};
use ldk_server_client::ldk_server_grpc::api::open_channel_request::Amount;
use ldk_server_client::ldk_server_grpc::api::{
    Bolt11ReceiveRequest, Bolt11SendRequest, ConnectPeerRequest, DecodeInvoiceRequest,
    DisconnectPeerRequest, GetNodeInfoRequest, GetPaymentDetailsRequest, GraphGetChannelRequest,
    GraphGetNodeRequest, ListChannelsRequest, ListPaymentsRequest, ListPeersRequest,
    OpenChannelRequest, SignMessageRequest,
};
use ldk_server_client::ldk_server_grpc::events::event_envelope::Event;
use ldk_server_client::ldk_server_grpc::events::{ChannelState, EventEnvelope};
use ldk_server_client::ldk_server_grpc::types::bolt11_invoice_description::Kind as DescriptionKind;
use ldk_server_client::ldk_server_grpc::types::payment_kind::Kind as PaymentKindOf;
use ldk_server_client::ldk_server_grpc::types::{
    Bolt11InvoiceDescription, Network, Payment, PaymentDirection, PaymentStatus,
    RouteParametersConfig,
};
use ldk_server_client::{
    DEFAULT_MAX_CHANNEL_SATURATION_POWER_OF_HALF, DEFAULT_MAX_PATH_COUNT,
    DEFAULT_MAX_TOTAL_CLTV_EXPIRY_DELTA,
};

use crate::hexutil::{hash32, node_key};
use crate::{
    BackendError, ChannelType, ChannelView, ClosedChannel, GraphChannel, HoldInvoiceRequest,
    HoldState, InvoiceStatus, LightningBackend, NodeInfo, OpenRequest, PaymentState,
};

/// Deadline for one RPC.
const RPC_TIMEOUT: Duration = Duration::from_secs(30);
/// How long to wait for a new channel's funding outpoint to show in the channel list.
const FUNDING_WAIT: Duration = Duration::from_secs(60);
<<<<<<< HEAD
/// How long the node may still go through with an open it said nothing about: LDK drops a channel
/// that has no funding after an hour, which it counts in ticks of a minute.
const OPEN_ENDS_AFTER: Duration = Duration::from_secs(70 * 60);
=======
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
/// How long an open waits for the server's event stream before it goes ahead without one. Short,
/// since the open itself waits for it.
const EVENTS_WAIT: Duration = Duration::from_secs(10);
/// How often a payment or a new channel is looked at while waiting for it.
const POLL: Duration = Duration::from_millis(500);
/// Most pages of the payment list read when looking for an inbound payment.
const MAX_PAYMENT_PAGES: usize = 50;

fn server_error(e: LdkServerError) -> BackendError {
    match e.error_code {
        // The server itself failed, or it could not be reached: the call may be tried again.
        LdkServerErrorCode::InternalServerError | LdkServerErrorCode::InternalError => {
            BackendError::Unavailable(e.message)
        }
        _ => BackendError::Rejected(e.message),
    }
}

async fn call<T, F>(fut: F) -> Result<T, BackendError>
where
    F: Future<Output = Result<T, LdkServerError>>,
{
    call_within(RPC_TIMEOUT, fut).await
}

<<<<<<< HEAD
/// [`call`] for the request that opens a channel: without an answer the node may still open it.
async fn call_to_open<T, F>(fut: F) -> Result<T, BackendError>
where
    F: Future<Output = Result<T, LdkServerError>>,
{
    call(fut).await.map_err(BackendError::after_open)
}

=======
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
async fn call_within<T, F>(wait: Duration, fut: F) -> Result<T, BackendError>
where
    F: Future<Output = Result<T, LdkServerError>>,
{
    match tokio::time::timeout(wait, fut).await {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(e)) => Err(server_error(e)),
        Err(_) => Err(BackendError::Unavailable(
            "LDK Server did not answer in time".into(),
        )),
    }
}

/// What the node's events tell of a channel it was asked to open.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Told {
    /// It has a funding, on its way to the chain: the outpoint.
    Funded(String),
    /// It is gone.
    Gone,
}

/// What `event` tells of the channel the node calls `user_channel_id`, if anything.
fn told_by(event: &EventEnvelope, user_channel_id: &str) -> Option<Told> {
    let Some(Event::ChannelStateChanged(change)) = &event.event else {
        return None;
    };
    if change.user_channel_id != user_channel_id {
        return None;
    }
    if let Some(outpoint) = &change.funding_txo {
        return Some(Told::Funded(outpoint.clone()));
    }
    [ChannelState::OpenFailed, ChannelState::Closed]
        .iter()
        .any(|gone| change.state == *gone as i32)
        .then_some(Told::Gone)
}

/// The first thing `events` tell of the channel `user_channel_id`. `None` if the stream was not
/// there or ends before that: a missing event says nothing about the channel.
async fn told(events: Option<EventStream>, user_channel_id: &str) -> Option<Told> {
    let mut events = events?;
    while let Some(Ok(event)) = events.next_message().await {
        if let Some(told) = told_by(&event, user_channel_id) {
            return Some(told);
        }
    }
    None
}

/// The funding outpoint of a channel the node was just asked to open, from what its events have
/// `told` first of the channel. Only where they tell nothing any more (`None`), from one `look` at
/// its channel list after another (the outpoint, once the list has it).
///
/// The server answers an open before the other node does. If that node refuses the channel (LND
/// does while another one with the same peer waits for its first confirmation), or the connection
/// to it is lost, the channel is gone without ever having had a funding. Nothing was opened then,
/// and the answer is [`BackendError::Rejected`], on which a caller may ask again (#140).
///
/// The list shows neither for sure. A node that takes the channel, lets us pay for its funding and
/// drops it at once is missing from it just as well, and would be paid for again and again. And the
/// list has an outpoint as soon as ours is sent to the other node, before that node has signed: if
/// it never does, nothing is broadcast, and a caller that took it for a channel would not ask
/// again. The events do show both: the node tells of a funding when it sends the transaction, and
/// of the end of the channel after that.
///
<<<<<<< HEAD
/// With no word of either it stays open whether there is a channel: [`BackendError::MayOpen`].
=======
/// With no word of either it stays open whether there is a channel: [`BackendError::Unavailable`].
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
async fn funding_outpoint<F, Fut>(
    mut look: F,
    told: impl Future<Output = Option<Told>>,
) -> Result<String, BackendError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<String>, BackendError>>,
{
    let deadline = tokio::time::Instant::now() + FUNDING_WAIT;
    match tokio::time::timeout_at(deadline, told).await {
        Ok(Some(Told::Funded(outpoint))) => return Ok(outpoint),
        Ok(Some(Told::Gone)) => {
            return Err(BackendError::Rejected(
                "the channel ended before it was funded: the other node refused it, or the \
                 connection to it was lost"
                    .into(),
            ));
        }
        // The events broke off, or there were none: the looks have what is left of the wait. If it
        // went by without a word, that is nothing.
        Ok(None) | Err(_) => {}
    }
    while tokio::time::Instant::now() < deadline {
        // A look that fails, or takes too long, says nothing about the channel.
        if let Ok(Ok(Some(outpoint))) = tokio::time::timeout_at(deadline, look()).await {
            return Ok(outpoint);
        }
        tokio::time::sleep(POLL).await;
    }
<<<<<<< HEAD
    Err(BackendError::MayOpen(
=======
    Err(BackendError::Unavailable(
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
        "the channel was asked for, but its funding outpoint did not show in time".into(),
    ))
}

fn bolt11_preimage(payment: &Payment) -> Option<&str> {
    match payment.kind.as_ref()?.kind.as_ref()? {
        PaymentKindOf::Bolt11(bolt11) => bolt11.preimage.as_deref(),
        _ => None,
    }
}

fn bolt11_hash(payment: &Payment) -> Option<&str> {
    match payment.kind.as_ref()?.kind.as_ref()? {
        PaymentKindOf::Bolt11(bolt11) => Some(&bolt11.hash),
        _ => None,
    }
}

/// Unix seconds now.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn is_status(payment: &Payment, status: PaymentStatus) -> bool {
    payment.status == status as i32
}

/// Why this backend holds no payments (the module's text has the measurements).
const NO_HOLD: &str = "LDK Server cannot yet hold a payment safely for a seller: its lock time \
                       is fixed and short, and a held payment cannot be looked up";

/// An LDK Server reached over gRPC.
pub struct LdkBackend {
    client: LdkServerClient,
    gap: crate::ReconnectGap,
    redial: crate::Redial,
}

impl LdkBackend {
    /// A client for the LDK Server at `address` (`host:port`, no scheme), with the server's TLS
    /// certificate (`<storage_dir>/tls.crt`) and a macaroon file (hex, as the server writes
    /// it). Nothing is sent yet: a wrong address shows up on the first call.
    pub fn connect(address: &str, tls_cert: &Path, macaroon: &Path) -> Result<Self, BackendError> {
        let setup = |what: &str| BackendError::Unavailable(format!("LDK Server setup: {what}"));
        let cert =
            std::fs::read(tls_cert).map_err(|_| setup("the TLS certificate cannot be read"))?;
        let macaroon = crate::secret::read_node_credential(macaroon)
            .map_err(|e| BackendError::Unavailable(format!("the macaroon: {e}")))?;
        let macaroon =
            String::from_utf8(macaroon).map_err(|_| setup("the macaroon is not valid UTF-8"))?;
        // The client's own errors here name the certificate or the macaroon's form, not its
        // contents; they are still not passed on.
        let client = LdkServerClient::new(address.to_string(), macaroon.trim().to_string(), &cert)
            .map_err(|_| setup("the certificate or the macaroon is not usable"))?;
        Ok(LdkBackend {
            client,
            gap: crate::ReconnectGap::default(),
            redial: crate::Redial::default(),
        })
    }

    async fn payment(&self, payment_id: &str) -> Result<Option<Payment>, BackendError> {
        let request = GetPaymentDetailsRequest {
            payment_id: payment_id.to_string(),
        };
        Ok(call(self.client.get_payment_details(request))
            .await?
            .payment)
    }

    /// The inbound payment for `payment_hash`, if the server has a record of one: looked up by
    /// the hash, which is the payment id of an invoice the server made, and else found in the
    /// payment list.
    async fn inbound(&self, payment_hash: &str) -> Result<Option<Payment>, BackendError> {
        let inbound = |payment: &Payment| payment.direction == PaymentDirection::Inbound as i32;
        if let Some(payment) = self.payment(payment_hash).await?
            && inbound(&payment)
        {
            return Ok(Some(payment));
        }
        let mut page_token = None;
        for _ in 0..MAX_PAYMENT_PAGES {
            let page = call(
                self.client
                    .list_payments(ListPaymentsRequest { page_token }),
            )
            .await?;
            if let Some(found) = page
                .payments
                .into_iter()
                .find(|payment| inbound(payment) && bolt11_hash(payment) == Some(payment_hash))
            {
                return Ok(Some(found));
            }
            match page.next_page_token {
                Some(next) => page_token = Some(next),
                None => return Ok(None),
            }
        }
        Err(BackendError::Unavailable(
            "LDK Server's payment list is longer than this backend reads".into(),
        ))
    }

    /// The state of an outbound payment record.
    fn outbound_state(payment: &Payment) -> PaymentState {
        if is_status(payment, PaymentStatus::Succeeded) {
            match bolt11_preimage(payment) {
                Some(preimage) => PaymentState::Succeeded {
                    preimage: preimage.to_string(),
                },
                // Paid, and the record does not carry the preimage yet: not done for a caller
                // that needs it.
                None => PaymentState::InFlight,
            }
        } else if is_status(payment, PaymentStatus::Failed) {
            PaymentState::Failed {
                reason: "the payment failed".into(),
            }
        } else {
            PaymentState::InFlight
        }
    }
}

#[async_trait]
impl LightningBackend for LdkBackend {
    async fn node_info(&self) -> Result<NodeInfo, BackendError> {
        let info = call(self.client.get_node_info(GetNodeInfoRequest {})).await?;
        let network = match Network::from_i32(info.network) {
            Some(Network::Bitcoin) => "bitcoin",
            Some(Network::Testnet) => "testnet",
            Some(Network::Testnet4) => "testnet4",
            Some(Network::Signet) => "signet",
            Some(Network::Regtest) => "regtest",
            None => {
                return Err(BackendError::Rejected(
                    "LDK Server reported a network this backend does not know".into(),
                ));
            }
        };
        Ok(NodeInfo {
            node_pubkey: info.node_id,
            network: network.to_string(),
            block_height: info.current_best_block.map_or(0, |best| best.height),
            // The server has no "synced" flag: it has synced its wallets at least once.
            synced: info.latest_lightning_wallet_sync_timestamp.is_some()
                && info.latest_onchain_wallet_sync_timestamp.is_some(),
        })
    }

    async fn sign_message(&self, msg: &[u8]) -> Result<String, BackendError> {
        let request = SignMessageRequest {
            message: msg.to_vec().into(),
        };
        Ok(call(self.client.sign_message(request)).await?.signature)
    }

    async fn add_hold_invoice(&self, req: &HoldInvoiceRequest) -> Result<String, BackendError> {
        hash32(&req.payment_hash, "payment hash")?;
        Err(BackendError::Unsupported(NO_HOLD))
    }

    async fn hold_invoice_state(&self, payment_hash: &str) -> Result<HoldState, BackendError> {
        hash32(payment_hash, "payment hash")?;
        Err(BackendError::Unsupported(NO_HOLD))
    }

    async fn settle_hold_invoice(&self, preimage: &str) -> Result<(), BackendError> {
        hash32(preimage, "preimage")?;
        Err(BackendError::Unsupported(NO_HOLD))
    }

    async fn cancel_hold_invoice(&self, payment_hash: &str) -> Result<(), BackendError> {
        hash32(payment_hash, "payment hash")?;
        Err(BackendError::Unsupported(NO_HOLD))
    }

    async fn pay_invoice(
        &self,
        bolt11: &str,
        max_fee_msat: u64,
        wait_secs: u32,
    ) -> Result<PaymentState, BackendError> {
        let decoded = call(self.client.decode_invoice(DecodeInvoiceRequest {
            invoice: bolt11.to_string(),
        }))
        .await?;
        // An outbound payment is kept under its payment hash.
        let payment_hash = decoded.payment_hash;
        let request = Bolt11SendRequest {
            invoice: bolt11.to_string(),
            amount_msat: None,
            route_parameters: Some(RouteParametersConfig {
                max_total_routing_fee_msat: Some(max_fee_msat),
                max_total_cltv_expiry_delta: DEFAULT_MAX_TOTAL_CLTV_EXPIRY_DELTA,
                max_path_count: DEFAULT_MAX_PATH_COUNT,
                max_channel_saturation_power_of_half: DEFAULT_MAX_CHANNEL_SATURATION_POWER_OF_HALF,
            }),
        };
        if let Err(refusal) = call(self.client.bolt11_send(request)).await {
            // The node refuses a second send for a hash it is paying or has paid. By the
            // trait's rule that is not an error: the answer is where that payment stands. Any
            // other refusal, with no payment under way, is passed on.
            return match self.payment(&payment_hash).await? {
                Some(payment) if !is_status(&payment, PaymentStatus::Failed) => {
                    Ok(Self::outbound_state(&payment))
                }
                _ => Err(refusal),
            };
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(u64::from(wait_secs));
        loop {
            if let Some(payment) = self.payment(&payment_hash).await? {
                match Self::outbound_state(&payment) {
                    PaymentState::InFlight => {}
                    done => return Ok(done),
                }
            }
            if tokio::time::Instant::now() >= deadline {
                // Still unresolved when the caller's wait ran out: the node keeps paying.
                return Ok(PaymentState::InFlight);
            }
            tokio::time::sleep(POLL).await;
        }
    }

    async fn payment_state(&self, payment_hash: &str) -> Result<PaymentState, BackendError> {
        hash32(payment_hash, "payment hash")?;
        match self.payment(payment_hash).await? {
            Some(payment) if payment.direction == PaymentDirection::Outbound as i32 => {
                Ok(Self::outbound_state(&payment))
            }
            _ => Err(BackendError::Rejected(
                "LDK Server reported no such payment".into(),
            )),
        }
    }

    async fn payment_lookup(
        &self,
        payment_hash: &str,
    ) -> Result<Option<PaymentState>, BackendError> {
        hash32(payment_hash, "payment hash")?;
        // An outbound payment is kept under its hash; a hash never paid has no record.
        Ok(self
            .payment(payment_hash)
            .await?
            .filter(|payment| payment.direction == PaymentDirection::Outbound as i32)
            .map(|payment| Self::outbound_state(&payment)))
    }

    async fn add_invoice(
        &self,
        amount_msat: u64,
        expiry_secs: u32,
        description: &str,
    ) -> Result<String, BackendError> {
        let request = Bolt11ReceiveRequest {
            amount_msat: Some(amount_msat),
            description: Some(Bolt11InvoiceDescription {
                kind: Some(DescriptionKind::Direct(description.to_string())),
            }),
            expiry_secs,
        };
        Ok(call(self.client.bolt11_receive(request)).await?.invoice)
    }

    async fn invoice_state(&self, bolt11: &str) -> Result<InvoiceStatus, BackendError> {
        let decoded = call(self.client.decode_invoice(DecodeInvoiceRequest {
            invoice: bolt11.to_string(),
        }))
        .await?;
        let payment = self.inbound(&decoded.payment_hash).await?;
        if let Some(payment) = &payment {
            if is_status(payment, PaymentStatus::Succeeded) {
                return Ok(InvoiceStatus::Paid);
            }
            if is_status(payment, PaymentStatus::Failed) {
                return Ok(InvoiceStatus::Expired);
            }
        }
        // Unpaid, or no record yet: the invoice's own expiry decides.
        if unix_now() >= decoded.timestamp.saturating_add(decoded.expiry) {
            Ok(InvoiceStatus::Expired)
        } else {
            Ok(InvoiceStatus::Unpaid)
        }
    }

    async fn connect(&self, remote_pubkey: &str, remote_addr: &str) -> Result<(), BackendError> {
        node_key(remote_pubkey)?;
        let request = ConnectPeerRequest {
            node_pubkey: remote_pubkey.to_string(),
            address: remote_addr.to_string(),
            persist: false,
        };
        call(self.client.connect_peer(request)).await.map(|_| ())
    }

    async fn reconnect(&self, remote_pubkey: &str) -> Result<(), BackendError> {
        node_key(remote_pubkey)?;
        // A disconnect also takes the peer out of the node's peer store, so the node would not
        // dial it again. Where the store had it, with the address the node dials, it is put back
        // and dialed (the address kept until a dial works: `Redial`); where it did not, the peer
        // made the connection, and its side dials again.
        let peers = call(self.client.list_peers(ListPeersRequest {})).await?;
        let peer = peers.peers.iter().find(|p| p.node_id == remote_pubkey);
        let mut reset = self.redial.plan(
            remote_pubkey,
            peer.is_some_and(|p| p.is_connected),
            peer.filter(|p| p.is_persisted).map(|p| p.address.clone()),
        )?;
        if reset.drop {
            // The gap is taken right before the drop, so it lies between drops however long the
            // lookup took, and a lookup that failed doesn't use it up (CodeRabbit on #96).
            self.gap.take(remote_pubkey, std::time::Instant::now())?;
            call(self.client.disconnect_peer(DisconnectPeerRequest {
                node_pubkey: remote_pubkey.to_string(),
            }))
            .await?;
        }
        let Some(address) = reset.dial.take() else {
            return Ok(());
        };
        let request = ConnectPeerRequest {
            node_pubkey: remote_pubkey.to_string(),
            address,
            persist: true,
        };
        call(self.client.connect_peer(request))
            .await
            .map_err(|e| reset.dial_failed(e))?;
        self.redial.dialed(remote_pubkey, reset.ticket);
        Ok(())
    }

    async fn open_channel(&self, req: &OpenRequest) -> Result<String, BackendError> {
        node_key(&req.remote_pubkey)?;
        let Some(address) = req.remote_addr.clone() else {
            return Err(BackendError::Rejected(
                "an LDK node needs the peer's address to open a channel".into(),
            ));
        };
        let request = OpenChannelRequest {
            node_pubkey: req.remote_pubkey.clone(),
            address,
            push_to_counterparty_msat: None,
            channel_config: None,
            announce_channel: req.announce,
            disable_counterparty_reserve: false,
            amount: Some(Amount::ChannelAmountSats(req.capacity_sat)),
        };
        // Before the open, since events are never sent again. A server that gives none (the
        // macaroon needs `events:read`) still opens the channel.
        let events = call_within(EVENTS_WAIT, self.client.subscribe_events()).await;
        let silent = events.as_ref().err().map(ToString::to_string);
<<<<<<< HEAD
        let opened = call_to_open(self.client.open_channel(request)).await?;
=======
        let opened = call(self.client.open_channel(request)).await?;
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
        let id = opened.user_channel_id.as_str();
        // The answer names the channel, not its funding: that shows once the funding transaction
        // is made.
        let look = || async {
            Ok(call(self.client.list_channels(ListChannelsRequest {}))
                .await?
                .channels
                .into_iter()
                .find(|channel| channel.user_channel_id == id)
                .and_then(|channel| channel.funding_txo)
                .map(|outpoint| format!("{}:{}", outpoint.txid, outpoint.vout)))
        };
        funding_outpoint(look, told(events.ok(), id))
            .await
            .map_err(|e| match (e, silent) {
<<<<<<< HEAD
                (BackendError::MayOpen(why), Some(silent)) => BackendError::MayOpen(format!(
=======
                (BackendError::Unavailable(why), Some(silent)) => BackendError::Unavailable(format!(
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
                    "{why}; whether the other node refused it is not known without the server's \
                     events, which take a macaroon with `events:read` ({silent})"
                )),
                (e, _) => e,
            })
<<<<<<< HEAD
    }

    fn unanswered_open_ends_after(&self) -> Option<Duration> {
        Some(OPEN_ENDS_AFTER)
=======
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
    }

    async fn channels_with(&self, remote_pubkey: &str) -> Result<Vec<ChannelView>, BackendError> {
        node_key(remote_pubkey)?;
        let channels = call(self.client.list_channels(ListChannelsRequest {})).await?;
        Ok(channels
            .channels
            .into_iter()
            .filter(|channel| channel.counterparty_node_id == remote_pubkey)
            .filter_map(|channel| {
                // A channel whose funding is not made yet has nothing to name it by.
                let outpoint = channel.funding_txo?;
                Some(ChannelView {
                    remote_pubkey: channel.counterparty_node_id,
                    funding_outpoint: format!("{}:{}", outpoint.txid, outpoint.vout),
                    capacity_sat: channel.channel_value_sats,
                    local_initiator: channel.is_outbound,
                    announced: channel.is_announced,
                    confirmations: channel.confirmations.unwrap_or(0),
                    active: channel.is_usable,
                    // Empty until the channel's negotiation settles its type.
                    channel_type: if channel.channel_type.is_empty() {
                        ChannelType::Unknown
                    } else {
                        ChannelType::from_feature_bits(channel.channel_type.keys().copied())
                    },
                })
            })
            .collect())
    }

    async fn closed_channel(
        &self,
        remote_pubkey: &str,
        _funding_outpoint: &str,
    ) -> Result<Option<ClosedChannel>, BackendError> {
        node_key(remote_pubkey)?;
        // The server lists open channels only; a close is told by a best-effort event alone.
        Err(BackendError::Unsupported(
            "LDK Server keeps no record of closed channels",
        ))
    }

    /// LDK drops a channel from its list at the block that confirms its close.
    fn close_lag_blocks(&self) -> u32 {
        0
    }

    async fn graph_node(&self, node_pubkey: &str) -> Result<Option<(u32, u64)>, BackendError> {
        node_key(node_pubkey)?;
        let request = GraphGetNodeRequest {
            node_id: node_pubkey.to_string(),
        };
        let node = match call(self.client.graph_get_node(request)).await {
            Ok(answer) => answer.node,
            // The server answers an unknown node with a refusal, not an empty result.
            Err(BackendError::Rejected(_)) => None,
            Err(e) => return Err(e),
        };
        let Some(node) = node else {
            return Ok(None);
        };
        // The server's graph learns a channel's capacity only from a chain lookup it does not
        // always make. For a channel that is this node's own, the channel list knows it.
        let own: HashMap<u64, u64> = call(self.client.list_channels(ListChannelsRequest {}))
            .await?
            .channels
            .into_iter()
            .filter_map(|channel| Some((channel.short_channel_id?, channel.channel_value_sats)))
            .collect();
        let mut capacity_sat = 0u64;
        for scid in &node.channels {
            let request = GraphGetChannelRequest {
                short_channel_id: *scid,
            };
            // A channel that left the graph between the two calls adds nothing.
            let in_graph = match call(self.client.graph_get_channel(request)).await {
                Ok(answer) => answer.channel.and_then(|channel| channel.capacity_sats),
                Err(_) => None,
            };
            let sats = in_graph.or_else(|| own.get(scid).copied()).unwrap_or(0);
            capacity_sat = capacity_sat.saturating_add(sats);
        }
        let count = u32::try_from(node.channels.len()).unwrap_or(u32::MAX);
        Ok(Some((count, capacity_sat)))
    }

    async fn graph_channels(&self, node_pubkey: &str) -> Result<Vec<GraphChannel>, BackendError> {
        node_key(node_pubkey)?;
        Err(BackendError::Unsupported(
            "LDK Server's graph names channels by short channel id, not by funding outpoint",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::future::{pending, ready};

    use ldk_server_client::ldk_server_grpc::events::ChannelStateChanged;

    use super::*;

    const OUTPOINT: &str = "aa:0";
    type Look = fn() -> Result<Option<String>, BackendError>;

    /// What [`funding_outpoint`] answers when its looks show `looks`, one after another, and the
    /// last of them from then on, and the node's events have `told`; and how long it took.
    async fn asked(
        looks: Vec<Look>,
        told: impl Future<Output = Option<Told>>,
    ) -> (Result<String, BackendError>, Duration) {
        let left = RefCell::new(looks.into_iter());
        let last = RefCell::new(None);
        let start = tokio::time::Instant::now();
        let look = || {
            if let Some(next) = left.borrow_mut().next() {
                *last.borrow_mut() = Some(next);
            }
            let shown = last.borrow().expect("a look")();
            async move { shown }
        };
        let answer = funding_outpoint(look, told).await;
        (answer, start.elapsed())
    }

    fn funded() -> Result<Option<String>, BackendError> {
        Ok(Some(OUTPOINT.into()))
    }
    fn unfunded() -> Result<Option<String>, BackendError> {
        Ok(None)
    }
    fn refused_look() -> Result<Option<String>, BackendError> {
        Err(BackendError::Rejected("no".into()))
    }

    /// The node's word that channel `id` is in `state`.
    fn event(id: &str, state: ChannelState, funding_txo: Option<&str>) -> EventEnvelope {
        EventEnvelope {
            event: Some(Event::ChannelStateChanged(ChannelStateChanged {
                user_channel_id: id.into(),
                state: state as i32,
                funding_txo: funding_txo.map(Into::into),
                ..Default::default()
            })),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_channel_the_other_node_refuses_was_not_opened() {
        // Soak run 11 (#140): the other node had a channel of ours pending and refused the next.
        // A plain refusal, as soon as the node says that the channel is gone.
        for after in [Duration::ZERO, Duration::from_secs(3)] {
            let (answer, took) = asked(vec![unfunded], async {
                tokio::time::sleep(after).await;
                Some(Told::Gone)
            })
            .await;
            assert!(
                matches!(answer, Err(BackendError::Rejected(_))),
                "{answer:?}"
            );
            assert_eq!(took, after);
        }
    }

    #[tokio::test(start_paused = true)]
<<<<<<< HEAD
    async fn an_open_the_server_did_not_answer_may_still_happen() {
        // #154
        let answer = call_to_open(pending::<Result<(), LdkServerError>>()).await;
        assert!(
            matches!(answer, Err(BackendError::MayOpen(_))),
            "{answer:?}"
        );
        for (code, may_open) in [
            (LdkServerErrorCode::InternalServerError, true),
            (LdkServerErrorCode::LightningError, false),
        ] {
            let error = LdkServerError {
                error_code: code,
                message: "no".into(),
            };
            let answer = call_to_open(ready(Err::<(), _>(error))).await;
            assert_eq!(
                matches!(answer, Err(BackendError::MayOpen(_))),
                may_open,
                "{answer:?}"
            );
        }
        // Longer than LDK keeps a channel without a funding: 60 ticks of a minute.
        assert!(OPEN_ENDS_AFTER > Duration::from_secs(3_660));
    }

    #[tokio::test(start_paused = true)]
=======
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
    async fn a_channel_that_is_dropped_right_after_its_funding_was_opened() {
        // No look saw it, and we have paid for it: asked for again, it would be paid for again.
        let events = [
            event("7", ChannelState::Pending, Some(OUTPOINT)),
            event("7", ChannelState::Closed, None),
        ];
        let first = events.iter().find_map(|e| told_by(e, "7")).expect("told");
        assert_eq!(first, Told::Funded(OUTPOINT.into()));
        let (answer, _) = asked(vec![unfunded], ready(Some(first))).await;
        assert_eq!(answer.expect("funded"), OUTPOINT);
    }

    #[tokio::test(start_paused = true)]
    async fn an_outpoint_in_the_list_is_no_funding_while_the_node_tells() {
        // The list has the outpoint before the other node has signed for it. Here that node never
        // does: nothing was broadcast, and the caller may ask again.
        let (answer, _) = asked(vec![funded], async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Some(Told::Gone)
        })
        .await;
        assert!(
            matches!(answer, Err(BackendError::Rejected(_))),
            "{answer:?}"
        );
        // It keeps us waiting for its signature: there may be a channel yet.
        let (answer, took) = asked(vec![funded], pending()).await;
        assert!(
<<<<<<< HEAD
            matches!(answer, Err(BackendError::MayOpen(_))),
=======
            matches!(answer, Err(BackendError::Unavailable(_))),
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
            "{answer:?}"
        );
        assert_eq!(took, FUNDING_WAIT);
        // The events break off: the list is all there is.
        let (answer, _) = asked(vec![unfunded, funded], ready(None)).await;
        assert_eq!(answer.expect("funded"), OUTPOINT);
    }

    #[tokio::test(start_paused = true)]
    async fn without_word_from_the_node_a_channel_may_still_open() {
        // Not in the list with a funding, and no event: refused, or funded and dropped.
        let (answer, took) = asked(vec![unfunded], ready(None)).await;
        assert!(
<<<<<<< HEAD
            matches!(answer, Err(BackendError::MayOpen(_))),
=======
            matches!(answer, Err(BackendError::Unavailable(_))),
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
            "{answer:?}"
        );
        assert!(took >= FUNDING_WAIT, "{took:?}");
        // Nor does a server without events tell anything.
        assert_eq!(told(None, "7").await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_look_that_fails_says_nothing_about_the_channel() {
        // It shows up after all.
        let looks: Vec<Look> = vec![unfunded, refused_look, refused_look, funded];
        let (answer, _) = asked(looks, ready(None)).await;
        assert_eq!(answer.expect("funded"), OUTPOINT);
        // It never does: there may be a channel, so this is no refusal, though each look was one.
        let (answer, took) = asked(vec![refused_look], ready(None)).await;
        assert!(
<<<<<<< HEAD
            matches!(answer, Err(BackendError::MayOpen(_))),
=======
            matches!(answer, Err(BackendError::Unavailable(_))),
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
            "{answer:?}"
        );
        assert!(took >= FUNDING_WAIT, "{took:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_look_does_not_outlast_the_wait() {
        let start = tokio::time::Instant::now();
        let look = || async {
            tokio::time::sleep(Duration::from_secs(25)).await;
            unfunded()
        };
        let answer = funding_outpoint(look, ready(None)).await;
        let took = start.elapsed();
        assert!(
<<<<<<< HEAD
            matches!(answer, Err(BackendError::MayOpen(_))),
=======
            matches!(answer, Err(BackendError::Unavailable(_))),
>>>>>>> 185965b96a2d643491008c4a2a0c92151a6aad5b
            "{answer:?}"
        );
        assert!(took <= FUNDING_WAIT + POLL, "{took:?}");
    }

    #[test]
    fn only_the_end_of_this_channel_is_its_end() {
        for gone in [ChannelState::OpenFailed, ChannelState::Closed] {
            assert_eq!(told_by(&event("7", gone, None), "7"), Some(Told::Gone));
            assert_eq!(told_by(&event("8", gone, None), "7"), None);
        }
        // Another channel's funding, a state that says neither, and an event of another kind.
        let other = event("8", ChannelState::Pending, Some(OUTPOINT));
        assert_eq!(told_by(&other, "7"), None);
        for neither in [ChannelState::Unspecified, ChannelState::Pending] {
            assert_eq!(told_by(&event("7", neither, None), "7"), None);
        }
        assert_eq!(told_by(&EventEnvelope { event: None }, "7"), None);
    }
}
