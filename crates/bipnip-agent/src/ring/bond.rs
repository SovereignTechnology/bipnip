//! The checks made before a bond is paid, and the one way it is paid. Used by a ring member
//! and by a lease's buyer.
//!
//! A bond is the one payment that goes to the instance: a hold invoice on the instance's own
//! node, cancelled when we did our part and taken when we did not. Before paying, the agent
//! checks the invoice itself, against what it already knows:
//!
//! - the payee is the node the instance's own binding names (read from the relays and verified
//!   before the ring was created or joined, or the lease taken), so a bond can only go to the
//!   instance's node;
//! - the amount is exactly the bond in the roster every member signed, or in the order the
//!   buyer took;
//! - it is for our network, has not expired (where the caller has a clock), and cannot hold
//!   our payment for more blocks than [`mostro_core::bond::MAX_BOND_CLTV_DELTA`].
//!
//! What no check here can give: an instance that takes a bond it should have returned. That is
//! a trust placed in the instance by joining a ring or taking a lease with a bond, bounded by
//! the bond's size and by the agent's own `max_bond_sat`.

use std::str::FromStr;

use bipnip_ln::{BackendError, InvoiceStatus, LightningBackend, PaymentState};
use lightning_invoice::Bolt11Invoice;
use mostro_core::bond::{MAX_BOND_CLTV_DELTA, routing_reserve_sat};
use mostro_core::node_binding::Network;
use mostro_core::ring::RingTerms;
use serde::{Deserialize, Serialize};

use crate::lease::currency_of;

/// How long one look at the node waits for a bond payment to lock at the instance.
const BOND_PAY_WAIT_SECS: u32 = 5;

/// The shortest window of a ring with a bond that this agent offers or joins, in seconds (#79). A
/// channel counts at the end of the window only once our neighbour's node calls it usable, or the
/// instance's node has it in its graph: six blocks for either. The window starts with the roster, so
/// the commits and the bonds, for which the members have an hour, come out of it as well. With half
/// of six hours gone, fewer than six blocks in the rest is a chance of one in three thousand.
pub const MIN_BONDED_WINDOW_SECS: u64 = 6 * 3_600;

/// Refuses a ring whose members can lose their bond although they opened in time, because its window
/// is shorter than [`MIN_BONDED_WINDOW_SECS`]. A lab mines its blocks when it likes, so on regtest any
/// window will do.
pub fn check_bonded_window(terms: &RingTerms) -> Result<(), String> {
    if terms.bond_sat == 0
        || terms.network == Network::Regtest
        || terms.open_window_secs >= MIN_BONDED_WINDOW_SECS
    {
        return Ok(());
    }
    Err(format!(
        "this ring has a bond and gives its members {} seconds to open their channels; this agent \
         takes part from {MIN_BONDED_WINDOW_SECS} seconds (6 hours) on: a channel counts only after \
         about six blocks, so a member that opened in time could lose its bond",
        terms.open_window_secs
    ))
}

/// Our bond: the instance's invoice, checked, and whether our payment for it is out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondPayment {
    /// The instance's hold invoice.
    pub invoice: String,
    /// Its payment hash, 64 hex.
    pub payment_hash: String,
    /// True once our node has a payment out for it, until its record says that it failed.
    pub sent: bool,
}

/// Our claim on a bond we are owed: an invoice on our own node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondClaim {
    /// Our invoice.
    pub invoice: String,
    /// Its payment hash, 64 hex.
    pub payment_hash: String,
    /// Unix seconds, by our count, after which it can no longer be paid; 0 when the caller keeps
    /// no clock. For the record: a claim ends when our node says it was paid or expired.
    pub expires_at: u64,
    /// True once our node shows it paid.
    pub paid: bool,
    /// The request id the claim went under: the instance names it when it refuses the claim.
    /// None for a claim stored before claims had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<u64>,
}

/// Most claims set aside on a refusal and still watched: each expires within the hour its invoice
/// is good for.
pub(crate) const MAX_SET_ASIDE_CLAIMS: usize = 8;

/// Looks on our node at the claims set aside on a refusal. The instance may refuse a claim and pay
/// it all the same, or a refusal may cross the payment (#75): the one that was paid is returned,
/// marked so. One that expired can no longer be paid and is forgotten, also when our node cannot
/// say whether it was paid: the instance pays a bond once. One our node gives no answer about stays,
/// and does not keep us from asking about the others: its error is returned if none was paid.
pub(crate) async fn paid_after_refusal(
    backend: &dyn LightningBackend,
    set_aside: &mut Vec<BondClaim>,
) -> Result<Option<BondClaim>, BackendError> {
    let mut index = 0;
    let mut unanswered = None;
    while let Some(claim) = set_aside.get(index) {
        let seen = match backend.invoice_state(&claim.invoice).await {
            Ok(seen) => seen,
            Err(e) => {
                unanswered = unanswered.or(Some(e));
                index += 1;
                continue;
            }
        };
        match seen {
            InvoiceStatus::Paid => {
                return Ok(Some(BondClaim {
                    paid: true,
                    ..claim.clone()
                }));
            }
            InvoiceStatus::Expired | InvoiceStatus::Unknown => {
                set_aside.remove(index);
            }
            InvoiceStatus::Unpaid => index += 1,
        }
    }
    unanswered.map_or(Ok(None), Err)
}

/// Checks the instance's invoice for a bond of `bond_sat` on `network`. `instance_node` is the
/// instance's node key, 66 hex. With `now` (unix seconds) an expired invoice is refused too;
/// without it, an expired invoice is simply one our node cannot pay. Returns the payment hash.
pub fn check_bond_invoice(
    bolt11: &str,
    instance_node: &str,
    bond_sat: u64,
    network: Network,
    now: Option<u64>,
) -> Result<String, String> {
    let refuse = |why: &str| Err(why.to_string());
    let Ok(invoice) = Bolt11Invoice::from_str(bolt11) else {
        return refuse("the bond invoice is not a valid BOLT 11 invoice");
    };
    if bond_sat == 0 {
        return refuse("there is no bond to pay here");
    }
    if invoice.get_payee_pub_key().to_string() != instance_node {
        return refuse("the bond invoice pays a node that is not the instance's");
    }
    let Some(bond_msat) = bond_sat.checked_mul(1_000) else {
        return refuse("the bond overflows");
    };
    if invoice.amount_milli_satoshis() != Some(bond_msat) {
        return refuse("the bond invoice's amount is not the agreed bond");
    }
    if Some(invoice.currency()) != currency_of(network) {
        return refuse("the bond invoice is for another network");
    }
    if invoice.min_final_cltv_expiry_delta() > u64::from(MAX_BOND_CLTV_DELTA) {
        return refuse("the bond invoice could hold our payment for too many blocks");
    }
    let expires_at = invoice
        .duration_since_epoch()
        .as_secs()
        .saturating_add(invoice.expiry_time().as_secs());
    if now.is_some_and(|now| expires_at <= now) {
        return refuse("the bond invoice has expired");
    }
    Ok(invoice.payment_hash().to_string())
}

/// What a run waits on after [`pay_bond`] came out as `paid`, if on anything.
pub fn waits_on(paid: &Result<Option<String>, BackendError>) -> Option<String> {
    match paid {
        Ok(why) => why.clone(),
        Err(e) => Some(format!("our node gave an error for the bond payment: {e}")),
    }
}

/// Pays a bond whose invoice passed [`check_bond_invoice`], unless a payment for it is already
/// out: our node is asked first, so a restart, or a stop between paying and saving, never pays
/// twice. Marks the bond sent once our node shows a payment out. Some nodes show one while they
/// still look for a route, so one that then failed is made again; one that our node has no record
/// of any more may have been made, and nothing more is paid. Returns why no payment is out, if none
/// is; it is tried again on a later look.
pub async fn pay_bond(
    backend: &dyn LightningBackend,
    bond: &mut BondPayment,
    bond_sat: u64,
) -> Result<Option<String>, BackendError> {
    pay_bond_unless(backend, bond, bond_sat, std::future::ready(Ok(None))).await
}

/// [`pay_bond`] for a bond that something can hold back: `held_back` says what, if anything. It is
/// asked right before a payment would go out, with nothing between, and only then; a payment that
/// is out already is written down whatever it says.
pub async fn pay_bond_unless(
    backend: &dyn LightningBackend,
    bond: &mut BondPayment,
    bond_sat: u64,
    held_back: impl Future<Output = Result<Option<&'static str>, BackendError>>,
) -> Result<Option<String>, BackendError> {
    // `None` only when our node says plainly it has no payment for this hash.
    let known = backend.payment_lookup(&bond.payment_hash).await?;
    let state = match known {
        None if bond.sent => return Ok(None),
        None | Some(PaymentState::Failed { .. }) => {
            let why = held_back.await;
            if !matches!(why, Ok(None)) {
                // Nothing goes out at this look, and nothing is out: either no payment was made, or
                // our node says that the last one failed. It may not have that on record next time.
                bond.sent = false;
            }
            if let Some(why) = why? {
                return Ok(Some(why.to_string()));
            }
            let max_fee_msat = routing_reserve_sat(bond_sat).max(10).saturating_mul(1_000);
            let state = backend
                .pay_invoice(&bond.invoice, max_fee_msat, BOND_PAY_WAIT_SECS)
                .await?;
            // Only once this try has an answer: one that ends in an error may have gone out.
            bond.sent = false;
            state
        }
        Some(state) => state,
    };
    match state {
        PaymentState::Failed { reason } => Ok(Some(format!("the bond payment failed: {reason}"))),
        PaymentState::InFlight | PaymentState::Succeeded { .. } => {
            bond.sent = true;
            Ok(None)
        }
    }
}

/// The payment hash of an invoice our own node just made.
pub fn payment_hash_of(bolt11: &str) -> Result<String, String> {
    Bolt11Invoice::from_str(bolt11)
        .map(|invoice| invoice.payment_hash().to_string())
        .map_err(|_| "our node returned something that is not a BOLT 11 invoice".to_string())
}
