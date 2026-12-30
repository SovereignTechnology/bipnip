//! A ring run on relays: the same order of work as for leases ([`crate::lease::link`]). A
//! message is handed to the run, the run is saved, and only then are its answers sent; a failed
//! save stops the step. Every answer goes to the instance.
//!
//! An answer no relay took is owed, not lost. It is kept with the run, in order, and the next
//! step starts by sending what is owed. Nothing newer is sent past something still owed, so the
//! instance gets a member's messages in the order the member made them. A relay may have taken a
//! message all the same, when its answer was lost or came too late: the instance then sees the
//! message twice, and may refuse the copy.

use bipnip_ln::LightningBackend;
use mostro_core::prelude::Message;

use super::run::{RingRun, RingRunError};
use super::store::RingStore;
use crate::lease::link::{Link, StepReport, publish_outcome};
use crate::lease::store::StoreError;

/// Sends the messages in order and stops at the first that no relay takes. Returns that one and
/// everything after it: what is still owed.
async fn send_in_order(link: &Link, messages: &[Message], report: &mut StepReport) -> Vec<Message> {
    for (sent, message) in messages.iter().enumerate() {
        if let Err(e) = link.send_to_instance(message).await {
            report.problems.push(format!("not sent: {e}"));
            return messages[sent..].to_vec();
        }
        report.sent += 1;
    }
    Vec::new()
}

/// Sends a saved run's new answers at `now`, behind whatever it still owes, and saves the run
/// again: with what is left owed, or with when they went out.
async fn send_or_owe(
    run: &mut RingRun,
    messages: Vec<Message>,
    link: &Link,
    store: &RingStore,
    report: &mut StepReport,
    now: u64,
) -> Result<(), StoreError> {
    if messages.is_empty() {
        return Ok(());
    }
    let left = if run.unsent().is_empty() {
        send_in_order(link, &messages, report).await
    } else {
        messages.clone()
    };
    run.note_sent(now, &messages[..messages.len() - left.len()], false);
    if !left.is_empty() {
        let mut owed = run.unsent().to_vec();
        owed.extend(left);
        run.set_unsent(owed);
    }
    store.save(run)
}

/// Saves a new run, then sends its first message (the offer or the take) at `now` (unix
/// seconds). If no relay takes it, the run is saved again as owing it, and the next step sends
/// it. If one does, the run is saved with when, so the message goes out again only after the
/// wait, while the instance has not answered it ([`RingRun::send_again_due`], #108).
///
/// Fails only when the first save fails, before anything is sent. Once the message was handed
/// to the relays it may be out, so a failed save after it is a problem in the report, and the
/// run, which knows what it sent or still owes, stays with the caller (#93).
pub async fn launch(
    run: &mut RingRun,
    first: &Message,
    link: &Link,
    store: &RingStore,
    now: u64,
) -> Result<StepReport, StoreError> {
    store.save(run)?;
    let mut report = StepReport::default();
    if let Err(e) = send_or_owe(run, vec![first.clone()], link, store, &mut report, now).await {
        report
            .problems
            .push(format!("not saved after sending: {e}"));
    }
    Ok(report)
}

/// One step of a ring run that begins at `now` (unix seconds): what is still owed, then the
/// messages waiting on the relays, then a look at the node. Fails only when the run cannot be
/// saved.
///
/// The relays can take a while over the first two, so a message and the look at the node get the
/// time it is by then: half of the ring's window, or all of it, can end meanwhile.
pub async fn step(
    run: &mut RingRun,
    link: &mut Link,
    backend: &dyn LightningBackend,
    store: &RingStore,
    now: u64,
) -> Result<StepReport, StoreError> {
    let began = std::time::Instant::now();
    let by_then = || now.saturating_add(began.elapsed().as_secs());
    run.set_held(store.held().clone());
    let mut report = StepReport::default();
    // The bond, a ring's one payment, looks at the instance's binding first.
    let checked = link
        .check_payees(backend, run.network(), now)
        .with_bond_to(run.instance(), run.instance_node());
    if !run.unsent().is_empty() {
        let owed = run.unsent().to_vec();
        let left = send_in_order(link, &owed, &mut report).await;
        if left.len() != owed.len() {
            run.note_sent(now, &owed[..owed.len() - left.len()], false);
            run.set_unsent(left);
            store.save(run)?;
        }
    }
    match link.poll_ring().await {
        Err(e) => report.problems.push(e),
        Ok(received) => {
            for (id, incoming, sender) in received {
                let identity = link.identity().clone();
                match run
                    .on_message(incoming, &sender, &identity, &checked, by_then())
                    .await
                {
                    Ok(messages) => {
                        store.save(run)?;
                        link.mark_done(id);
                        report.handled += 1;
                        send_or_owe(run, messages, link, store, &mut report, now).await?;
                    }
                    Err(e) => {
                        // A refusal can still change the run (a refused take ends it).
                        store.save(run)?;
                        // A message that came too early may fit later, and a node that gave an
                        // error may answer the next time.
                        match e {
                            RingRunError::OutOfOrder(_) => {}
                            RingRunError::Node(_) => report.node_error(&e),
                            _ => {
                                link.mark_done(id);
                                report.problems.push(format!("refused a message: {e}"));
                            }
                        }
                    }
                }
            }
            // Only after a fetch that worked and read its whole window, and after what it
            // brought: an offer or a take must not end on a round that could not read its answer
            // (#108, as #83 for leases), nor a ring on one that could not read how it ended, nor
            // either on one where a flood left older events unread.
            if link.read_complete() && run.expire_unanswered(now) {
                store.save(run)?;
            }
        }
    }
    // What the instance must still act on goes out again after a wait, although a relay took
    // it: an instance that was down when it came never reads it (#74). The offer and the take
    // only to an instance that answers a repeat with what its first copy made (#115). After
    // the messages, so that what they answered is not sent again. Each message waits its own
    // time: one no relay took goes at the next step, and holds back no other.
    if run.send_again_due(now, link.repeats()) {
        match run.repeats(link.identity(), now, link.repeats()) {
            Ok(again) => {
                for message in &again {
                    match link.send_to_instance(message).await {
                        Ok(()) => {
                            report.sent += 1;
                            run.note_sent(now, std::slice::from_ref(message), true);
                        }
                        Err(e) => report.problems.push(format!("not sent: {e}")),
                    }
                }
                store.save(run)?;
            }
            Err(e) => report.problems.push(format!("cannot send again: {e}")),
        }
    }
    let ticked = run.step(&checked, by_then(), &|run| store.save(run)).await;
    report.problems.extend(checked.notes());
    match ticked {
        Ok(messages) => {
            store.save(run)?;
            send_or_owe(run, messages, link, store, &mut report, now).await?;
        }
        Err(RingRunError::Store(e)) => return Err(e),
        Err(e) => {
            // What it learned before the node failed is kept: that a bond claim expired, say. A
            // channel report such a look made and did not send is not on record as sent, so the
            // next step sends it.
            store.save(run).map_err(|save| save.after_node_error(&e))?;
            report.node_error(&e);
        }
    }
    if run.outcome_owed() {
        let done = match (link.outcomes().allows(run.announced()), run.outcome_event()) {
            (true, Some(Ok(builder))) => publish_outcome(link, builder, &mut report).await,
            (true, Some(Err(e))) => {
                report.problems.push(format!("outcome: {e}"));
                true
            }
            _ => true,
        };
        if done {
            run.set_outcome_sent();
            store.save(run)?;
        }
    }
    Ok(report)
}
