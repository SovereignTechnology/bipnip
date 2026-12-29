//! Watching a leased channel on our own node, from the moment the lease is active until it has
//! run its length or the channel is gone.
//!
//! A lease's end is counted the way the rest of the lease counts: in confirmations of the funding
//! transaction on our own node. The lease has run its length once our node showed the channel
//! open with as many confirmations as the lease is long. When the channel is gone, how it ended
//! is decided from what our node saw before and what it says of the close; when it cannot be
//! told, the answer is [`Ending::Unknown`], never a guess.
//!
//! A splice closes nothing. It moves the channel to another funding transaction, and our node then
//! lists it under that one's outpoint; the id that the channel keeps tells that it is the same. The
//! lease goes on, counted from the first funding transaction. Only when a splice leaves the channel
//! with less than the leased capacity is what was leased gone, from that block on.

use bipnip_ln::{BackendError, ClosedChannel, Closer, LightningBackend};
use mostro_core::lease::LeaseTerms;
use serde::{Deserialize, Serialize};

/// Looks in a row that must find the channel neither open nor known to be closing before it is
/// taken as gone (a node that keeps no record of closed channels says nothing more).
const MISSING_LOOKS: u8 = 2;

/// Who closed the channel, as our node says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ClosedBy {
    /// Our node.
    Us,
    /// The other party's node.
    Peer,
    /// Our node does not say.
    Unknown,
}

impl From<Closer> for ClosedBy {
    fn from(closer: Closer) -> Self {
        match closer {
            Closer::Local => ClosedBy::Us,
            Closer::Remote => ClosedBy::Peer,
            Closer::Unknown => ClosedBy::Unknown,
        }
    }
}

/// How the leased channel ended, as far as our node can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Ending {
    /// The lease ran its length: the channel was open at the lease's last block.
    Ran,
    /// The channel closed before the lease's last block.
    Early,
    /// The channel is gone and our node cannot say when (nobody looked in time, and the node
    /// gives no close height).
    Unknown,
}

/// The channel is gone: how, and who closed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gone {
    /// How the lease ended.
    pub ending: Ending,
    /// Who closed the channel.
    pub closed_by: ClosedBy,
    /// Height of the block that confirmed the close, where our node gives it.
    pub close_height: Option<u32>,
}

/// What our node has shown of the leased channel. Stored with the run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Watch {
    /// The id that the channel keeps when a splice moves it, if our node gives one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    /// The funding outpoint that a splice moved the channel to, the last one if there were more.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spliced_to: Option<String>,
    /// Height of the block that holds the funding transaction, as our node's last count put it:
    /// moved when a reorganisation moves the transaction ([`Watch::saw_open`]). The first funding
    /// transaction, however often the channel is spliced after that.
    #[serde(default)]
    pub funding_height: Option<u32>,
    /// Most confirmations, since the funding transaction was last put in a block, at which our
    /// node vouched for the channel being open (its count less its lag).
    #[serde(default)]
    pub seen_confirmations: u32,
    /// Looks in a row that found the channel neither open nor known to be closing.
    #[serde(default)]
    pub missing_looks: u8,
    /// Set once the channel is gone.
    #[serde(default)]
    pub gone: Option<Gone>,
}

impl Watch {
    /// True once the lease has run its length: our node showed the channel open with
    /// `duration_blocks` confirmations, or it closed after the lease's last block.
    pub fn ran(&self, duration_blocks: u32) -> bool {
        self.seen_confirmations >= duration_blocks
            || self.gone.is_some_and(|gone| gone.ending == Ending::Ran)
    }

    /// The lease's last block: the one at which the funding transaction has as many
    /// confirmations as the lease is long. Known once a confirmation was seen.
    pub fn last_block(&self, duration_blocks: u32) -> Option<u32> {
        self.funding_height
            .map(|height| height.saturating_add(duration_blocks.saturating_sub(1)))
    }

    /// Notes a look that found the channel open with `confirmations` while our node's best block
    /// is `tip`, on a node that may list a channel as open for `lag` blocks after its close
    /// confirmed ([`LightningBackend::close_lag_blocks`]).
    ///
    /// The count follows the funding transaction: a look that puts it in another block than the
    /// last one did (a reorganisation moved it), or out of the chain, starts the count again
    /// from where it is now (#104). And it counts only the blocks the look vouches for: on a node
    /// with a lag, a channel listed at the tip was open only `lag` blocks below it.
    pub fn saw_open(&mut self, confirmations: u32, tip: u32, lag: u32) {
        self.missing_looks = 0;
        if confirmations == 0 {
            self.funding_height = None;
            self.seen_confirmations = 0;
            return;
        }
        let height = tip.saturating_add(1).saturating_sub(confirmations);
        if self.funding_height != Some(height) {
            self.funding_height = Some(height);
            self.seen_confirmations = 0;
        }
        self.seen_confirmations = self
            .seen_confirmations
            .max(confirmations.saturating_sub(lag));
    }

    /// Notes a look that did not find the channel open. `closed` is what our node says of a close:
    /// `Some` when it knows the channel is closing or closed, `None` when it does not know or
    /// cannot say. Our node's best block is `tip`. Settles [`Watch::gone`] at once when the node
    /// knows of the close, else after [`MISSING_LOOKS`] such looks in a row. A close still
    /// settling on a node that gives its height once it is final waits for that height whenever
    /// the answer turns on it.
    pub fn saw_missing(&mut self, closed: Option<ClosedChannel>, tip: u32, duration_blocks: u32) {
        if self.gone.is_some() {
            return;
        }
        let (closed_by, close_height) = match closed {
            Some(closed)
                if closed.settling
                    && closed.close_height.is_none()
                    && self.last_block(duration_blocks).is_some()
                    && self.ending(None, tip, duration_blocks) == Ending::Unknown =>
            {
                self.missing_looks = 0;
                return;
            }
            Some(closed) => (closed.closer.into(), closed.close_height),
            None => {
                self.missing_looks = self.missing_looks.saturating_add(1);
                if self.missing_looks < MISSING_LOOKS {
                    return;
                }
                (ClosedBy::Unknown, None)
            }
        };
        let ending = self.ending(close_height, tip, duration_blocks);
        self.gone = Some(Gone {
            ending,
            closed_by,
            close_height,
        });
    }

    fn ending(&self, close_height: Option<u32>, tip: u32, duration_blocks: u32) -> Ending {
        if self.seen_confirmations >= duration_blocks {
            return Ending::Ran;
        }
        let Some(last) = self.last_block(duration_blocks) else {
            return Ending::Unknown;
        };
        // The channel is not open now, and the lease's last block has not even been reached.
        if tip < last {
            return Ending::Early;
        }
        match close_height {
            // Closed in a block after the last one: at the last block it was still open.
            Some(height) if height > last => Ending::Ran,
            Some(_) => Ending::Early,
            None => Ending::Unknown,
        }
    }

    /// As [`Watch::look`], for a lease that is not active yet: notes the channel when our node shows
    /// it open, and nothing otherwise. True unless the look failed or did not find it open.
    pub async fn note(
        &mut self,
        backend: &dyn LightningBackend,
        peer: &str,
        outpoint: &str,
        terms: &LeaseTerms,
    ) -> bool {
        let mut seen = self.clone();
        let looked = seen.look(backend, peer, outpoint, terms).await;
        let open = looked.is_ok() && seen.gone.is_none() && seen.missing_looks == 0;
        if open {
            *self = seen;
        }
        open
    }

    /// Looks at our node: notes the channel with `peer` that a lease of these `terms` got at
    /// `outpoint` as open, or as missing with what the node says of its close. A node that keeps no
    /// record of closed channels counts as saying nothing; any other failure is passed on and
    /// nothing is noted.
    pub async fn look(
        &mut self,
        backend: &dyn LightningBackend,
        peer: &str,
        outpoint: &str,
        terms: &LeaseTerms,
    ) -> Result<(), BackendError> {
        if self.gone.is_some() {
            return Ok(());
        }
        // The count is taken against the tip read on either side of the listing: a block found
        // in between would put the funding transaction a block off where it is, and the look
        // waits for the next one instead.
        let before = backend.node_info().await?.block_height;
        let channels = backend.channels_with(peer).await?;
        let tip = backend.node_info().await?.block_height;
        if tip != before {
            return Ok(());
        }
        let outpoint = self.spliced_to.as_deref().unwrap_or(outpoint);
        let there = channels
            .iter()
            .find(|channel| channel.funding_outpoint == outpoint)
            .or_else(|| {
                channels.iter().find(|channel| {
                    channel.channel_id.is_some() && channel.channel_id == self.channel_id
                })
            });
        let Some(channel) = there else {
            let closed = match backend.closed_channel(peer, outpoint).await {
                Ok(closed) => closed,
                Err(BackendError::Unsupported(_)) => None,
                Err(e) => return Err(e),
            };
            self.saw_missing(closed, tip, terms.duration_blocks);
            return Ok(());
        };
        if channel.funding_outpoint != outpoint {
            self.spliced_to = Some(channel.funding_outpoint.clone());
        }
        self.channel_id.clone_from(&channel.channel_id);
        let block = |confirmations: u32| tip.saturating_add(1).saturating_sub(confirmations);
        if channel.capacity_sat < terms.capacity_sat {
            // What was leased went with the splice, in the block that holds it. A splice takes both
            // nodes, and ours does not say which of them asked for it.
            let spliced = ClosedChannel {
                closer: Closer::Unknown,
                close_height: (channel.confirmations > 0).then(|| block(channel.confirmations)),
                settling: false,
            };
            self.saw_missing(Some(spliced), tip, terms.duration_blocks);
            return Ok(());
        }
        // The node counts from the splice, the lease from the first funding transaction.
        let confirmations = match (&self.spliced_to, self.funding_height) {
            (Some(_), Some(height)) => block(height),
            _ => channel.confirmations,
        };
        self.saw_open(confirmations, tip, backend.close_lag_blocks());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DURATION: u32 = 100;

    fn closed(closer: Closer, close_height: Option<u32>) -> Option<ClosedChannel> {
        Some(ClosedChannel {
            closer,
            close_height,
            settling: false,
        })
    }

    /// What LND says of a close it has noticed but not yet made final: no closer, no height.
    fn settling() -> Option<ClosedChannel> {
        Some(ClosedChannel {
            closer: Closer::Unknown,
            close_height: None,
            settling: true,
        })
    }

    /// A watch that saw the channel open with `confirmations` at `tip`.
    fn seen(confirmations: u32, tip: u32) -> Watch {
        let mut watch = Watch::default();
        watch.saw_open(confirmations, tip, 0);
        watch
    }

    #[test]
    fn the_funding_height_and_the_last_block_come_from_the_first_confirmed_look() {
        let mut watch = Watch::default();
        watch.saw_open(0, 200, 0);
        assert_eq!(watch.funding_height, None);
        watch.saw_open(3, 202, 0);
        assert_eq!(watch.funding_height, Some(200));
        // A later look that puts the funding tx in the same block does not move it.
        watch.saw_open(10, 209, 0);
        assert_eq!(watch.funding_height, Some(200));
        assert_eq!(watch.last_block(DURATION), Some(299));
        assert_eq!(watch.seen_confirmations, 10);
        assert!(!watch.ran(DURATION));
        watch.saw_open(DURATION, 299, 0);
        assert!(watch.ran(DURATION));
    }

    #[test]
    fn a_funding_tx_a_reorg_moved_moves_the_last_block_with_it() {
        // Soak run 6 (#104): a 6-block lease confirmed at 729 and seen to 3 confirmations; blocks
        // 729-731 were replaced, and the funding tx confirmed again at 732.
        const SIX: u32 = 6;
        let mut watch = Watch::default();
        for (confirmations, tip) in [(1, 729), (2, 730), (3, 731)] {
            watch.saw_open(confirmations, tip, 0);
        }
        // Out of the chain for a moment, then in it again three blocks up.
        watch.saw_open(0, 731, 0);
        for (confirmations, tip) in [(1, 732), (2, 733)] {
            watch.saw_open(confirmations, tip, 0);
        }
        assert_eq!(watch.funding_height, Some(732));
        assert_eq!(watch.seen_confirmations, 2);
        assert_eq!(watch.last_block(SIX), Some(737));
        assert!(!watch.ran(SIX));
        // Closed at 735, two blocks before the lease's last block: early, not run.
        watch.saw_missing(closed(Closer::Remote, Some(735)), 736, SIX);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Early));
        assert!(!watch.ran(SIX));

        // A node that never shows the funding tx unconfirmed: the moved count alone moves it.
        let mut watch = seen(3, 731);
        watch.saw_open(1, 732, 0);
        assert_eq!(watch.funding_height, Some(732));
        assert_eq!(watch.seen_confirmations, 1);
        assert_eq!(watch.last_block(SIX), Some(737));
    }

    #[test]
    fn a_node_that_lists_a_closed_channel_for_a_while_vouches_only_that_far_below_its_tip() {
        // LND lists a channel its peer closed until the close has three confirmations (#104).
        const SIX: u32 = 6;
        const LAG: u32 = 2;
        // Funded at 732, so the last block is 737; the peer's close confirms in 737 itself.
        let mut watch = Watch::default();
        for tip in 732..=738 {
            watch.saw_open(tip - 731, tip, LAG);
        }
        // Listed at 738 with 7 confirmations: open for certain only up to 736.
        assert_eq!(watch.seen_confirmations, 5);
        assert!(!watch.ran(SIX));
        // At 739 the node knows of the close but not yet its height: the answer turns on it.
        watch.saw_missing(settling(), 739, SIX);
        assert_eq!(watch.gone, None);
        // At 740 it says: closed in the last block, so the lease did not run.
        watch.saw_missing(closed(Closer::Remote, Some(737)), 740, SIX);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Early));
        assert!(!watch.ran(SIX));

        // Still listed two blocks past the last one: it was open at the last block.
        let mut watch = Watch::default();
        for tip in 732..=739 {
            watch.saw_open(tip - 731, tip, LAG);
        }
        assert!(watch.ran(SIX));
    }

    #[test]
    fn a_close_still_settling_settles_at_once_when_its_height_cannot_change_the_answer() {
        const SIX: u32 = 6;
        // Gone before the last block (737) was reached: early, whenever it closed.
        let mut watch = Watch::default();
        for tip in 732..=734 {
            watch.saw_open(tip - 731, tip, 2);
        }
        watch.saw_missing(settling(), 735, SIX);
        assert_eq!(
            watch.gone,
            Some(Gone {
                ending: Ending::Early,
                closed_by: ClosedBy::Unknown,
                close_height: None,
            })
        );
        // Never confirmed while watched: nothing can be told, and no height would tell it.
        let mut watch = Watch::default();
        watch.saw_missing(settling(), 740, SIX);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Unknown));
    }

    #[test]
    fn a_close_the_node_reports_settles_at_once() {
        // Closed by the peer at block 250, before the last block (299).
        let mut watch = seen(10, 209);
        watch.saw_missing(closed(Closer::Remote, Some(250)), 255, DURATION);
        assert_eq!(
            watch.gone,
            Some(Gone {
                ending: Ending::Early,
                closed_by: ClosedBy::Peer,
                close_height: Some(250),
            })
        );
        assert!(!watch.ran(DURATION));
        // Nothing moves it afterwards.
        watch.saw_missing(closed(Closer::Local, Some(400)), 400, DURATION);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Early));
    }

    #[test]
    fn a_close_after_the_last_block_means_the_lease_ran_even_unseen() {
        // Our agent was away from block 209 until after the close at 300.
        let mut watch = seen(10, 209);
        watch.saw_missing(closed(Closer::Local, Some(300)), 310, DURATION);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Ran));
        assert!(watch.ran(DURATION));
        // Closed in the last block itself: at that block it was no longer open.
        let mut watch = seen(10, 209);
        watch.saw_missing(closed(Closer::Local, Some(299)), 310, DURATION);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Early));
    }

    #[test]
    fn a_close_with_no_height_is_early_only_before_the_last_block() {
        let mut watch = seen(10, 209);
        watch.saw_missing(closed(Closer::Remote, None), 250, DURATION);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Early));
        let mut watch = seen(10, 209);
        watch.saw_missing(closed(Closer::Remote, None), 310, DURATION);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Unknown));
        // Seen through to the end: it ran, whatever the node says of the close.
        let mut watch = seen(DURATION, 299);
        watch.saw_missing(closed(Closer::Remote, None), 310, DURATION);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Ran));
    }

    #[test]
    fn a_channel_missing_with_nothing_said_is_gone_only_on_the_second_look() {
        let mut watch = seen(10, 209);
        watch.saw_missing(None, 220, DURATION);
        assert_eq!(watch.gone, None);
        // Open again on the next look (a node that briefly did not list it): the count restarts.
        watch.saw_open(12, 211, 0);
        watch.saw_missing(None, 220, DURATION);
        assert_eq!(watch.gone, None);
        watch.saw_missing(None, 221, DURATION);
        assert_eq!(
            watch.gone,
            Some(Gone {
                ending: Ending::Early,
                closed_by: ClosedBy::Unknown,
                close_height: None,
            })
        );
    }

    #[test]
    fn with_no_confirmation_ever_seen_nothing_can_be_told() {
        let mut watch = Watch::default();
        watch.saw_missing(closed(Closer::Remote, Some(250)), 255, DURATION);
        assert_eq!(watch.gone.map(|gone| gone.ending), Some(Ending::Unknown));
    }

    #[test]
    fn a_stored_watch_reads_back_and_an_empty_one_is_the_default() {
        let mut watch = seen(10, 209);
        watch.saw_missing(closed(Closer::Remote, Some(250)), 255, DURATION);
        let text = serde_json::to_string(&watch).expect("json");
        assert_eq!(serde_json::from_str::<Watch>(&text).expect("read"), watch);
        assert_eq!(
            serde_json::from_str::<Watch>("{}").expect("read"),
            Watch::default()
        );
        assert!(serde_json::from_str::<Watch>(r#"{"other":1}"#).is_err());
    }
}
