//! The channels an agent's runs hold (#124).
//!
//! A run that opens a channel finds it again by looking for one that is new since it noted its
//! channels with the peer, ours and of the contract's capacity: so a run that stopped after its
//! open, or whose open came back as an error after funding, still finds its channel. Another
//! run's channel to the same node can look the same. A run never takes a channel another run
//! holds for its own, and a run that is paid for a channel opened to us refuses one another run
//! already holds.
//!
//! A run whose open came back as an error may still have funded its channel (an answer lost),
//! and a run taken up again mid-open may have funded one before it stopped: until such a run
//! has looked for its channel again, its open counts as under way, and no other run takes a
//! channel to that node or opens one beside it.
//!
//! A buyer, or a ring member for the channel reported to it, holds that channel once it passed
//! our node's check, not at the report: a report the check refuses holds nothing.
//!
//! A splice moves a channel to another funding outpoint, and it is still the same channel. So a
//! channel is noted, and held, under its outpoint and under the id that it keeps, where the node
//! gives one ([`ChannelView::names`]): nobody is paid twice for a channel by splicing it.
//!
//! One process steps the runs of a data directory at a time ([`crate::lock`]). What they hold is
//! kept in its memory: the stores fill it as they load their runs, and each run adds its
//! channel the moment it has one, before anything else can look.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use bipnip_ln::ChannelView;

/// The names of `channels`: what a run notes of the channels that our node has, to tell a new one
/// from them later ([`is_among`]).
pub fn names(channels: &[ChannelView]) -> Vec<String> {
    let names = channels.iter().flat_map(ChannelView::names);
    names.map(str::to_string).collect()
}

/// True when `channel` is one of those whose `names` were noted, spliced since or not.
pub fn is_among(names: &[String], channel: &ChannelView) -> bool {
    channel
        .names()
        .any(|name| names.iter().any(|noted| noted == name))
}

/// The one of `channels` at `outpoint` or, if a splice has moved it from there, the one with the
/// `channel_id` that our node gave for it while it was at that outpoint.
pub fn find<'a>(
    channels: &'a [ChannelView],
    outpoint: &str,
    channel_id: Option<&str>,
) -> Option<&'a ChannelView> {
    let there = channels.iter().find(|c| c.funding_outpoint == outpoint);
    there.or_else(|| {
        let id = channel_id?;
        channels
            .iter()
            .find(|c| c.channel_id.as_deref() == Some(id))
    })
}

/// What the runs sharing it hold. Clones share one set; [`HeldChannels::default`] is a set of its
/// own, for a run nothing else is stepped beside.
#[derive(Debug, Clone, Default)]
pub struct HeldChannels(Arc<Mutex<Inner>>);

#[derive(Debug, Default)]
struct Inner {
    /// Names of channels our node opened for a run: a seller's lease channel, a ring member's
    /// channel to the next member.
    opened: HashSet<String>,
    /// Names of channels opened to our node for a run, once they passed its check: a buyer's lease
    /// channel, a ring member's channel from the previous member.
    taken: HashSet<String>,
    /// The opens to each node whose channel, if they gave one, no run holds yet, oldest first.
    opening: HashMap<String, BTreeSet<u64>>,
    /// The number the next open gets.
    next_open: u64,
}

impl HeldChannels {
    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes a channel our node opened for a run, by one of its names.
    pub fn hold_opened(&self, name: &str) {
        self.inner().opened.insert(name.to_string());
    }

    /// Notes a channel opened to our node that passed a run's check, by one of its names.
    pub fn hold_taken(&self, name: &str) {
        self.inner().taken.insert(name.to_string());
    }

    /// True when a run holds the channel of this name, opened by our node.
    pub fn opened_held(&self, name: &str) -> bool {
        self.inner().opened.contains(name)
    }

    /// True when a run holds the channel of this name, opened to our node.
    pub fn taken_held(&self, name: &str) -> bool {
        self.inner().taken.contains(name)
    }

    /// Notes an open to `node`, as under way until what this returns is dropped: drop it once
    /// the channel the open gave, if any, is held ([`HeldChannels::hold_opened`]), or once a look
    /// found that it gave none. The run keeps it until then, across steps.
    pub fn opening(&self, node: &str) -> Opening {
        let mut inner = self.inner();
        inner.next_open += 1;
        let id = inner.next_open;
        inner
            .opening
            .entry(node.to_string())
            .or_default()
            .insert(id);
        Opening {
            channels: self.clone(),
            node: node.to_string(),
            id,
        }
    }

    /// True while an open to `node` other than `own` is under way and, when `own` is an open to
    /// it, older than `own`: a channel of ours to `node` that no run holds may be that open's.
    /// The oldest open looks first, so runs taken up again all mid-open never wait on each other.
    pub fn opening_before(&self, node: &str, own: Option<&Opening>) -> bool {
        let inner = self.inner();
        let Some(ids) = inner.opening.get(node) else {
            return false;
        };
        match own {
            Some(own) if own.node == node && Arc::ptr_eq(&own.channels.0, &self.0) => {
                ids.first().is_some_and(|first| *first < own.id)
            }
            _ => !ids.is_empty(),
        }
    }

    /// True while any open to `node` is under way.
    pub fn opening_to(&self, node: &str) -> bool {
        self.opening_before(node, None)
    }
}

/// An open under way ([`HeldChannels::opening`]).
#[derive(Debug)]
#[must_use = "the open counts as under way only while this is kept"]
pub struct Opening {
    channels: HeldChannels,
    node: String,
    id: u64,
}

impl Drop for Opening {
    fn drop(&mut self) {
        let mut inner = self.channels.inner();
        if let Some(ids) = inner.opening.get_mut(&self.node) {
            ids.remove(&self.id);
            if ids.is_empty() {
                inner.opening.remove(&self.node);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_channel_is_found_at_its_outpoint_or_by_the_id_it_had_there() {
        let channel = |outpoint: &str, id: Option<&str>| ChannelView {
            remote_pubkey: String::new(),
            funding_outpoint: outpoint.into(),
            channel_id: id.map(str::to_string),
            capacity_sat: 1,
            local_initiator: false,
            announced: true,
            confirmations: 1,
            active: true,
            channel_type: bipnip_ln::ChannelType::Anchors,
        };
        let channels = [
            channel("aa:0", None),
            channel("bb:0", Some("b")),
            channel("cc:0", Some("c")),
        ];
        for (outpoint, id, at) in [
            ("aa:0", None, Some("aa:0")),
            ("bb:0", Some("b"), Some("bb:0")),
            ("bb:1", Some("b"), Some("bb:0")),
            // Two that both fit: the one at the outpoint.
            ("cc:0", Some("b"), Some("cc:0")),
            ("bb:1", Some("d"), None),
            ("bb:1", None, None),
        ] {
            let found = find(&channels, outpoint, id).map(|c| c.funding_outpoint.as_str());
            assert_eq!(found, at, "{outpoint} {id:?}");
        }
    }

    #[test]
    fn clones_share_what_is_held_and_opens_count_while_kept() {
        let held = HeldChannels::default();
        let other = held.clone();
        other.hold_opened("aa:0");
        other.hold_taken("bb:1");
        assert!(held.opened_held("aa:0") && !held.taken_held("aa:0"));
        assert!(held.taken_held("bb:1") && !held.opened_held("bb:1"));
        assert!(
            !HeldChannels::default().opened_held("aa:0"),
            "a set of its own"
        );

        let first = held.opening("node");
        let second = other.opening("node");
        assert!(held.opening_to("node") && !held.opening_to("another"));
        // Each open waits only for the older ones.
        assert!(!held.opening_before("node", Some(&first)));
        assert!(held.opening_before("node", Some(&second)));
        assert!(held.opening_before("node", None));
        let elsewhere = held.opening("another");
        assert!(held.opening_before("node", Some(&elsewhere)));
        let apart = HeldChannels::default().opening("node");
        assert!(held.opening_before("node", Some(&apart)), "not of this set");
        drop(first);
        assert!(!held.opening_before("node", Some(&second)));
        assert!(held.opening_to("node"), "one open is still under way");
        drop(second);
        assert!(!held.opening_to("node"));
    }
}
