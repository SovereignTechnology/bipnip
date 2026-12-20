//! The channels an agent's runs hold (#124).
//!
//! A run that opens a channel finds it again by looking for one that is new since it noted its
//! channels with the peer, ours and of the contract's capacity: so a run that stopped after its
//! open, or whose open came back as an error after funding, still finds its channel. Another
//! run's channel to the same node can look the same. A run never takes a channel another run
//! holds for its own, and a run that is paid for a channel opened to us refuses one another run
//! already holds.
//!
//! One process steps the runs of a data directory at a time ([`crate::lock`]). What they hold is
//! kept in its memory: the stores fill it as they load their runs, and each run adds its
//! channel the moment it has one, before anything else can look.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

/// What the runs sharing it hold. Clones share one set; [`HeldChannels::default`] is a set of its
/// own, for a run nothing else is stepped beside.
#[derive(Debug, Clone, Default)]
pub struct HeldChannels(Arc<Mutex<Inner>>);

#[derive(Debug, Default)]
struct Inner {
    /// Funding outpoints of channels our node opened for a run: a seller's lease channel, a
    /// ring member's channel to the next member.
    opened: HashSet<String>,
    /// Funding outpoints of channels opened to our node for a run: a buyer's lease channel, a
    /// ring member's channel from the previous member.
    taken: HashSet<String>,
    /// The nodes our node is opening a channel to now, with how many opens are under way.
    opening: HashMap<String, u32>,
}

impl HeldChannels {
    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes a channel our node opened for a run.
    pub fn hold_opened(&self, outpoint: &str) {
        self.inner().opened.insert(outpoint.to_string());
    }

    /// Notes a channel opened to our node for a run.
    pub fn hold_taken(&self, outpoint: &str) {
        self.inner().taken.insert(outpoint.to_string());
    }

    /// True when a run holds this channel, opened by our node.
    pub fn opened_held(&self, outpoint: &str) -> bool {
        self.inner().opened.contains(outpoint)
    }

    /// True when a run holds this channel, opened to our node.
    pub fn taken_held(&self, outpoint: &str) -> bool {
        self.inner().taken.contains(outpoint)
    }

    /// Notes an open to `node` under way, until what this returns is dropped. Drop it only once
    /// the channel the open gave, if any, is held ([`HeldChannels::hold_opened`]).
    pub fn opening(&self, node: &str) -> Opening {
        *self.inner().opening.entry(node.to_string()).or_default() += 1;
        Opening {
            channels: self.clone(),
            node: node.to_string(),
        }
    }

    /// True while an open to `node` is under way. A channel of ours to it that no run holds may
    /// be that open's.
    pub fn opening_to(&self, node: &str) -> bool {
        self.inner().opening.get(node).is_some_and(|n| *n > 0)
    }
}

/// An open under way ([`HeldChannels::opening`]).
#[derive(Debug)]
#[must_use = "the open counts as under way only while this is kept"]
pub struct Opening {
    channels: HeldChannels,
    node: String,
}

impl Drop for Opening {
    fn drop(&mut self) {
        let mut inner = self.channels.inner();
        if let Some(n) = inner.opening.get_mut(&self.node) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                inner.opening.remove(&self.node);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        drop(first);
        assert!(held.opening_to("node"), "one open is still under way");
        drop(second);
        assert!(!held.opening_to("node"));
    }
}
