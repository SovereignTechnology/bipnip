//! A channel that has everything it needs but never turns active: confirmed, and both nodes
//! connected, yet one waits on the other for good. Two nodes can lose the exchange that makes a
//! channel usable (soak run 4: Core Lightning waited five hours on LND's reestablish), and only
//! a new connection makes them set it up again (#92).

use bipnip_ln::LightningBackend;

/// How long a channel may stay confirmed but inactive before our node is asked to reconnect to
/// the peer, and how long between two such asks.
pub const STALL_WAIT_SECS: u64 = 600;

/// What a run has seen of one channel that is not active yet. Kept in memory only: after a
/// restart the wait starts again.
#[derive(Debug, Default, Clone)]
pub struct Stall {
    since: Option<u64>,
    asked_at: Option<u64>,
}

impl Stall {
    /// The channel is active, or refused for another reason: the wait starts again.
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// At `now`, with the channel confirmed but not active: once it has been so for
    /// [`STALL_WAIT_SECS`], and again at most that often, asks our node to reconnect to `peer`.
    /// Returns what the run is waiting on.
    pub async fn nudge(&mut self, backend: &dyn LightningBackend, peer: &str, now: u64) -> String {
        let since = *self.since.get_or_insert(now);
        let due = now >= since.saturating_add(STALL_WAIT_SECS)
            && self
                .asked_at
                .is_none_or(|at| now >= at.saturating_add(STALL_WAIT_SECS));
        if !due {
            return "it is not active yet".into();
        }
        self.asked_at = Some(now);
        match backend.reconnect(peer).await {
            Ok(()) => {
                "it is not active yet: our node reconnected to the peer to set it up again".into()
            }
            Err(e) => {
                format!("it is not active yet, and our node could not reconnect to the peer: {e}")
            }
        }
    }
}
