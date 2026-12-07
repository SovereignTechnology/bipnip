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
            // Where the peer made the connection, only the peer's side can dial again: the next
            // look says whether the channel came back (CodeRabbit on #96).
            Ok(()) => {
                "it is not active yet: our node dropped its connection to the peer, for both \
                       to set the channel up again"
                    .into()
            }
            Err(e) => format!(
                "it is not active yet, and our node could not reset its connection to the peer: {e}"
            ),
        }
    }
}

/// How often the node that opened a channel dials its peer while the channel is not active.
pub const DIAL_GAP_SECS: u64 = 60;

/// The other side of a stall. The peer's node may drop the connection to set the channel up
/// again and know no address to dial back (the connection was its peer's), and the node that
/// opened the channel may not dial again by itself: LND forgets the address it dialed once the
/// peer's node announcement names none (#92). So the agent of the node that opened the channel
/// dials the address the peer gave, while the channel is confirmed but not active. Kept in
/// memory only.
#[derive(Debug, Default, Clone)]
pub struct Dial {
    at: Option<u64>,
}

impl Dial {
    /// At `now`: if our channel with `peer` funded at `outpoint` is confirmed but not active,
    /// dials `address`, at most every [`DIAL_GAP_SECS`]. A node connected already says so; a dial
    /// that failed is tried again after the gap.
    pub async fn keep(
        &mut self,
        backend: &dyn LightningBackend,
        peer: &str,
        address: Option<&str>,
        outpoint: &str,
        now: u64,
    ) {
        let Some(address) = address else {
            return;
        };
        if self
            .at
            .is_some_and(|at| now < at.saturating_add(DIAL_GAP_SECS))
        {
            return;
        }
        let Ok(channels) = backend.channels_with(peer).await else {
            return;
        };
        if !channels
            .iter()
            .any(|c| c.funding_outpoint == outpoint && c.confirmations > 0 && !c.active)
        {
            return;
        }
        self.at = Some(now);
        let _ = backend.connect(peer, address).await;
    }
}
