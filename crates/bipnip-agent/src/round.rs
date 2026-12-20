//! A round of runs: each run stepped once (#118).
//!
//! The daemon's engine and the `lease resume` and `ring resume` loops look at every run they
//! carry once a round, then wait for the poll. A run meets its deadlines by acting at a look,
//! and it counts on its next look coming about one poll later.

use std::future::Future;

/// Steps each of `runs` once with `step`, all at once, and gives back what each step returned,
/// in the order of `runs`. A round then lasts as long as its slowest run, and one run's node or
/// relay calls never hold back another's look. Every call has a time limit of its own, and no
/// step is cut off: an open in flight ends as it would have alone.
pub async fn step_each<'a, T, F, Fut>(
    runs: impl IntoIterator<Item = &'a mut T>,
    step: F,
) -> Vec<Fut::Output>
where
    T: 'a,
    F: FnMut(&'a mut T) -> Fut,
    Fut: Future,
{
    futures_util::future::join_all(runs.into_iter().map(step)).await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::Barrier;

    use super::*;

    /// No run's step holds back another's: each step here waits until every run of the round
    /// has started its own, which run after run would never happen. The steps still change
    /// their own runs, and what they return comes back in the order of the runs (#118).
    #[tokio::test]
    async fn a_round_steps_its_runs_at_once() {
        let mut runs = vec![0u32, 1, 2];
        let all_started = Barrier::new(runs.len());
        let said = step_each(runs.iter_mut(), |run| {
            let all_started = &all_started;
            async move {
                let met = tokio::time::timeout(Duration::from_secs(5), all_started.wait())
                    .await
                    .is_ok();
                *run += 10;
                (met, *run)
            }
        })
        .await;
        assert_eq!(said, vec![(true, 10), (true, 11), (true, 12)]);
        assert_eq!(runs, vec![10, 11, 12]);
    }
}
