// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Effect dispatch keeps ordinary work off the core's lease timer thread.

use super::{CompletedEffect, EffectFuture, Ownership, TimerArm, TimerSlots};
use crate::ownership_store::now_ms;
use celld_logic::{CasGuard, Event, Failure, LeaseCasOutcome, NodeLeaseRecord, OpId};
use futures_util::stream::FuturesUnordered;
use std::future::Future;
use tokio_util::time::{delay_queue, DelayQueue};

enum EffectJob {
    Spawn(EffectFuture),
    // Lease authority must progress even when the host workers are occupied.
    Lease(EffectFuture),
}

pub(crate) enum LeaseRequest {
    ReadSelf {
        op: OpId,
        node: String,
        /// The prior record's peer-visible expiry for a renewal readback.
        /// Bounds the read to half the remaining authority; `None`
        /// (initial acquisition) reads unbounded.
        authority_expires_ms: Option<u64>,
    },
    Cas {
        op: OpId,
        guard: CasGuard,
        record: NodeLeaseRecord,
        authority_expires_ms: Option<u64>,
    },
}

/// How long a renewal waits after a lease conflict before it retries with the
/// same guard. The retry's own attempt is bounded to half the authority left,
/// floored at 250 ms, so the wait is skipped unless the authority covers it
/// plus that floor with margin.
fn conflict_wait_ms(remaining_ms: u64) -> u64 {
    const WAIT_MS: u64 = 25;
    const RETRY_FLOOR_MS: u64 = 250;
    if remaining_ms >= 2 * (WAIT_MS + RETRY_FLOOR_MS) {
        WAIT_MS
    } else {
        0
    }
}

/// Futures and timer arms emitted by one Actor transition.
#[derive(Default)]
pub struct StepOutput {
    effects: Vec<EffectJob>,
    pub timers: Vec<TimerArm>,
}

impl StepOutput {
    /// Queue ordinary effect work. In production the drain spawns it on the host
    /// runtime immediately after the Actor step, so it runs to completion and
    /// the core polls only its join handle.
    ///
    /// The difference from `spawn_detached` is only visible when a deterministic
    /// driver takes the queue: dropping an unpolled future discards this work
    /// before it starts.
    pub(crate) fn spawn_scoped(
        &mut self,
        future: impl Future<Output = CompletedEffect> + Send + 'static,
    ) {
        self.effects.push(EffectJob::Spawn(Box::pin(future)));
    }

    /// Production behavior is identical to `spawn_scoped`: the work runs to
    /// completion on the host runtime and the core polls only a join handle.
    ///
    /// This method exists because deterministic worlds drop queued futures and
    /// name these tasks by their `actor.rs` spawn site. Starting the work at the
    /// call keeps seeded stop, restore, and durability regressions on their
    /// existing schedules.
    ///
    /// `#[track_caller]` is load-bearing: the simulated spawn records the caller
    /// location as the task's spawn site.
    #[track_caller]
    pub(crate) fn spawn_detached(
        &mut self,
        future: impl Future<Output = CompletedEffect> + Send + 'static,
    ) {
        let task = crate::asyncrt::spawn(future);
        self.spawn_scoped(join_effect(task));
    }

    pub(crate) fn lease(&mut self, request: LeaseRequest, ownership: &Ownership) {
        let ownership = ownership.clone();
        let future: EffectFuture = match request {
            LeaseRequest::ReadSelf {
                op,
                node,
                authority_expires_ms,
            } => Box::pin(async move {
                // A renewal readback that hangs on a stalled store wedges
                // every renewal behind it until the fence timer, with proven
                // headroom left. Bound it like the CAS arm and report a
                // timeout as definite: a read commits nothing, and the core
                // retries from preserved authority.
                let result = match authority_expires_ms {
                    Some(expires_ms) => {
                        let remaining = expires_ms.saturating_sub(now_ms());
                        let bound =
                            std::time::Duration::from_millis((remaining / 2).clamp(250, 2_500));
                        match crate::asyncrt::timeout(bound, ownership.read_self_node_lease(&node))
                            .await
                        {
                            Ok(result) => result,
                            Err(_) => Err(Failure::Definite),
                        }
                    }
                    None => ownership.read_self_node_lease(&node).await,
                };
                CompletedEffect::plain(Event::SelfNodeLeaseRead {
                    op,
                    now_ms: now_ms(),
                    now_mono_ms: crate::asyncrt::mono_ms(),
                    result,
                })
            }),
            LeaseRequest::Cas {
                op,
                guard,
                record,
                authority_expires_ms,
            } => Box::pin(async move {
                let attempt_started_mono_ms = crate::asyncrt::mono_ms();
                let node = record.node.clone();
                let candidate_expires_ms = record.expires_ms;
                // Logged before the CAS: with only the completion line, a
                // renewal hung on a storage tail is indistinguishable from
                // a timer that never fired (the n6 fence, 2026-08-11).
                tracing::info!(
                    event = "node_lease_attempt_started",
                    %node,
                    attempt = if authority_expires_ms.is_some() {
                        "renew"
                    } else {
                        "acquire"
                    },
                    prior_authority_headroom_ms = authority_expires_ms
                        .map(|expires_ms| expires_ms.saturating_sub(now_ms()))
                        .unwrap_or(0),
                    "node lease attempt started"
                );
                // A renewal must return while proven authority remains,
                // because only a returned attempt lets the ambiguity
                // read-back run before the watchdog. The 10:15Z R2
                // brownout fenced 9 nodes whose sole hung attempt was
                // still inside the transport's 15 s timeout when the
                // 10 s TTL expired. Bound the attempt to half the
                // remaining authority (capped, floored) and map timeout
                // to Ambiguous — the same conservative outcome a lost
                // response already produces, so safety is unchanged.
                // The stamp survives a timed-out attempt: the backend
                // writes it through the out-parameter synchronously at
                // serialization, before the transport await, so even a
                // dropped future has reported what the possibly-landed
                // body carried.
                let mut stamped_log_state = None;
                let result = match authority_expires_ms {
                    Some(expires_ms) => {
                        let remaining = expires_ms.saturating_sub(now_ms());
                        let bound =
                            std::time::Duration::from_millis((remaining / 2).clamp(250, 2_500));
                        match crate::asyncrt::timeout(
                            bound,
                            ownership.cas_node_lease(guard, record, &mut stamped_log_state),
                        )
                        .await
                        {
                            Ok(result) => result,
                            Err(_) => Err(Failure::Ambiguous),
                        }
                    }
                    None => {
                        ownership
                            .cas_node_lease(guard, record, &mut stamped_log_state)
                            .await
                    }
                };
                let completed_ms = now_ms();
                let elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(attempt_started_mono_ms);
                let prior_authority_headroom_ms = authority_expires_ms
                    .map(|expires_ms| expires_ms.saturating_sub(completed_ms))
                    .unwrap_or(0);
                let candidate_headroom_ms = candidate_expires_ms.saturating_sub(completed_ms);
                let attempt = if authority_expires_ms.is_some() {
                    "renew"
                } else {
                    "acquire"
                };
                let outcome = match &result {
                    Ok(LeaseCasOutcome::Applied { .. }) => "applied",
                    Ok(LeaseCasOutcome::Rejected) => "rejected",
                    Ok(LeaseCasOutcome::Conflict) => "conflict",
                    Err(Failure::Ambiguous) => "ambiguous",
                    Err(Failure::Definite) => "definite_failure",
                };
                if matches!(&result, Ok(LeaseCasOutcome::Applied { .. })) {
                    tracing::info!(
                        event = "node_lease_attempt",
                        %node,
                        attempt,
                        outcome,
                        elapsed_ms,
                        prior_authority_headroom_ms,
                        candidate_headroom_ms,
                        "node lease attempt completed"
                    );
                } else {
                    tracing::warn!(
                        event = "node_lease_attempt",
                        %node,
                        attempt,
                        outcome,
                        elapsed_ms,
                        prior_authority_headroom_ms,
                        candidate_headroom_ms,
                        "node lease attempt did not apply"
                    );
                }
                // A conflict means the store is still working on another
                // operation: give it a moment before the core's same-guard
                // retry lands. The wait is spent out of the authority the
                // retry needs, so it only happens when that authority can
                // cover the wait plus an attempt.
                if let (Ok(LeaseCasOutcome::Conflict), Some(expires_ms)) =
                    (&result, authority_expires_ms)
                {
                    let wait_ms = conflict_wait_ms(expires_ms.saturating_sub(now_ms()));
                    if wait_ms > 0 {
                        crate::asyncrt::sleep(std::time::Duration::from_millis(wait_ms)).await;
                    }
                }
                CompletedEffect::plain(Event::NodeLeaseCasCompleted {
                    op,
                    now_ms: now_ms(),
                    now_mono_ms: crate::asyncrt::mono_ms(),
                    result,
                    stamped_log_state,
                })
            }),
        };
        self.effects.push(EffectJob::Lease(future));
    }
}

/// The completion of one spawned effect. A task that panicked is a bug and takes
/// the core with it. A task that was cancelled has no completion to report: the
/// runtime that ran it is going away, so it never completes, and the core is
/// left to the process's own exit instead of panicking on the way out.
pub(crate) async fn join_effect<T>(
    task: impl Future<Output = Result<T, crate::asyncrt::TaskPanic>>,
) -> T {
    match task.await {
        Ok(completed) => completed,
        Err(error) if error.cancelled => std::future::pending().await,
        Err(error) => panic!("actor effect task panicked: {error:?}"),
    }
}

pub(crate) fn drain_step_output(
    out: &mut StepOutput,
    effects: &mut FuturesUnordered<EffectFuture>,
    delays: &mut DelayQueue<TimerArm>,
    timers: &mut TimerSlots<delay_queue::Key>,
) {
    for job in out.effects.drain(..) {
        match job {
            EffectJob::Spawn(future) => {
                // Spawn only at the production drain so deterministic drivers
                // can take the futures and retain their existing schedule.
                let task = crate::asyncrt::spawn(future);
                effects.push(Box::pin(join_effect(task)));
            }
            EffectJob::Lease(future) => effects.push(future),
        }
    }
    for arm in out.timers.drain(..) {
        let delay = std::time::Duration::from_millis(
            arm.at_mono_ms.saturating_sub(crate::asyncrt::mono_ms()),
        );
        let key = delays.insert(arm.clone(), delay);
        if let Some(displaced) = timers.install(&arm, key) {
            delays.remove(&displaced);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::join_effect;
    use crate::asyncrt::TaskPanic;
    use futures_util::FutureExt;

    fn failed(cancelled: bool) -> Result<u8, TaskPanic> {
        Err(TaskPanic {
            message: "task failed".to_owned(),
            cancelled,
        })
    }

    /// The readback after a failed renewal runs out of the authority the node
    /// has left. A store that never answers it must hand the core a definite
    /// failure while that authority remains, so the core retries instead of
    /// waiting on the read until the fence.
    #[tokio::test]
    async fn a_renewal_readback_on_a_stalled_store_ends_within_the_authority() {
        use crate::actor::{MemoryOwnership, Ownership};
        use crate::ownership_store::now_ms;
        use celld_logic::{Event, Failure};
        use std::collections::BTreeMap;
        use std::sync::Arc;
        use tokio::sync::Mutex;

        crate::asyncrt::install_test_host_runtime();
        let memory = Arc::new(Mutex::new(MemoryOwnership {
            node: "n".to_owned(),
            owners: BTreeMap::new(),
            leases: BTreeMap::new(),
            next_etag: 1,
        }));
        let ownership = Ownership::Memory(memory.clone());
        // The held lock is the store that does not answer.
        let _stalled = memory.lock().await;
        let mut out = super::StepOutput::default();
        out.lease(
            super::LeaseRequest::ReadSelf {
                op: 7,
                node: "n".to_owned(),
                authority_expires_ms: Some(now_ms() + 1_000),
            },
            &ownership,
        );
        let Some(super::EffectJob::Lease(read)) = out.effects.pop() else {
            panic!("the readback is a lease effect");
        };
        let completed = crate::asyncrt::timeout(std::time::Duration::from_secs(5), read)
            .await
            .expect("the readback ends while authority remains");
        assert!(matches!(
            completed.event,
            Event::SelfNodeLeaseRead {
                op: 7,
                result: Err(Failure::Definite),
                ..
            }
        ));
    }

    #[test]
    fn a_conflict_waits_only_while_the_authority_covers_the_retry() {
        assert_eq!(super::conflict_wait_ms(9_000), 25);
        assert_eq!(super::conflict_wait_ms(550), 25);
        assert_eq!(super::conflict_wait_ms(549), 0);
        assert_eq!(super::conflict_wait_ms(20), 0);
        assert_eq!(super::conflict_wait_ms(0), 0);
    }

    #[test]
    fn a_completed_effect_is_returned() {
        assert_eq!(
            join_effect(async { Ok::<_, TaskPanic>(7_u8) }).now_or_never(),
            Some(7)
        );
    }

    #[test]
    fn a_cancelled_effect_never_completes_and_does_not_panic_the_core() {
        assert!(join_effect(async { failed(true) }).now_or_never().is_none());
    }

    #[test]
    fn a_cancelled_detached_inner_task_leaves_the_wrapper_pending() {
        // `spawn_detached` wraps its inner task in `join_effect`: the wrapper is
        // what the core polls, so it must stay pending, not panic.
        let inner = async { failed(true) };
        let wrapper = join_effect(inner);
        assert!(wrapper.now_or_never().is_none());
    }

    #[test]
    #[should_panic(expected = "actor effect task panicked")]
    fn a_panicked_effect_still_panics_the_core() {
        let _ = join_effect(async { failed(false) }).now_or_never();
    }
}
