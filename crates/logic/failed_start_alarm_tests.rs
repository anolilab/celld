// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A restore arms the cell's in-process alarm timer before the runtime starts.
//! When that start fails, an overdue alarm must not reactivate the cell on
//! every timer fire without any application traffic.

use crate::*;

const NOW_MS: u64 = 1_000_000;
const CELL: &str = "c";
const BACKOFF_MS: u64 = 60_000;

struct Run {
    state: State,
    /// Every cell alarm timer the core scheduled, in order, with its due time.
    timers: Vec<(Timer, u64)>,
    /// The shell's monotonic clock, carried by the effect-completion events.
    clock: u64,
}

impl Run {
    fn new() -> Self {
        let config = Config {
            require_node_lease: false,
            ..crate::test_support::config()
        };
        Self {
            state: State::new("node", config),
            timers: Vec::new(),
            clock: NOW_MS,
        }
    }

    /// Feed `event` and answer the ownership effects until a restore or a
    /// runtime start is left for the test, which it returns.
    fn feed(&mut self, event: Event) -> Vec<Effect> {
        let mut pending = on_event(&mut self.state, event);
        let mut held = Vec::new();
        while !pending.is_empty() {
            let mut next = Vec::new();
            for effect in pending {
                let reply = match &effect {
                    Effect::ReadOwner { op, .. } => Some(Event::OwnerRead {
                        op: *op,
                        now_ms: NOW_MS,
                        result: Ok(None),
                    }),
                    Effect::CasOwner { op, .. } => Some(Event::OwnerCasCompleted {
                        op: *op,
                        result: Ok(CasOutcome::Applied),
                    }),
                    _ => None,
                };
                if let Effect::ScheduleTimer {
                    timer: timer @ Timer::CellAlarm { .. },
                    at_mono_ms,
                } = &effect
                {
                    self.timers.push((timer.clone(), *at_mono_ms));
                }
                match reply {
                    Some(reply) => next.extend(on_event(&mut self.state, reply)),
                    None => held.push(effect),
                }
            }
            pending = next;
        }
        held
    }

    /// Request the cell and complete its restore with an overdue alarm.
    /// Returns the effects the restore's completion produced, which hold the
    /// runtime start.
    fn restore_with_overdue_alarm(&mut self, covered: bool) -> Vec<Effect> {
        let held = self.feed(Event::RequestAt {
            request: 1,
            cell: CELL.into(),
            now_mono_ms: NOW_MS,
        });
        let op = held
            .iter()
            .find_map(|effect| match effect {
                Effect::Restore { op, .. } => Some(*op),
                _ => None,
            })
            .expect("a restore");
        self.feed(Event::RestoreCompleted {
            now_mono_ms: self.clock,
            op,
            result: Ok(RestoreOutcome {
                restored: true,
                alarm: Some(RestoredAlarm {
                    at_ms: NOW_MS as i64 - 1_000,
                    covered,
                }),
            }),
        })
    }

    /// Fail the start and leave the stop it causes unanswered. The stop is an
    /// effect the shell completes later, so it can outlast the re-arm.
    fn fail_start_leaving_the_stop(&mut self, held: &[Effect]) -> Vec<Effect> {
        let op = held
            .iter()
            .find_map(|effect| match effect {
                Effect::StartRuntime { op, .. } => Some(*op),
                _ => None,
            })
            .expect("a runtime start");
        self.feed(Event::RuntimeStarted {
            now_mono_ms: self.clock,
            op,
            isolate: None,
            generation: 0,
            result: Err(Failure::Definite),
        })
    }

    /// The stop a failed start asked for.
    fn start_failed_stop(effects: &[Effect]) -> OpId {
        effects
            .iter()
            .find_map(|effect| match effect {
                Effect::StopRuntime {
                    op,
                    cause: StopCause::StartFailed { .. },
                    ..
                } => Some(*op),
                _ => None,
            })
            .expect("a failed start stops the runtime")
    }

    /// Fail the start and complete its stop, which parks the cell dormant.
    fn fail_start(&mut self, held: &[Effect]) -> Vec<Effect> {
        let mut effects = self.fail_start_leaving_the_stop(held);
        let stop = Self::start_failed_stop(&effects);
        effects.extend(self.feed(Event::RuntimeStopped { op: stop }));
        effects
    }

    fn fire(&mut self, timer: Timer) -> Vec<Effect> {
        self.feed(Event::TimerFired {
            timer,
            now_ms: NOW_MS,
            now_mono_ms: NOW_MS,
        })
    }
}

fn reactivates(effects: &[Effect]) -> bool {
    effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::ReadOwner { .. } | Effect::Restore { .. } | Effect::StartRuntime { .. }
        )
    })
}

fn request_failed(effects: &[Effect]) -> bool {
    effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Err(RequestError::RuntimeFailed),
            }
        )
    })
}

/// A covered alarm stays discoverable through its wake entry, so the failed
/// start drops the arming the restore seeded: the overdue timer used to find
/// the cell dormant, reactivate it, fail the start again, and repeat.
#[test]
fn a_failed_start_disarms_a_covered_restored_alarm() {
    let mut run = Run::new();
    let held = run.restore_with_overdue_alarm(true);
    assert!(
        held.iter()
            .any(|effect| matches!(effect, Effect::StartRuntime { .. })),
        "a restored cell must start: {held:?}"
    );
    let effects = run.fail_start(&held);
    assert!(request_failed(&effects), "{effects:?}");

    let (timer, _) = run
        .timers
        .first()
        .cloned()
        .expect("the restore armed a timer");
    let effects = run.fire(timer);
    assert!(
        !reactivates(&effects),
        "a failed start must not reactivate on its restored alarm: {effects:?}"
    );
}

/// No wake entry exists for an uncovered alarm, so dropping it would leave it
/// undelivered until traffic arrives. It is re-armed one scan pace out: the
/// restore's immediate timer is retired, and each failure waits one backoff
/// instead of looping.
#[test]
fn a_failed_start_rearms_an_uncovered_restored_alarm_at_scan_pace() {
    let mut run = Run::new();
    let held = run.restore_with_overdue_alarm(false);
    let effects = run.fail_start(&held);
    assert!(request_failed(&effects), "{effects:?}");

    assert_eq!(run.timers.len(), 2, "one re-arm: {:?}", run.timers);
    assert_eq!(run.timers[1].1, NOW_MS + BACKOFF_MS);

    let effects = run.fire(run.timers[0].0.clone());
    assert!(
        !reactivates(&effects),
        "the retired immediate timer must not reactivate: {effects:?}"
    );
    let effects = run.fire(run.timers[1].0.clone());
    assert!(
        reactivates(&effects),
        "the re-armed timer must reactivate the cell: {effects:?}"
    );
}

/// The retry of a restored alarm can fail in the restore itself, before any
/// runtime start. The alarm then stays armed at the immediate timer the wake
/// pushed (100 ms out), so the cell loops through restores at that pace for as
/// long as the bucket fails. It waits the same backoff as after a failed start.
#[test]
fn a_failed_restore_of_a_woken_alarm_waits_the_backoff_of_a_failed_start() {
    let mut run = Run::new();
    let held = run.restore_with_overdue_alarm(false);
    run.fail_start(&held);
    assert_eq!(run.timers.len(), 2, "the failed start re-armed it");

    // The backoff passes and the re-armed timer wakes the cell.
    run.clock = NOW_MS + 61_000;
    let woken = run.fire(run.timers[1].0.clone());
    let op = woken
        .iter()
        .find_map(|effect| match effect {
            Effect::Restore { op, .. } => Some(*op),
            _ => None,
        })
        .expect("the timer wakes the cell with a restore");
    let immediate = run.timers.last().cloned().expect("the wake's own timer");

    // The restore fails: the bucket is down.
    run.feed(Event::RestoreCompleted {
        now_mono_ms: run.clock,
        op,
        result: Err(Failure::Definite),
    });

    let (_, due) = run.timers.last().cloned().expect("a timer");
    assert!(
        due >= run.clock + BACKOFF_MS,
        "the retry waits a backoff after the failed restore: {due}"
    );
    let effects = run.fire(immediate.0);
    assert!(
        !reactivates(&effects),
        "the immediate timer of the wake must not restore again: {effects:?}"
    );
    let effects = run.fire(run.timers.last().unwrap().0.clone());
    assert!(
        reactivates(&effects),
        "the backed-off timer wakes the cell again: {effects:?}"
    );
}

/// A covered alarm of a dormant cell whose wake fails in the restore is dropped
/// from the process, as after a failed start: the immediate timer of the wake
/// does not restore again, and the wake entry still reaches the cell through a
/// hint.
#[test]
fn a_failed_restore_of_a_woken_covered_alarm_leaves_it_to_the_wake_scan() {
    let mut run = Run::new();
    let held = run.restore_with_overdue_alarm(true);
    run.fail_start(&held);
    // The cell is dormant with an overdue covered alarm armed in the process,
    // as after an eviction.
    const GENERATION: u64 = 9_999;
    run.state.cells.get_mut(CELL).expect("the cell").alarm = Some(AlarmState::Armed {
        at_ms: NOW_MS as i64 - 1_000,
        generation: GENERATION,
        covered: true,
    });
    let timer = Timer::CellAlarm {
        cell: CELL.into(),
        generation: GENERATION,
    };

    let woken = run.fire(timer.clone());
    let op = woken
        .iter()
        .find_map(|effect| match effect {
            Effect::Restore { op, .. } => Some(*op),
            _ => None,
        })
        .expect("the timer wakes the cell with a restore");
    run.feed(Event::RestoreCompleted {
        now_mono_ms: run.clock,
        op,
        result: Err(Failure::Definite),
    });

    let effects = run.fire(timer);
    assert!(
        !reactivates(&effects),
        "the immediate timer of the wake must not restore again: {effects:?}"
    );
    let held = run.feed(Event::WakeHint {
        cell: CELL.into(),
        entry_ms: NOW_MS as i64 - 1_000,
        scope: WakeHintScope::Owned,
    });
    assert!(
        held.iter()
            .any(|effect| matches!(effect, Effect::Restore { .. })),
        "the wake entry still reaches the cell: {held:?}"
    );
}

/// The production loop starts from a wake hint, not from a request. After a
/// covered alarm is disarmed by a failed start, its wake entry still reaches
/// the cell: a later hint reactivates it, and a second failed start stays as
/// quiet as the first.
#[test]
fn a_wake_hint_still_reaches_a_cell_whose_covered_alarm_was_disarmed() {
    let mut run = Run::new();
    let held = run.restore_with_overdue_alarm(true);
    let effects = run.fail_start(&held);
    assert!(request_failed(&effects), "{effects:?}");

    let held = run.feed(Event::WakeHint {
        cell: CELL.into(),
        entry_ms: NOW_MS as i64 - 1_000,
        scope: WakeHintScope::Owned,
    });
    let op = held
        .iter()
        .find_map(|effect| match effect {
            Effect::Restore { op, .. } => Some(*op),
            _ => None,
        })
        .expect("the hint reactivates the dormant cell");
    let held = run.feed(Event::RestoreCompleted {
        now_mono_ms: run.clock,
        op,
        result: Ok(RestoreOutcome {
            restored: true,
            alarm: Some(RestoredAlarm {
                at_ms: NOW_MS as i64 - 1_000,
                covered: true,
            }),
        }),
    });
    run.fail_start(&held);
    let (timer, _) = run.timers.last().cloned().expect("a timer");
    let effects = run.fire(timer);
    assert!(
        !reactivates(&effects),
        "a second failed start must stay quiet: {effects:?}"
    );
}

/// The retry counts from when the start failed, not from the last event the
/// core saw before the restore began. A restore and a start that take time
/// carry their own clock, and the re-armed timer waits a full backoff after it.
#[test]
fn a_retry_waits_a_full_backoff_after_the_failed_start() {
    let mut run = Run::new();
    run.clock = NOW_MS + 5_000;
    let held = run.restore_with_overdue_alarm(false);
    run.clock = NOW_MS + 12_000;
    let effects = run.fail_start(&held);
    assert!(request_failed(&effects), "{effects:?}");

    let (_, due) = run.timers.last().cloned().expect("a re-armed timer");
    assert!(
        due >= NOW_MS + 12_000 + BACKOFF_MS,
        "the retry fires no sooner than {BACKOFF_MS} ms after the failure: {due}"
    );
}

/// The stop that closes the database is still running when the re-armed timer
/// can fire. The alarm must survive that:
/// the timer finds the cell stopping, tries again shortly, and reactivates the
/// cell once the stop has parked it.
#[test]
fn an_uncovered_alarm_outlives_a_stop_that_is_still_running() {
    let mut run = Run::new();
    let held = run.restore_with_overdue_alarm(false);
    let effects = run.fail_start_leaving_the_stop(&held);
    let stop = Run::start_failed_stop(&effects);
    let rearmed = run.timers[1].0.clone();

    run.clock = NOW_MS + BACKOFF_MS;
    let timers = run.timers.len();
    let during = run.fire(rearmed);
    assert!(
        !reactivates(&during),
        "a cell that is still stopping was reactivated: {during:?}"
    );
    assert_eq!(run.timers.len(), timers + 1, "the timer tries again");
    let (retry, _) = run.timers.last().cloned().expect("the retry");

    run.feed(Event::RuntimeStopped { op: stop });
    let after = run.fire(retry);
    assert!(
        reactivates(&after),
        "the alarm was lost while the stop was running: {after:?}"
    );
}

/// A cron cell whose class the deployment removed can never start, so the
/// alarm its failed start re-arms at the backoff would wake it again and again.
/// Once the shell confirms the class is gone, the armed alarm is dropped.
#[test]
fn a_removed_cron_class_drops_the_alarm_a_failed_start_rearmed() {
    let mut run = Run::new();
    let held = run.restore_with_overdue_alarm(false);
    run.fail_start(&held);
    assert_eq!(run.timers.len(), 2, "the failed start re-armed it");

    run.feed(Event::RetireRemovedCron { cell: CELL.into() });

    let effects = run.fire(run.timers[1].0.clone());
    assert!(
        !reactivates(&effects),
        "a retired cron cell must not be woken again: {effects:?}"
    );
}

/// Only a confirmed removal drops the alarm: the same events without it leave
/// the re-armed timer waking the cell.
#[test]
fn without_the_retirement_the_rearmed_alarm_wakes_the_cell() {
    let mut run = Run::new();
    let held = run.restore_with_overdue_alarm(false);
    run.fail_start(&held);
    let effects = run.fire(run.timers[1].0.clone());
    assert!(reactivates(&effects), "{effects:?}");
}
