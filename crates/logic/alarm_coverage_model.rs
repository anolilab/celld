// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! The alarm of one cell, explored exhaustively against the real core.
//!
//! The core decides whether a cell may be evicted by whether its alarm is
//! covered: a durable wake entry in the bucket would wake it. A request can
//! arm a newer alarm while the handler of the fired one runs, and that newer
//! alarm has no wake entry until the flusher writes one. The model drives a
//! handler that fails, reports of newer alarms that are covered or not, a
//! later confirmation, and a waiting cell that makes the node shed. The
//! invariant is that a cell is never evicted while the newest alarm it holds
//! is one that no wake entry covers: nothing would wake it again.
//!
//! What is not modelled: the wake flusher itself (a confirmation stands for
//! it), alarm deadlines, and more than one cell holding an alarm.

use crate::explorer::{Model, Step, Violation};
use crate::*;

const NOW_MS: u64 = 1_000_000;
const CELL: &str = "a";

#[derive(Clone, Debug)]
pub(crate) struct World {
    state: State,
    /// The newest alarm timer the core asked for, not yet fired.
    timer: Option<Timer>,
    /// The handler that runs: its op and the epoch it was dispatched against.
    firing: Option<(OpId, Epoch)>,
    /// The newest alarm any report named, and whether a wake entry covers it.
    /// This is the truth the cell's own flag must not outrun.
    newest: Option<(wake::AlarmSnapshot, bool)>,
    sequence: u64,
    next_request: RequestId,
    observes: u8,
    fires: u8,
    sheds: u8,
}

#[derive(Clone, Debug)]
pub(crate) enum Action {
    /// A request armed a newer alarm while the handler ran.
    Observe { covered: bool },
    /// The flusher wrote a wake entry for the newest alarm.
    Confirm,
    /// The alarm timer fired.
    Fire,
    /// The handler failed.
    Fail,
    /// A cell waits for the only slot, so the node sheds.
    Shed,
}

pub(crate) struct Alarm;

fn core_config() -> Config {
    Config {
        max_resident: 1,
        max_activations: 2,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        require_node_lease: false,
        ..crate::test_support::config()
    }
}

impl Alarm {
    /// Feed `event` and answer the activation effects it causes, keeping the
    /// alarm timer and the handler that the core asked for.
    fn feed(world: &mut World, event: Event) {
        let mut pending = on_event(&mut world.state, event);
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
                    Effect::Restore { op, .. } => Some(Event::RestoreCompleted {
                        now_mono_ms: NOW_MS,
                        op: *op,
                        result: Ok(RestoreOutcome {
                            restored: false,
                            alarm: None,
                        }),
                    }),
                    Effect::StartRuntime { op, .. } => Some(Event::RuntimeStarted {
                        now_mono_ms: NOW_MS,
                        op: *op,
                        isolate: None,
                        generation: 0,
                        result: Ok(()),
                    }),
                    Effect::Publish { op, .. } => Some(Event::Published {
                        op: *op,
                        result: Ok(()),
                    }),
                    Effect::ScheduleTimer {
                        timer: timer @ Timer::CellAlarm { cell, .. },
                        ..
                    } if cell == CELL => {
                        world.timer = Some(timer.clone());
                        None
                    }
                    Effect::FireAlarm { op, epoch, .. } => {
                        world.firing = Some((*op, *epoch));
                        None
                    }
                    _ => None,
                };
                if let Some(reply) = reply {
                    next.extend(on_event(&mut world.state, reply));
                }
            }
            pending = next;
        }
    }

    fn observed(world: &mut World, snapshot: wake::AlarmSnapshot, covered: bool) {
        world.newest = Some((snapshot, covered));
        Self::feed(
            world,
            Event::AlarmObserved {
                cell: CELL.into(),
                alarm: snapshot,
                covered,
                now_ms: NOW_MS,
                now_mono_ms: NOW_MS,
            },
        );
    }
}

impl Model for Alarm {
    type World = World;
    type Action = Action;

    fn init(&self) -> World {
        let mut world = World {
            state: State::new("node", core_config()),
            timer: None,
            firing: None,
            newest: None,
            sequence: 0,
            next_request: 2,
            observes: 2,
            fires: 2,
            sheds: 1,
        };
        Self::feed(
            &mut world,
            Event::RequestAt {
                request: 1,
                cell: CELL.into(),
                now_mono_ms: NOW_MS,
            },
        );
        // The cell holds an alarm that is due, covered by a wake entry.
        Self::observed(
            &mut world,
            wake::AlarmSnapshot::without_wake(Some(NOW_MS as i64 - 1)),
            true,
        );
        Self::feed(&mut world, Event::ActivityFinished { request: 1 });
        world
    }

    fn actions(&self, world: &World) -> Vec<Action> {
        let mut actions = Vec::new();
        if world.firing.is_some() && world.observes > 0 {
            actions.push(Action::Observe { covered: false });
            actions.push(Action::Observe { covered: true });
        }
        if world.newest.is_some_and(|(_, covered)| !covered) && world.observes > 0 {
            actions.push(Action::Confirm);
        }
        if world.firing.is_none() && world.timer.is_some() && world.fires > 0 {
            actions.push(Action::Fire);
        }
        if world.firing.is_some() {
            actions.push(Action::Fail);
        }
        if world.sheds > 0 {
            actions.push(Action::Shed);
        }
        actions
    }

    fn apply(&self, world: &World, action: &Action) -> Step<World> {
        let mut world = world.clone();
        let mut labels = Vec::new();
        match action {
            Action::Observe { covered } => {
                let (_, epoch) = world.firing.expect("a handler runs");
                world.observes -= 1;
                world.sequence += 1;
                let snapshot = wake::AlarmSnapshot::committed(
                    Some(NOW_MS as i64 + 7_200_000 + world.sequence as i64),
                    wake::AlarmSource {
                        id: wake::PublicationId {
                            epoch,
                            sequence: world.sequence,
                        },
                        position: world.sequence,
                    },
                );
                Self::observed(&mut world, snapshot, *covered);
                labels.push(if *covered {
                    "newer_alarm_covered"
                } else {
                    "newer_alarm_uncovered"
                });
            }
            Action::Confirm => {
                let (snapshot, _) = world.newest.expect("an alarm was reported");
                world.observes -= 1;
                Self::observed(&mut world, snapshot, true);
                labels.push("confirmed");
            }
            Action::Fire => {
                let timer = world.timer.take().expect("an alarm timer");
                world.fires -= 1;
                Self::feed(
                    &mut world,
                    Event::TimerFired {
                        timer,
                        now_ms: NOW_MS,
                        now_mono_ms: NOW_MS,
                    },
                );
                labels.push("fired");
            }
            Action::Fail => {
                let (op, epoch) = world.firing.take().expect("a handler runs");
                Self::feed(
                    &mut world,
                    Event::AlarmFinished {
                        op,
                        cell: CELL.into(),
                        epoch,
                        now_ms: NOW_MS,
                        now_mono_ms: NOW_MS,
                        result: Err(Failure::Definite),
                    },
                );
                labels.push("handler_failed");
            }
            Action::Shed => {
                world.sheds -= 1;
                let request = world.next_request;
                world.next_request += 1;
                Self::feed(
                    &mut world,
                    Event::RequestAt {
                        request,
                        cell: "b".into(),
                        now_mono_ms: NOW_MS,
                    },
                );
                labels.push("shed");
            }
        }
        Step { world, labels }
    }

    fn check(&self, world: &World) -> Vec<Violation> {
        let mut found = Vec::new();
        if let Err(error) = world.state.validate() {
            found.push(Violation::new("state_invariant", error));
        }
        let evicting = matches!(
            world.state.phase(CELL),
            Some(Phase::EnsuringDurability { .. })
                | Some(Phase::Cleaning {
                    cause: StopCause::Evict { .. },
                    ..
                })
        );
        if evicting && world.newest.is_some_and(|(_, covered)| !covered) {
            found.push(Violation::new(
                "evicted_with_uncovered_alarm",
                "the cell is leaving with a newest alarm no wake entry covers",
            ));
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::explorer::{explore, Limits};

    #[test]
    fn a_cell_is_never_evicted_while_its_newest_alarm_is_uncovered() {
        let report = explore(
            &Alarm,
            Limits {
                max_states: 200_000,
                max_depth: 40,
                stop_at_first: false,
                expected: &[],
            },
        );
        eprintln!("{}", report.summary("alarm coverage"));
        report.print_violations();
        report.print_labels();
        assert!(report.passed());
        assert!(report.complete(), "the run hit a bound");
        for label in [
            "handler_failed",
            "newer_alarm_uncovered",
            "confirmed",
            "shed",
        ] {
            assert!(
                report.labels.contains_key(label),
                "the adversary never reached {label}"
            );
        }
    }
}
