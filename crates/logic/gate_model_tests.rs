//! Every interleaving of the code of three events that resumes while two of them
//! open and end transactions, over the decision core the shell runs.

use std::collections::{BTreeMap, BTreeSet};

use crate::explorer::{explore, Limits, Model, Step, Violation};
use crate::gate::{Place, Resume, TransactionHold, TransactionId};

type Op = u8;

/// What the shell can get wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
    None,
    /// A resumed event is delivered without asking.
    ResumesThrough,
    /// The other work of the event that opened the transaction writes into it.
    OwnWorkJoins,
    /// The end of a transaction wakes nobody.
    EndWakesNobody,
    /// The end of a transaction wakes every place, and each is delivered.
    EndAdmitsAll,
    /// An event that is ended keeps its place.
    CancelKeepsPlace,
    /// Opening a transaction does not wake what belongs to it.
    OpenWakesNobody,
}

#[derive(Clone, Debug, Default)]
struct World {
    hold: TransactionHold,
    /// The transaction that is open, as the shell knows it.
    open: Option<TransactionId>,
    opened: BTreeSet<TransactionId>,
    cancelled: u8,
    /// Operations that still run.
    running: BTreeSet<Op>,
    /// Finished operations by the place they wait at.
    parked: BTreeMap<Place, Op>,
    woken: BTreeSet<Place>,
    /// The order in which operations finished, less those that were ended.
    finished: Vec<Op>,
    delivered: Vec<Op>,
    broken: Vec<&'static str>,
}

#[derive(Clone, Debug)]
enum Action {
    Open(TransactionId),
    End,
    Finish(Op),
    /// A driver whose operation was woken takes its turn.
    Turn(Place),
    /// The event of a waiting operation is ended.
    Cancel(Place),
}

struct Resumes(Mutant);

/// The operations of three events, and the transaction that each resumes the code
/// of. Events 1 and 3 open one, which has the number of its event, and event 1
/// has other work beside it.
const OPS: [(Op, u64, Option<TransactionId>); 4] =
    [(0, 1, Some(1)), (1, 1, None), (2, 2, None), (3, 3, Some(3))];

fn event(op: Op) -> u64 {
    OPS[op as usize].1
}

fn transaction(op: Op) -> Option<TransactionId> {
    OPS[op as usize].2
}

impl Resumes {
    fn take(&self, world: &mut World, op: Op, place: Option<Place>) {
        let resume = match self.0 {
            Mutant::ResumesThrough => Resume::Now,
            Mutant::OwnWorkJoins if world.open == Some(event(op)) => Resume::Now,
            _ => world.hold.resume(transaction(op), place),
        };
        match resume {
            Resume::Wait(at) => {
                world.woken.remove(&at);
                world.parked.insert(at, op);
            }
            Resume::Now => self.deliver(world, op, place),
        }
    }

    fn deliver(&self, world: &mut World, op: Op, place: Option<Place>) {
        if world.open.is_some() && world.open != transaction(op) {
            world.broken.push("resumed_inside_a_transaction");
        }
        if world.delivered.contains(&op) {
            world.broken.push("delivered_twice");
        }
        // What belongs to the open transaction goes ahead of what waits.
        if world.open.is_none() {
            let ahead = world.finished.iter().take_while(|other| **other != op);
            if ahead.clone().any(|other| !world.delivered.contains(other)) {
                world.broken.push("resumed_out_of_order");
            }
        }
        world.delivered.push(op);
        if let Some(place) = place {
            world.parked.remove(&place);
            world.woken.remove(&place);
            let next = world.hold.leave(place);
            world.woken.extend(next);
        }
    }
}

impl Model for Resumes {
    type World = World;
    type Action = Action;

    fn init(&self) -> World {
        World {
            running: OPS.iter().map(|(op, ..)| *op).collect(),
            ..World::default()
        }
    }

    fn actions(&self, world: &World) -> Vec<Action> {
        let mut actions = Vec::new();
        if world.open.is_some() {
            // The first waits for its own operation before it ends.
            if world.open != Some(1) || (world.delivered.contains(&0)) {
                actions.push(Action::End);
            }
        } else {
            let left = [1, 3].into_iter().filter(|id| !world.opened.contains(id));
            actions.extend(left.map(Action::Open));
        }
        actions.extend(world.running.iter().map(|op| Action::Finish(*op)));
        actions.extend(world.woken.iter().map(|place| Action::Turn(*place)));
        if world.cancelled == 0 {
            actions.extend(world.parked.keys().map(|place| Action::Cancel(*place)));
        }
        actions
    }

    fn apply(&self, world: &World, action: &Action) -> Step<World> {
        let mut world = world.clone();
        let mut labels = Vec::new();
        match action {
            Action::Open(id) => {
                world.open = Some(*id);
                world.opened.insert(*id);
                let woken = world.hold.open(*id);
                if !woken.is_empty() {
                    labels.push("woken_by_its_own_transaction");
                }
                if self.0 != Mutant::OpenWakesNobody {
                    world.woken.extend(woken);
                }
            }
            Action::End => {
                world.open = None;
                let next = world.hold.end();
                match self.0 {
                    Mutant::EndWakesNobody => {}
                    Mutant::EndAdmitsAll => {
                        // Drivers race, so the last to park can go first.
                        for (place, op) in world.parked.clone().into_iter().rev() {
                            self.deliver(&mut world, op, Some(place));
                        }
                    }
                    _ => world.woken.extend(next),
                }
            }
            Action::Finish(op) => {
                world.running.remove(op);
                world.finished.push(*op);
                self.take(&mut world, *op, None);
                if !world.delivered.contains(op) {
                    labels.push("waited");
                }
            }
            Action::Turn(place) => {
                let op = world.parked[place];
                self.take(&mut world, op, Some(*place));
                if world.parked.contains_key(place) {
                    labels.push("waited_again");
                }
            }
            Action::Cancel(place) => {
                let op = world.parked.remove(place).expect("parked");
                world.cancelled += 1;
                world.finished.retain(|other| *other != op);
                world.woken.remove(place);
                if self.0 != Mutant::CancelKeepsPlace {
                    let next = world.hold.leave(*place);
                    world.woken.extend(next);
                }
                labels.push("ended_while_it_waited");
            }
        }
        Step { world, labels }
    }

    fn check(&self, world: &World) -> Vec<Violation> {
        let mut found: Vec<_> = world
            .broken
            .iter()
            .map(|name| Violation::new(name, format!("{world:?}")))
            .collect();
        // Someone who may resume is awake, or it waits for ever.
        let stalled = world.parked.iter().any(|(place, op)| {
            let may = match world.open {
                Some(_) => world.open == transaction(*op),
                None => world.parked.keys().next() == Some(place),
            };
            may && !world.woken.contains(place)
        });
        if stalled {
            found.push(Violation::new("asleep_though_free", format!("{world:?}")));
        }
        found
    }
}

fn run(mutant: Mutant) -> crate::explorer::Report {
    explore(
        &Resumes(mutant),
        Limits {
            max_states: 2_000_000,
            max_depth: 40,
            stop_at_first: mutant != Mutant::None,
            expected: &[],
        },
    )
}

#[test]
fn a_resumed_event_waits_in_order_and_is_delivered_once() {
    let report = run(Mutant::None);
    report.print_violations();
    assert!(
        report.passed() && report.complete(),
        "{}",
        report.summary("resumes")
    );
    for label in [
        "waited",
        "waited_again",
        "woken_by_its_own_transaction",
        "ended_while_it_waited",
    ] {
        assert!(report.labels.contains_key(label), "never reached: {label}");
    }
}

#[test]
fn each_mutant_breaks_an_invariant() {
    for (mutant, invariant) in [
        (Mutant::ResumesThrough, "resumed_inside_a_transaction"),
        (Mutant::OwnWorkJoins, "resumed_inside_a_transaction"),
        (Mutant::EndWakesNobody, "asleep_though_free"),
        (Mutant::EndAdmitsAll, "resumed_out_of_order"),
        (Mutant::CancelKeepsPlace, "asleep_though_free"),
        (Mutant::OpenWakesNobody, "asleep_though_free"),
    ] {
        let report = run(mutant);
        assert!(
            report.violations.contains_key(invariant),
            "{mutant:?} kept {invariant}: {}",
            report.summary("mutant")
        );
    }
}
