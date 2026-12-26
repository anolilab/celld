// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! What the wait after a refusal of a cell's capture lets through, and when it
//! ends: the clock it starts at, the traffic it does not hold back, and the
//! ownership of the cell it follows.

use crate::scripted::Shell;
use crate::*;

fn refuse(shell: &mut Shell, cell: &str) {
    let epoch = match shell.state.phase(cell) {
        Some(Phase::Resident { epoch }) => *epoch,
        other => panic!("not resident: {other:?}"),
    };
    shell.send(Event::CaptureRefused {
        cell: cell.into(),
        epoch,
        now_mono_ms: shell.now,
    });
    let stop = shell.expect("the reset stop", |effect| match effect {
        Effect::StopRuntime {
            op,
            cause: StopCause::Reset,
            ..
        } => Some(*op),
        _ => None,
    });
    shell.send(Event::RuntimeStopped { op: stop });
}

/// How the request was answered, or the phase of the cell if it was not.
fn verdict(shell: &mut Shell, request: RequestId) -> String {
    shell
        .take(|effect| match effect {
            Effect::Complete {
                request: answered,
                result,
            } if *answered == request => Some(format!("{result:?}")),
            _ => None,
        })
        .unwrap_or_else(|| format!("pending, phase {:?}", shell.state.phase("a")))
}

/// A cell that was refused `times` in a row, each time restored after the longest
/// wait there is: the next wait is the longest, thirty seconds.
fn refused_times(times: u32) -> Shell {
    let mut shell = Shell::new(crate::test_support::config());
    let request = shell.request("a");
    shell.finish(request);
    for round in 0..times {
        refuse(&mut shell, "a");
        if round + 1 < times {
            shell.tick(30_001);
            let request = shell.request("a");
            shell.finish(request);
        }
    }
    shell
}

fn resident(shell: &Shell) -> bool {
    matches!(shell.state.phase("a"), Some(Phase::Resident { .. }))
}

/// The wait of a refusal starts when the refusal was made, not at the last event
/// that carried a clock: on an idle node that event is old, and the wait would
/// end early by as much.
#[test]
fn the_wait_starts_at_the_clock_the_refusal_carries() {
    let mut shell = Shell::new(crate::test_support::config());
    let request = shell.request("a");
    shell.finish(request);
    refuse(&mut shell, "a");
    shell.tick(10);
    let request = shell.request("a");
    shell.finish(request);
    // The node is idle: the last event that carried a clock is 900 ms old.
    shell.tick(900);
    refuse(&mut shell, "a");
    shell.tick(150);

    let request = shell.request("a");

    let verdict = verdict(&mut shell, request);
    assert!(
        verdict.contains("CaptureRefused"),
        "a wait of a second ended after 151 ms: {verdict}"
    );
}

/// The wake of an alarm, and a request that joins the activation it began, are
/// not held back by the wait: the wait is for the requests that would restore
/// the cell by themselves.
#[test]
fn an_alarm_wake_and_the_request_that_joins_it_are_not_held_back() {
    let mut shell = refused_times(6);
    let now_mono_ms = shell.tick(1);
    shell.send(Event::WakeHintAt {
        cell: "a".into(),
        entry_ms: 0,
        scope: WakeHintScope::Fleet,
        now_mono_ms,
    });
    assert!(
        !matches!(shell.state.phase("a"), Some(Phase::Inactive)),
        "{:?}",
        shell.state.phase("a")
    );

    let now_mono_ms = shell.tick(1);
    shell.send(Event::RequestAt {
        request: 900,
        cell: "a".into(),
        now_mono_ms,
    });
    shell.settle();

    assert!(resident(&shell));
    assert_eq!(verdict(&mut shell, 900), "Ok(Local)");
}

/// A request in the wait fails at once with the refusal, whatever route it
/// takes to the cell: an ownership handoff to this node, and a request that
/// comes while the node drains.
#[test]
fn a_handoff_and_a_request_in_a_drain_fail_at_once_in_the_wait() {
    let mut shell = refused_times(6);
    let now = shell.tick(1);
    shell.send(Event::HandoffRequestAt {
        request: 901,
        cell: "a".into(),
        now_ms: now,
        now_mono_ms: now,
    });
    assert!(verdict(&mut shell, 901).contains("CaptureRefused"));

    let mut shell = refused_times(6);
    shell.send(Event::ReleaseAll);
    let request = shell.request("a");
    assert!(verdict(&mut shell, request).contains("CaptureRefused"));
}

/// The wait is about this node's copy of the cell. A cell that was released to
/// the fleet may be owned by another node, and a request that comes here is
/// routed to it, not refused.
#[test]
fn a_cell_that_this_node_released_is_routed_to_its_owner_not_refused() {
    let mut shell = refused_times(5);
    shell.tick(30_001);
    let request = shell.request("a");
    shell.finish(request);
    let epoch = match shell.state.phase("a") {
        Some(Phase::Resident { epoch }) => *epoch,
        other => panic!("not resident: {other:?}"),
    };
    // An eviction proves the cell, the refusal arrives, the cell is stopped
    // and released to another node.
    shell.send(Event::Evict { cell: "a".into() });
    let proof = shell.expect("the proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::CaptureRefused {
        cell: "a".into(),
        epoch,
        now_mono_ms: shell.now,
    });
    shell.send(Event::DurabilityChecked {
        op: proof,
        result: Ok(()),
    });
    let stop = shell.expect("the stop", |effect| match effect {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::RuntimeStopped { op: stop });
    shell.send(Event::Rebalance { cells: 1 });
    let release = shell.expect("the release", |effect| match effect {
        Effect::ReleaseOwner { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::OwnerReleased {
        op: release,
        result: Ok(CasOutcome::Applied),
    });
    if let Some(Phase::Adopting { op, .. }) = shell.state.phase("a") {
        let op = *op;
        shell.send(Event::SuccessorAdopted {
            op,
            result: Err(Failure::Definite),
        });
    }
    let now_mono_ms = shell.tick(5_000);
    shell.inbox.clear();

    shell.send(Event::RequestAt {
        request: 902,
        cell: "a".into(),
        now_mono_ms,
    });

    assert!(
        shell
            .inbox
            .iter()
            .any(|effect| matches!(effect, Effect::ReadOwner { .. })),
        "the request was not routed: {}",
        verdict(&mut shell, 902)
    );
}

/// The count belongs to the ownership it was made under. A node that owns the
/// cell again after it released it, and whose log is damaged again, starts at a
/// first refusal: nothing waits, and the cell is restored by the next request.
#[test]
fn a_cell_that_this_node_owns_again_after_a_release_starts_its_count_anew() {
    let mut shell = refused_times(5);
    shell.tick(30_001);
    let request = shell.request("a");
    shell.finish(request);
    shell.send(Event::Evict { cell: "a".into() });
    shell.finish_eviction("a");
    shell.send(Event::Rebalance { cells: 1 });
    let release = shell.expect("the release", |effect| match effect {
        Effect::ReleaseOwner { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::OwnerReleased {
        op: release,
        result: Ok(CasOutcome::Applied),
    });
    if let Some(Phase::Adopting { op, .. }) = shell.state.phase("a") {
        let op = *op;
        shell.send(Event::SuccessorAdopted {
            op,
            result: Err(Failure::Definite),
        });
    }
    let request = shell.request("a");
    assert!(resident(&shell), "{}", verdict(&mut shell, request));
    shell.finish(request);

    refuse(&mut shell, "a");
    let request = shell.request("a");

    assert!(resident(&shell), "{}", verdict(&mut shell, request));
}

/// However long the refusals go on, the wait is bounded: the cell is restored
/// again after thirty seconds, every time.
#[test]
fn a_cell_is_never_stuck() {
    let mut shell = refused_times(40);
    shell.tick(30_001);

    let request = shell.request("a");

    assert!(resident(&shell), "{}", verdict(&mut shell, request));
}
