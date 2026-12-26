// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A runtime start that fails leaves the database its restore opened, and
//! nothing but a stop closes it. After a restore or a resume the application
//! never ran at that epoch, so the stop discards the database instead of
//! proving it: the file may be the reason the start failed, and uploading it
//! would publish a damaged image as the newest copy. After a generation swap
//! the application did run, so the stop proves the database, within a
//! deadline.

use crate::scripted::Shell;
use crate::*;

fn failing_start_of_a() -> Shell {
    let mut shell = Shell::new(crate::test_support::config());
    shell.failing_starts.insert("a".into());
    shell
}

/// The stop a failed start asked for, and whether it is bounded.
fn start_failed_stop(shell: &mut Shell, after_swap: bool) -> Option<(OpId, bool)> {
    shell.take(|effect| match effect {
        Effect::StopRuntime {
            op,
            cell,
            cause: StopCause::StartFailed { after_swap: swap },
            bounded,
            ..
        } if cell == "a" && *swap == after_swap => Some((*op, *bounded)),
        _ => None,
    })
}

#[test]
fn a_failed_start_after_a_restore_stops_without_proving_the_database() {
    let mut shell = failing_start_of_a();

    shell.request("a");

    let (_, bounded) = start_failed_stop(&mut shell, false).unwrap_or_else(|| {
        panic!(
            "the cell parked with its database open, or proved it: {:?}",
            shell.inbox
        )
    });
    assert!(!bounded, "a discard has no proof to give up on");
}

#[test]
fn a_failed_start_parks_the_cell_only_once_the_stop_is_done() {
    let mut shell = failing_start_of_a();
    shell.request("a");
    let (op, _) = start_failed_stop(&mut shell, false).expect("a stop");
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Cleaning { .. })
    ));

    shell.send(Event::RuntimeStopped { op });

    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Dormant { .. })
    ));
}

#[test]
fn a_cell_that_failed_to_start_runs_again_once_the_application_loads() {
    let mut shell = failing_start_of_a();
    shell.request("a");
    let (op, _) = start_failed_stop(&mut shell, false).expect("a stop");
    shell.send(Event::RuntimeStopped { op });
    shell.failing_starts.clear();

    shell.request("a");

    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
}

fn released(shell: &Shell) -> bool {
    shell
        .inbox
        .iter()
        .any(|effect| matches!(effect, Effect::ReleaseOwner { cell, .. } if cell == "a"))
}

/// A resident cell that the swap's restart fails to start again.
fn after_a_swap_whose_restart_fails() -> Shell {
    let mut shell = Shell::new(crate::test_support::config());
    let request = shell.request("a");
    shell.finish(request);
    shell.failing_starts.insert("a".into());
    let now_mono_ms = shell.now;
    shell.send(Event::RuntimeBroken {
        cell: "a".into(),
        now_mono_ms,
        backoff: true,
    });
    let stop = shell.expect("the swap's stop", |effect| match effect {
        Effect::StopRuntime {
            op,
            cause: StopCause::Swap,
            ..
        } => Some(*op),
        _ => None,
    });
    shell.send(Event::RuntimeStopped { op: stop });
    shell.settle();
    shell
}

#[test]
fn a_failed_swap_restart_proves_its_database_within_a_deadline() {
    let mut shell = after_a_swap_whose_restart_fails();

    let (_, bounded) = start_failed_stop(&mut shell, true)
        .unwrap_or_else(|| panic!("no proving stop: {:?}", shell.inbox));

    // The application ran at this epoch, so its last writes may be unproven.
    // The proof is retried until the deadline, not for ever.
    assert!(bounded, "a proof that cannot be taken must be given up");
    assert_eq!(shell.state.swapping(), 0, "the swap ended with the failure");
}

#[test]
fn a_swap_restart_whose_proof_gives_up_goes_on_as_a_discard_and_keeps_its_record() {
    let mut shell = after_a_swap_whose_restart_fails();
    let (op, _) = start_failed_stop(&mut shell, true).expect("a proving stop");

    shell.send(Event::RuntimeStopFailed { op });

    // The database is not left open for its background capture to publish:
    // the stop goes on without a proof, and cannot give up again.
    let (discard, bounded) = start_failed_stop(&mut shell, false)
        .unwrap_or_else(|| panic!("the stop did not go on: {:?}", shell.inbox));
    assert!(!bounded, "a discard has no proof to give up on");
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Cleaning { .. })
    ));
    shell.send(Event::RuntimeStopped { op: discard });
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Dormant { .. })
    ));
    // What the open database held beyond the bucket is not in this node's
    // hands any more, so no peer may be given the cell before it is folded.
    shell.send(Event::Rebalance { cells: 4 });
    assert!(!released(&shell), "the record left a node holding a tail");
    // And the cell serves again once the application loads.
    shell.failing_starts.clear();
    shell.request("a");
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
}

/// An eviction whose stop gave up restarts the cell on the database it kept.
/// That database holds what the failed final proof could not prove, so a
/// restart that fails stops as a swap does: with a proof, never a discard.
#[test]
fn an_eviction_that_gave_up_and_fails_its_restart_proves_its_database() {
    let mut shell = Shell::new(crate::test_support::config());
    let request = shell.request("a");
    shell.finish(request);
    shell.send(Event::Evict { cell: "a".into() });
    let proof = shell.expect("the eviction's proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurabilityChecked {
        op: proof,
        result: Ok(()),
    });
    let stop = shell.expect("the eviction's stop", |effect| match effect {
        Effect::StopRuntime {
            op,
            cause: StopCause::Evict { .. },
            ..
        } => Some(*op),
        _ => None,
    });
    shell.failing_starts.insert("a".into());

    shell.send(Event::RuntimeStopFailed { op: stop });
    shell.settle();

    assert!(
        start_failed_stop(&mut shell, true).is_some(),
        "an unproven database was discarded: {:?}",
        shell.inbox
    );
}

#[test]
fn a_swap_restart_whose_proof_completes_parks_the_cell_too() {
    let mut shell = after_a_swap_whose_restart_fails();
    let (op, _) = start_failed_stop(&mut shell, true).expect("a proving stop");

    shell.send(Event::RuntimeStopped { op });

    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Dormant { .. })
    ));
}
