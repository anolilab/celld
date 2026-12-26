// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A capture of a cell was refused because its log no longer continues the
//! captured position. Whatever the cell holds beyond the bucket is in doubt, so
//! it stops as it does when a proof fails, and restores from the bucket.

use crate::scripted::Shell;
use crate::*;

fn resident(shell: &mut Shell) -> Epoch {
    let request = shell.request("a");
    shell.finish(request);
    match shell.state.phase("a") {
        Some(Phase::Resident { epoch }) => *epoch,
        other => panic!("not resident: {other:?}"),
    }
}

fn reset_stop(shell: &mut Shell) -> Option<OpId> {
    shell.take(|effect| match effect {
        Effect::StopRuntime {
            op,
            cell,
            cause: StopCause::Reset,
            ..
        } if cell == "a" => Some(*op),
        _ => None,
    })
}

#[test]
fn a_resident_cell_stops_without_keeping_its_database() {
    let mut shell = Shell::new(crate::test_support::config());
    let epoch = resident(&mut shell);

    shell.send(Event::CaptureRefused {
        cell: "a".into(),
        epoch,
    });

    let stop = reset_stop(&mut shell)
        .unwrap_or_else(|| panic!("the cell was not reset: {:?}", shell.inbox));
    shell.send(Event::RuntimeStopped { op: stop });
    // Once the wait that follows a refusal is over, the next request re-reads
    // the record and restores from the bucket.
    assert!(matches!(shell.state.phase("a"), Some(Phase::Inactive)));
    shell.tick(1_000);
    shell.request("a");
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
}

#[test]
fn a_write_waiting_for_its_proof_is_not_acknowledged() {
    let mut shell = Shell::new(crate::test_support::config());
    let request = shell.request("a");
    let epoch = match shell.state.phase("a") {
        Some(Phase::Resident { epoch }) => *epoch,
        other => panic!("not resident: {other:?}"),
    };
    shell.send(Event::Output {
        request,
        channel: Channel::Response,
        position: Some(2),
        observed: None,
        epoch: None,
    });

    let effects = shell.send(Event::CaptureRefused {
        cell: "a".into(),
        epoch,
    });

    assert!(
        effects.iter().any(|effect| matches!(
            effect,
            Effect::Release {
                request: held,
                result: Err(RequestError::DurabilityUnproven),
                ..
            } if *held == request
        )),
        "the held write was not failed: {effects:?}"
    );
    assert!(!effects
        .iter()
        .any(|effect| matches!(effect, Effect::Release { result: Ok(_), .. })));
}

/// An eviction that is proving the cell when the refusal arrives is told when
/// the proof fails, and the cell is reset then instead of returning to service.
#[test]
fn a_refusal_during_an_eviction_proof_resets_the_cell_when_the_proof_fails() {
    let mut shell = Shell::new(crate::test_support::config());
    let epoch = resident(&mut shell);
    shell.send(Event::Evict { cell: "a".into() });
    let proof = shell.expect("the eviction's proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });

    shell.send(Event::CaptureRefused {
        cell: "a".into(),
        epoch,
    });
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::EnsuringDurability { .. })
    ));
    shell.send(Event::DurabilityChecked {
        op: proof,
        result: Err(Failure::Ambiguous),
    });

    assert!(reset_stop(&mut shell).is_some(), "{:?}", shell.inbox);
}

#[test]
fn a_refusal_that_the_eviction_proof_outlived_does_not_reset_the_cell_later() {
    let mut shell = Shell::new(crate::test_support::config());
    let epoch = resident(&mut shell);
    shell.send(Event::Evict { cell: "a".into() });
    let proof = shell.expect("the eviction's proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::CaptureRefused {
        cell: "a".into(),
        epoch,
    });
    shell.send(Event::DurabilityChecked {
        op: proof,
        result: Ok(()),
    });
    let stop = shell.expect("the eviction's stop", |effect| match effect {
        Effect::StopRuntime { op, cause, .. } => Some((*op, *cause)),
        _ => None,
    });
    assert!(matches!(stop.1, StopCause::Evict { .. }));
    shell.send(Event::RuntimeStopped { op: stop.0 });
    shell.settle();

    // The next activation starts clean: the flag did not outlive the phase.
    shell.tick(1_000);
    let request = shell.request("a");
    shell.finish(request);
    shell.send(Event::Evict { cell: "a".into() });
    let proof = shell.expect("the second eviction's proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurabilityChecked {
        op: proof,
        result: Err(Failure::Ambiguous),
    });
    assert!(reset_stop(&mut shell).is_none(), "{:?}", shell.inbox);
}

#[test]
fn a_refusal_for_another_epoch_or_cell_is_ignored() {
    let mut shell = Shell::new(crate::test_support::config());
    let epoch = resident(&mut shell);

    shell.send(Event::CaptureRefused {
        cell: "a".into(),
        epoch: epoch + 1,
    });
    shell.send(Event::CaptureRefused {
        cell: "b".into(),
        epoch,
    });

    assert!(reset_stop(&mut shell).is_none());
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
}

/// The capture inside an eviction's stop is the one refused. The host gives up
/// on the stop and keeps the database open; the cell must not start again on
/// it, at the epoch it was refused at.
#[test]
fn a_refusal_in_the_stop_of_an_eviction_resets_the_cell_instead_of_restarting_it() {
    let mut shell = Shell::new(crate::test_support::config());
    let epoch = resident(&mut shell);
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
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    });

    shell.send(Event::CaptureRefused {
        cell: "a".into(),
        epoch,
    });
    shell.send(Event::RuntimeStopFailed { op: stop });

    assert!(reset_stop(&mut shell).is_some(), "{:?}", shell.inbox);
    assert!(!matches!(
        shell.state.phase("a"),
        Some(Phase::Starting { .. } | Phase::Resident { .. })
    ));
}

/// Whichever way a refused cell comes back to serving at its epoch, it is
/// reset there: the refusal does not wait for one phase.
#[test]
fn a_refused_cell_is_reset_when_it_would_serve_again() {
    let mut shell = Shell::new(crate::test_support::config());
    let epoch = resident(&mut shell);
    shell.send(Event::Evict { cell: "a".into() });
    let proof = shell.expect("the eviction's proof", |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::CaptureRefused {
        cell: "a".into(),
        epoch,
    });
    // The proof of the eviction fails: the cell returns to Resident, and the
    // refusal it was told of resets it.
    shell.send(Event::DurabilityChecked {
        op: proof,
        result: Err(Failure::Ambiguous),
    });

    assert!(reset_stop(&mut shell).is_some(), "{:?}", shell.inbox);
}

/// A stop that only ran out of time is restarted in place, as before, even when
/// a drain began while it was waiting: only a refusal discards.
#[test]
fn a_bounded_stop_that_timed_out_restarts_the_cell_when_a_drain_began_meanwhile() {
    let mut shell = Shell::new(crate::test_support::config());
    resident(&mut shell);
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
            op, bounded: true, ..
        } => Some(*op),
        _ => None,
    });

    shell.send(Event::ReleaseAll);
    shell.send(Event::RuntimeStopFailed { op: stop });

    assert!(reset_stop(&mut shell).is_none(), "{:?}", shell.inbox);
}

/// Refuse the capture of the resident cell and carry its reset stop to the end:
/// the cell is inactive, and its next activation restores it from the bucket.
fn refuse_and_stop(shell: &mut Shell, cell: &str) {
    let epoch = match shell.state.phase(cell) {
        Some(Phase::Resident { epoch }) => *epoch,
        other => panic!("not resident: {other:?}"),
    };
    shell.send(Event::CaptureRefused {
        cell: cell.into(),
        epoch,
    });
    let stop = shell.expect("the reset stop", |effect| match effect {
        Effect::StopRuntime {
            op,
            cell: stopped,
            cause: StopCause::Reset,
            ..
        } if stopped == cell => Some(*op),
        _ => None,
    });
    shell.send(Event::RuntimeStopped { op: stop });
}

/// Whether the request was failed as a refusal, and nothing was started for it.
fn failed_as_refused(shell: &mut Shell, request: RequestId) -> bool {
    let failed = shell
        .take(|effect| match effect {
            Effect::Complete {
                request: failed,
                result: Err(RequestError::CaptureRefused),
            } if *failed == request => Some(()),
            _ => None,
        })
        .is_some();
    failed
        && !shell
            .inbox
            .iter()
            .any(|effect| matches!(effect, Effect::ReadOwner { .. } | Effect::Restore { .. }))
}

fn is_resident(shell: &Shell, cell: &str) -> bool {
    matches!(shell.state.phase(cell), Some(Phase::Resident { .. }))
}

/// A cell whose capture was refused is not restored again at once: a request
/// for it fails with a clear error until the wait is over, and then the cell
/// is restored.
#[test]
fn a_request_for_a_cell_that_was_just_refused_fails_at_once_until_the_wait_is_over() {
    let mut shell = Shell::new(crate::test_support::config());
    resident(&mut shell);
    refuse_and_stop(&mut shell, "a");

    let early = shell.request("a");
    assert!(failed_as_refused(&mut shell, early), "{:?}", shell.inbox);
    assert!(!is_resident(&shell, "a"));

    shell.tick(1_000);
    let later = shell.request("a");
    assert!(is_resident(&shell, "a"), "{:?}", shell.inbox);
    shell.finish(later);
}

/// A refusal that repeats doubles the wait, up to a bound.
#[test]
fn the_wait_doubles_while_the_refusals_go_on() {
    let mut shell = Shell::new(crate::test_support::config());
    resident(&mut shell);
    refuse_and_stop(&mut shell, "a");
    shell.tick(1_000);
    let first = shell.request("a");
    shell.finish(first);
    refuse_and_stop(&mut shell, "a");

    shell.tick(1_500);
    let early = shell.request("a");
    assert!(failed_as_refused(&mut shell, early), "{:?}", shell.inbox);
    shell.tick(600);
    let later = shell.request("a");
    assert!(is_resident(&shell, "a"), "{:?}", shell.inbox);
    shell.finish(later);

    // However many times it repeats, a wait is no longer than the bound.
    for _ in 0..12 {
        refuse_and_stop(&mut shell, "a");
        shell.tick(30_001);
        let request = shell.request("a");
        assert!(is_resident(&shell, "a"), "{:?}", shell.inbox);
        shell.finish(request);
    }
}

/// A write of the cell that is proven ends the wait: the next refusal waits the
/// base time again.
#[test]
fn a_proven_write_ends_the_wait() {
    let mut shell = Shell::new(crate::test_support::config());
    resident(&mut shell);
    refuse_and_stop(&mut shell, "a");
    shell.tick(1_000);
    let request = shell.request("a");
    refuse_and_stop(&mut shell, "a");
    shell.tick(2_000);
    let request = shell.request("a").max(request);
    shell.send(Event::Output {
        request,
        channel: Channel::Response,
        position: Some(2),
        observed: None,
        epoch: None,
    });
    let gate = shell.expect("a durability wait", |effect| match effect {
        Effect::AwaitDurable { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::DurableReached {
        op: gate,
        result: Ok(2),
        source: ProofSource::Fleet,
    });
    shell.finish(request);

    refuse_and_stop(&mut shell, "a");
    shell.tick(1_000);
    let again = shell.request("a");
    assert!(is_resident(&shell, "a"), "{:?}", shell.inbox);
    shell.finish(again);
}

/// Another cell of the node is not slowed by it.
#[test]
fn a_cell_that_was_not_refused_is_not_made_to_wait() {
    let mut shell = Shell::new(crate::test_support::config());
    resident(&mut shell);
    refuse_and_stop(&mut shell, "a");

    let other = shell.request("b");

    assert!(is_resident(&shell, "b"), "{:?}", shell.inbox);
    shell.finish(other);
}
