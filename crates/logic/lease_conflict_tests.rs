// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
//! A 409-style conflict on a lease write answers against the guard just
//! attempted, so a renewal retries with the same guard instead of spending a
//! readback round trip, out of the remaining authority, on an ETag the
//! readback would only re-learn. Two same-guard retries, then the readback
//! like a lost race.

use crate::scripted::Shell;
use crate::*;

fn renewal(shell: &mut Shell) -> (OpId, CasGuard) {
    shell.local_cells(&[]);
    let now = shell.tick(10_000);
    shell.send(Event::NudgeNodeLease {
        now_ms: now,
        now_mono_ms: now,
    });
    shell.expect("a renewal write", |effect| match effect {
        Effect::CasNodeLease { op, guard, .. } => Some((*op, guard.clone())),
        _ => None,
    })
}

fn conflict(shell: &mut Shell, op: OpId) -> Vec<Effect> {
    let now = shell.now;
    shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: now,
        now_ms: now,
        result: Ok(LeaseCasOutcome::Conflict),
        stamped_log_state: None,
    })
}

#[test]
fn a_lease_conflict_retries_with_the_same_guard() {
    let mut shell = Shell::leased(crate::test_support::config());
    let (mut op, guard) = renewal(&mut shell);
    assert!(
        matches!(guard, CasGuard::Match(_)),
        "a renewal guards on the held ETag"
    );
    for _ in 0..2 {
        let effects = conflict(&mut shell, op);
        assert!(
            !effects
                .iter()
                .any(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. })),
            "no readback while retries remain: {effects:?}"
        );
        let (retry, retry_guard) = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::CasNodeLease { op, guard, .. } => Some((*op, guard.clone())),
                _ => None,
            })
            .expect("a conflict retries the write");
        assert_eq!(retry_guard, guard, "the retry keeps the attempted guard");
        op = retry;
    }
    let effects = conflict(&mut shell, op);
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. })),
        "exhausted retries fall back to the readback: {effects:?}"
    );
}

#[test]
fn a_lost_race_still_reads_back_at_once() {
    let mut shell = Shell::leased(crate::test_support::config());
    let (op, _) = renewal(&mut shell);
    let now = shell.now;
    let effects = shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_mono_ms: now,
        now_ms: now,
        result: Ok(LeaseCasOutcome::Rejected),
        stamped_log_state: None,
    });
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. })));
}

#[test]
fn an_acquisition_conflict_reads_back() {
    let mut shell = Shell::new(crate::test_support::config());
    let now = shell.now;
    shell.send(Event::StartNodeLease {
        now_ms: now,
        now_mono_ms: now,
        spec: NodeLeaseSpec {
            addr: "node:8081".into(),
            peer_protocol: 1,
            generation: "g".into(),
            resume_generation: None,
            ttl_ms: 30_000,
        },
    });
    let read = shell.expect("a self lease read", |effect| match effect {
        Effect::ReadSelfNodeLease { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::SelfNodeLeaseRead {
        op: read,
        now_ms: now,
        now_mono_ms: now,
        result: Ok(None),
    });
    let write = shell.expect("the first write", |effect| match effect {
        Effect::CasNodeLease { op, .. } => Some(*op),
        _ => None,
    });
    let effects = conflict(&mut shell, write);
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReadSelfNodeLease { .. })),
        "no prior authority means no same-guard retry: {effects:?}"
    );
}

/// A conflict that completes once the prior authority is over must not
/// publish another lease: the node fences instead.
#[test]
fn a_conflict_at_expiry_fences_instead_of_retrying() {
    let mut shell = Shell::leased(crate::test_support::config());
    let (op, _) = renewal(&mut shell);
    // The lease TTL the shell grants is 30 s from the last good write.
    let late = shell.tick(31_000);
    let effects = shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_ms: late,
        now_mono_ms: late,
        result: Ok(LeaseCasOutcome::Conflict),
        stamped_log_state: None,
    });
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::CasNodeLease { .. })),
        "no retry write once authority is over: {effects:?}"
    );
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::Halt { .. })));
    assert!(!shell.state.node_authoritative());
}
