// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
//! The readback after a failed lease renewal names the authority the node
//! still holds, so the shell can end a read that never answers while that
//! authority remains. An initial acquisition holds none and names none.

use crate::scripted::Shell;
use crate::*;

fn readback_bound(effects: &[Effect]) -> Option<Option<u64>> {
    effects.iter().find_map(|effect| match effect {
        Effect::ReadSelfNodeLease {
            authority_expires_ms,
            ..
        } => Some(*authority_expires_ms),
        _ => None,
    })
}

fn failed_renewal(result: Result<LeaseCasOutcome, Failure>) -> (Option<u64>, Vec<Effect>) {
    let mut shell = Shell::leased(crate::test_support::config());
    shell.local_cells(&[]);
    let now = shell.tick(10_000);
    shell.send(Event::NudgeNodeLease {
        now_ms: now,
        now_mono_ms: now,
    });
    let (op, authority) = shell.expect("a renewal write", |effect| match effect {
        Effect::CasNodeLease {
            op,
            authority_expires_ms,
            ..
        } => Some((*op, *authority_expires_ms)),
        _ => None,
    });
    let effects = shell.send(Event::NodeLeaseCasCompleted {
        op,
        now_ms: now,
        now_mono_ms: now,
        result,
        stamped_log_state: None,
    });
    (authority, effects)
}

#[test]
fn a_readback_after_a_rejected_renewal_carries_the_held_authority() {
    let (authority, effects) = failed_renewal(Ok(LeaseCasOutcome::Rejected));
    assert!(authority.is_some(), "a renewal holds authority");
    assert_eq!(readback_bound(&effects), Some(authority));
}

#[test]
fn a_readback_after_an_ambiguous_renewal_carries_the_held_authority() {
    let (authority, effects) = failed_renewal(Err(Failure::Ambiguous));
    assert!(authority.is_some(), "a renewal holds authority");
    assert_eq!(readback_bound(&effects), Some(authority));
}

#[test]
fn the_first_lease_read_names_no_authority() {
    let mut shell = Shell::new(crate::test_support::config());
    let now = shell.now;
    let effects = shell.send(Event::StartNodeLease {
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
    assert_eq!(readback_bound(&effects), Some(None));
}
