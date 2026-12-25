// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Gated writes in bucket posture share the ownership read that follows their
//! proof.

use crate::scripted::Shell;
use crate::*;

/// One write of a fresh request on cell "a" at `position`, held on the gate.
/// Returns the request and the durability wait's op.
fn gated_write(shell: &mut Shell, position: u64) -> (RequestId, OpId) {
    let request = shell.request("a");
    shell.send(Event::Output {
        request,
        channel: Channel::Response,
        position: Some(position),
        observed: None,
        epoch: None,
    });
    let op = shell.expect("a durability wait", |effect| match effect {
        Effect::AwaitDurable {
            op, position: at, ..
        } if *at == position => Some(*op),
        _ => None,
    });
    (request, op)
}

fn bucket_proof(shell: &mut Shell, op: OpId, durable: u64) -> Vec<Effect> {
    shell.send(Event::DurableReached {
        op,
        result: Ok(durable),
        source: ProofSource::Bucket,
    })
}

fn reads(effects: &[Effect]) -> Vec<OpId> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::VerifyOwnership { op, .. } => Some(*op),
            _ => None,
        })
        .collect()
}

fn releases(effects: &[Effect]) -> Vec<(RequestId, bool)> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Release {
                request, result, ..
            } => Some((*request, result.is_ok())),
            _ => None,
        })
        .collect()
}

#[test]
fn bucket_proof_gates_share_one_ownership_read() {
    let mut shell = Shell::new(crate::test_support::config());
    let writes: Vec<_> = (1..=8)
        .map(|position| gated_write(&mut shell, position))
        .collect();

    // A group commit proves the newest position, and the gates behind it join
    // the read it issues.
    let mut issued = Vec::new();
    for (_, op) in writes.iter().rev() {
        issued.extend(reads(&bucket_proof(&mut shell, *op, 8)));
    }
    assert_eq!(issued.len(), 1, "one ownership read for eight gates");

    let released = releases(&shell.send(Event::OwnershipVerified {
        op: issued[0],
        result: Ok(()),
    }));
    assert_eq!(released.len(), 8);
    assert!(released.iter().all(|(_, ok)| *ok));
}

#[test]
fn a_gate_past_the_read_in_flight_gets_its_own_read() {
    let mut shell = Shell::new(crate::test_support::config());
    let (first, first_op) = gated_write(&mut shell, 1);
    let (second, second_op) = gated_write(&mut shell, 2);

    let first_read = reads(&bucket_proof(&mut shell, first_op, 1));
    // The second gate is past the first read's cover, so it asks at once.
    let second_read = reads(&bucket_proof(&mut shell, second_op, 2));
    assert_eq!((first_read.len(), second_read.len()), (1, 1));

    let released = releases(&shell.send(Event::OwnershipVerified {
        op: first_read[0],
        result: Ok(()),
    }));
    assert_eq!(released, [(first, true)]);
    let released = releases(&shell.send(Event::OwnershipVerified {
        op: second_read[0],
        result: Ok(()),
    }));
    assert_eq!(released, [(second, true)]);
}

/// A proof that reports a position beyond the gate's own does not let a later
/// gate join the read: the cover is the issuing gate's position.
#[test]
fn a_reported_watermark_does_not_widen_a_read_cover() {
    let mut shell = Shell::new(crate::test_support::config());
    let (_, low_op) = gated_write(&mut shell, 3);
    let (_, high_op) = gated_write(&mut shell, 5);

    let first = reads(&bucket_proof(&mut shell, low_op, 10));
    let second = reads(&bucket_proof(&mut shell, high_op, 10));
    assert_eq!((first.len(), second.len()), (1, 1));
}

#[test]
fn a_refused_read_fails_every_joined_gate_and_resets() {
    let mut shell = Shell::new(crate::test_support::config());
    let writes: Vec<_> = (1..=3)
        .map(|position| gated_write(&mut shell, position))
        .collect();
    let mut issued = Vec::new();
    for (_, op) in writes.iter().rev() {
        issued.extend(reads(&bucket_proof(&mut shell, *op, 3)));
    }
    assert_eq!(issued.len(), 1);

    let effects = shell.send(Event::OwnershipVerified {
        op: issued[0],
        result: Err(Failure::Definite),
    });
    let released = releases(&effects);
    assert_eq!(released.len(), 3);
    assert!(released.iter().all(|(_, ok)| !*ok));
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::StopRuntime {
            cause: StopCause::Reset,
            ..
        }
    )));
}

/// A write at a position a verified proof already covers needs no proof and
/// no read.
#[test]
fn a_write_at_a_verified_position_releases_without_a_new_read() {
    let mut shell = Shell::new(crate::test_support::config());
    let (_, op) = gated_write(&mut shell, 4);
    let issued = reads(&bucket_proof(&mut shell, op, 4));
    shell.send(Event::OwnershipVerified {
        op: issued[0],
        result: Ok(()),
    });

    let request = shell.request("a");
    let effects = shell.send(Event::Output {
        request,
        channel: Channel::Response,
        position: Some(3),
        observed: None,
        epoch: None,
    });
    assert_eq!(releases(&effects), [(request, true)]);
    assert!(!effects
        .iter()
        .any(|effect| matches!(effect, Effect::AwaitDurable { .. })));
}
