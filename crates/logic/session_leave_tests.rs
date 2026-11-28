//! The leave of a lazy cell (K3, K4) and the capture of a preserved restart (B5),
//! row by row against the plan.

use crate::session::LeftEntry;
use crate::session_leave::*;

fn names(nonces: &[&str]) -> Vec<String> {
    nonces.iter().map(|nonce| nonce.to_string()).collect()
}

#[test]
fn the_epoch_of_a_leave_is_the_new_epoch_of_a_wake_and_one_otherwise() {
    assert_eq!(leave_epoch(Trigger::NewEpochWake { epoch: 2 }), 2);
    assert_eq!(leave_epoch(Trigger::NewEpochWake { epoch: 5 }), 5);
    for trigger in [
        Trigger::BucketProof,
        Trigger::Handoff,
        Trigger::PreservedRestart,
    ] {
        assert_eq!(leave_epoch(trigger), 1, "{trigger:?}");
    }
}

#[test]
fn the_announcement_is_a_fleet_proof_with_an_ensemble_and_the_chunk_without_one() {
    assert_eq!(announce_by(true, false, false), Announce::FleetProof);
    assert_eq!(announce_by(false, false, false), Announce::ChunkEntry);
    // A sealed log gives no proof, and a sealed chunk refuses the write.
    assert_eq!(announce_by(true, true, false), Announce::Refused);
    assert_eq!(announce_by(false, false, true), Announce::Refused);
    assert_eq!(announce_by(true, true, true), Announce::Refused);
}

#[test]
fn an_applied_write_is_confirmed_under_its_own_nonce() {
    assert_eq!(
        after_write(true, &ReadBack::Failed, &names(&["a", "b"])),
        Step::Confirm("b".into())
    );
}

#[test]
fn an_error_is_settled_by_a_read_and_any_announced_nonce_counts() {
    let announced = names(&["a", "b"]);
    // The write of the second nonce was sent, and the first one that stalled has
    // landed: it applied, and it is the one that is confirmed.
    assert_eq!(
        after_write(false, &ReadBack::Ours("a".into()), &announced),
        Step::Confirm("a".into())
    );
    assert_eq!(
        after_write(false, &ReadBack::Ours("b".into()), &announced),
        Step::Confirm("b".into())
    );
}

#[test]
fn an_error_with_no_record_announces_a_new_nonce_until_four_were_used() {
    for used in 1..MAX_NONCES {
        let announced: Vec<String> = (0..used).map(|n| format!("n{n}")).collect();
        for read_back in [ReadBack::Missing, ReadBack::Failed] {
            assert_eq!(
                after_write(false, &read_back, &announced),
                Step::Reannounce,
                "{used} nonces, {read_back:?}"
            );
        }
    }
    let announced: Vec<String> = (0..MAX_NONCES).map(|n| format!("n{n}")).collect();
    assert_eq!(
        after_write(false, &ReadBack::Missing, &announced),
        Step::Refuse("out of nonces")
    );
}

#[test]
fn a_record_the_session_did_not_write_is_a_broken_rule() {
    let announced = names(&["a"]);
    for read_back in [ReadBack::Foreign, ReadBack::Ours("never announced".into())] {
        assert!(
            matches!(
                after_write(false, &read_back, &announced),
                Step::Refuse(reason) if reason.contains("did not write")
            ),
            "{read_back:?}"
        );
    }
    assert!(matches!(
        after_write(false, &ReadBack::Missing, &[]),
        Step::Refuse(_)
    ));
}

#[test]
fn nothing_claims_a_later_epoch_or_releases_before_the_confirmation() {
    assert!(!may_claim_later_epoch(false));
    assert!(may_claim_later_epoch(true));
    let confirmed = LeftEntry {
        epoch: 1,
        nonces: names(&["a", "b"]),
        done: Some("b".into()),
    };
    let open = LeftEntry {
        done: None,
        ..confirmed.clone()
    };
    assert!(may_release(Some(&confirmed), "b"));
    assert!(!may_release(Some(&confirmed), "a"), "another nonce");
    assert!(!may_release(Some(&open), "b"), "an open entry");
    assert!(!may_release(None, "b"), "no entry");
}

#[test]
fn a_waive_is_decided_only_before_the_append() {
    assert!(may_waive(false, false));
    assert!(!may_waive(false, true), "after the append");
    assert!(!may_waive(true, true));
    assert!(!may_waive(true, false), "the granted bit is set");
    assert_eq!(PENDING_WAKE_EPOCH, 2);
}

fn cell(own_tag: bool, granted: bool, confirmed_leave: bool, carried: bool) -> Captured {
    Captured {
        own_tag,
        granted,
        confirmed_leave,
        record_tag_carried: carried,
    }
}

#[test]
fn the_capture_needs_a_confirmed_leave_for_every_cell_of_the_own_tag() {
    assert_eq!(capture_check(&[]), Ok(()));
    assert_eq!(
        capture_check(&[
            cell(true, true, true, true),
            cell(false, false, false, true)
        ]),
        Ok(())
    );
    assert!(capture_check(&[cell(true, true, false, true)])
        .unwrap_err()
        .contains("granted"));
    assert!(capture_check(&[cell(true, false, false, true)])
        .unwrap_err()
        .contains("never granted"));
    // One failing cell fails the capture, whatever the others are.
    assert!(capture_check(&[cell(true, true, true, true), cell(true, true, false, true)]).is_err());
}

#[test]
fn the_capture_needs_the_tag_of_every_record_in_the_successors_set() {
    assert!(capture_check(&[cell(false, false, false, false)])
        .unwrap_err()
        .contains("lease will not carry"));
    assert!(capture_check(&[cell(true, true, true, false)]).is_err());
}

#[test]
fn the_restart_runs_in_the_order_of_b5_and_the_leave_cannot_follow_the_log_seal() {
    use RestartStep::*;
    assert!(restart_may_run(Leave, &[]));
    assert!(
        !restart_may_run(LogSeal, &[]),
        "the seal waits for the leave"
    );
    assert!(
        !restart_may_run(LogSeal, &[Leave]),
        "and for the re-tag, done or skipped"
    );
    assert!(restart_may_run(LogSeal, &[Leave, Retag]));
    assert!(!restart_may_run(Capture, &[Leave, Retag]));
    assert!(restart_may_run(Capture, &[Leave, Retag, LogSeal]));
    assert!(!restart_may_run(Marker, &[Leave, Retag, LogSeal]));
    assert!(restart_may_run(Marker, &[Leave, Retag, LogSeal, Capture]));
    // After the log seal no proof exists, so K3 cannot run.
    assert!(!restart_may_run(Leave, &[LogSeal]));
    // A step runs once.
    assert!(!restart_may_run(Leave, &[Leave]));
}

#[test]
fn a_leave_mark_names_its_cell_and_reads_back() {
    let leaving = LeaveMark::Leaving {
        epoch: 2,
        nonce: "ab12".into(),
    };
    let left = LeaveMark::Left {
        nonce: "ab12".into(),
    };
    for mark in [leaving, left] {
        let name = leave_mark_cell("Agent:0a0b", &mark);
        assert_eq!(split_mark_cell(&name), ("Agent:0a0b", Some(mark)), "{name}");
    }
    // A grant is the cell itself.
    assert_eq!(split_mark_cell("Agent:0a0b"), ("Agent:0a0b", None));
    // A suffix that does not parse is no mark: the name is read as a cell that no
    // id matches.
    for bad in [
        "Agent:0a0b#leaving#x#n",
        "Agent:0a0b#leaving#2#",
        "Agent:0a0b#left#",
    ] {
        assert_eq!(split_mark_cell(bad), (bad, None), "{bad}");
    }
}

/// A build from before the leave marks takes the part after the last `:` for the
/// hex of an id. The suffix makes it invalid for every kind of mark.
#[test]
fn an_older_reader_finds_no_id_in_a_leave_mark() {
    for mark in [
        LeaveMark::Leaving {
            epoch: 1,
            nonce: "00ff".into(),
        },
        LeaveMark::Left {
            nonce: "00ff".into(),
        },
    ] {
        let name = leave_mark_cell("Agent:00ff00ff00ff00ff00ff00ff00ff00ff", &mark);
        let id = name.rsplit_once(':').unwrap().1;
        assert!(
            id.len() % 2 == 1 || id.bytes().any(|byte| !byte.is_ascii_hexdigit()),
            "{id} reads as hex"
        );
    }
}

#[test]
fn a_leaving_adds_a_nonce_and_a_left_confirms_the_first_one_that_comes() {
    let leaving = |n: &str| LeaveMark::Leaving {
        epoch: 2,
        nonce: n.into(),
    };
    let left = |n: &str| LeaveMark::Left { nonce: n.into() };
    let entry = apply_leave_mark(None, &leaving("a"));
    assert_eq!(
        (entry.epoch, entry.nonces.clone(), entry.done.clone()),
        (2, names(&["a"]), None)
    );
    // The same announcement twice changes nothing.
    assert_eq!(apply_leave_mark(Some(entry.clone()), &leaving("a")), entry);
    let entry = apply_leave_mark(Some(entry), &leaving("b"));
    assert_eq!(entry.nonces, names(&["a", "b"]));
    let entry = apply_leave_mark(Some(entry), &left("b"));
    assert_eq!(entry.done, Some("b".into()));
    // The first confirmation stands.
    assert_eq!(
        apply_leave_mark(Some(entry), &left("a")).done,
        Some("b".into())
    );
    // A confirmation whose announcement was lost adds its nonce.
    let entry = apply_leave_mark(None, &left("z"));
    assert_eq!(
        (entry.nonces, entry.done),
        (names(&["z"]), Some("z".into()))
    );
    // Nonces stop at the bound.
    let mut entry = None;
    for n in ["a", "b", "c", "d", "e"] {
        entry = Some(apply_leave_mark(entry, &leaving(n)));
    }
    assert_eq!(entry.unwrap().nonces.len(), MAX_NONCES);
}

#[test]
fn a_mark_is_met_when_the_chunk_holds_what_it_waits_for() {
    let written = LeftEntry {
        epoch: 1,
        nonces: names(&["a", "b"]),
        done: Some("b".into()),
    };
    assert!(need_met(&Need::Bit, true, None));
    assert!(!need_met(&Need::Bit, false, Some(&written)));
    assert!(need_met(&Need::Nonce("a".into()), true, Some(&written)));
    assert!(!need_met(&Need::Nonce("c".into()), true, Some(&written)));
    assert!(!need_met(&Need::Nonce("a".into()), true, None));
    assert!(need_met(&Need::Done("b".into()), true, Some(&written)));
    assert!(!need_met(&Need::Done("a".into()), true, Some(&written)));
}
