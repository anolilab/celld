// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Unit tests for the lazy handoff policy.
//!
//! Each policy condition forces the snapshot on its own; only a chain that is
//! born in this epoch and journaled here, per-cell covered, short, and never
//! overflowed skips it. The boundary (16 skips, 17 snapshots) is pinned so a
//! later constant change re-examines the restore-amplification budget.

use crate::handoff::{handoff_snapshot_needed, HandoffChain, HANDOFF_CHAIN_MAX_OBJECTS};

fn fresh_short_chain() -> HandoffChain {
    HandoffChain {
        chain_from_txid1_journaled: true,
        percell_txid: 3,
        durable_txid: 3,
        journal_len: 3,
        journal_overflowed: false,
    }
}

#[test]
fn a_fresh_short_covered_chain_skips_the_snapshot() {
    assert!(!handoff_snapshot_needed(&fresh_short_chain()));
}

#[test]
fn a_residency_that_wrote_nothing_skips_the_snapshot() {
    let chain = HandoffChain {
        percell_txid: 0,
        durable_txid: 0,
        journal_len: 0,
        ..fresh_short_chain()
    };
    assert!(!handoff_snapshot_needed(&chain));
}

#[test]
fn the_boundary_is_sixteen_objects() {
    let at_cap = HandoffChain {
        journal_len: HANDOFF_CHAIN_MAX_OBJECTS,
        ..fresh_short_chain()
    };
    let over_cap = HandoffChain {
        journal_len: HANDOFF_CHAIN_MAX_OBJECTS + 1,
        ..fresh_short_chain()
    };
    assert_eq!(HANDOFF_CHAIN_MAX_OBJECTS, 16);
    assert!(!handoff_snapshot_needed(&at_cap));
    assert!(handoff_snapshot_needed(&over_cap));
}

#[test]
fn a_chain_with_older_history_keeps_the_snapshot() {
    // A remote restore, a paged continuation, a same-epoch resume and
    // uncertified local rows all leave the flag false.
    let chain = HandoffChain {
        chain_from_txid1_journaled: false,
        ..fresh_short_chain()
    };
    assert!(handoff_snapshot_needed(&chain));
}

#[test]
fn rows_outside_the_per_cell_prefix_keep_the_snapshot() {
    let chain = HandoffChain {
        durable_txid: 4,
        ..fresh_short_chain()
    };
    assert!(handoff_snapshot_needed(&chain));
}

#[test]
fn an_overflowed_journal_keeps_the_snapshot_whatever_its_count() {
    let short = HandoffChain {
        journal_overflowed: true,
        ..fresh_short_chain()
    };
    let full = HandoffChain {
        journal_len: 8192,
        journal_overflowed: true,
        ..fresh_short_chain()
    };
    assert!(handoff_snapshot_needed(&short));
    assert!(handoff_snapshot_needed(&full));
}
