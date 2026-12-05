// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! What an eviction uploads when the time-based checkpoint is due.

use super::*;

/// Make the time-based checkpoint due, as it is for a cell that idled past
/// the 60 s interval: the write left `synced_since_checkpoint` set.
pub(super) fn checkpoint_due(rig: &Rig, epoch: u64) {
    let handle = resident(rig, epoch);
    let mut replica = handle.replica.lock().unwrap();
    managed_db_mut(&mut replica)
        .expect("open database")
        .checkpoint_interval = Duration::from_nanos(1);
}

/// One write, then an eviction once the timed checkpoint is due. The handoff
/// captures skip that checkpoint, so its sealing write commits no txid that
/// would be uploaded as an L0 object of its own just before the snapshot
/// that covers it. The eviction costs the snapshot PUT alone, and a successor
/// still restores the row.
#[test]
fn an_eviction_after_a_timed_checkpoint_is_due_uploads_only_the_snapshot() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        synced(&rig).await;
        checkpoint_due(&rig, 1);

        let before = rig.store.puts.load(Ordering::SeqCst);
        rig.ltx.handoff_gate(CELL, 1, true).await.expect("gate");
        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("eviction");
        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        assert_eq!(
            rig.store.puts.load(Ordering::SeqCst) - before,
            1,
            "the eviction uploads the snapshot and no content-free L0"
        );

        let restored = rig
            .ltx
            .activate(options(2, false, false))
            .await
            .expect("successor");
        assert_eq!(rows(&restored.path), [1]);
    });
}
