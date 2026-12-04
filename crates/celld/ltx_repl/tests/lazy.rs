// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! An eviction of a short chain born in its epoch hands off through its L0
//! chain, without a snapshot.

use super::close::checkpoint_due;
use super::*;

fn puts(rig: &Rig) -> usize {
    rig.store.puts.load(Ordering::SeqCst)
}

async fn synced_at(rig: &Rig, epoch: u64) {
    assert!(matches!(
        rig.ltx
            .sync_wait(CELL, epoch, Duration::from_secs(10))
            .await,
        SyncWait::Durable
    ));
}

async fn successor_rows(rig: &Rig) -> Vec<i64> {
    let successor = rig_over(rig);
    let next = successor
        .ltx
        .activate(ActivationOptions {
            took_over: true,
            ..options(2, false, false)
        })
        .await
        .expect("restore from the bucket");
    rows(&next.path)
}

/// Three synced writes, then the eviction: the L0 chain is the handoff, so
/// the eviction PUTs nothing, deletes nothing and a successor restores every
/// row. The timed checkpoint is due, as for a cell that lived past its
/// interval, and the eviction does not run it: its sealing write would upload
/// an L0 object that carries no data.
#[test]
fn a_short_chain_born_here_hands_off_without_a_snapshot_or_a_data_free_l0() {
    run(async {
        let rig = rig();
        let path = lazy_lifetime(&rig).await;
        synced(&rig).await;
        for value in 2..=3 {
            write(&path, &format!("INSERT INTO t VALUES ({value});"));
            synced(&rig).await;
        }
        checkpoint_due(&rig, 1);
        let before = puts(&rig);

        rig.ltx.handoff_gate(CELL, 1, true).await.expect("gate");
        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_idle(&rig).await;

        assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
        assert_eq!(puts(&rig) - before, 0, "no snapshot and no data-free L0");
        assert_eq!(rig.store.deletes.load(Ordering::SeqCst), 0);
        assert!(level(&rig, 1, replica::SNAPSHOT_LEVEL).await.is_empty());
        assert_eq!(level(&rig, 1, 0).await.len(), 3);
        assert_eq!(successor_rows(&rig).await, [1, 2, 3]);
    });
}

/// A commit that reached the WAL after the last capture is not in the per-cell
/// prefix, so the eviction captures and uploads it before it gives up the
/// local copy.
#[test]
fn a_commit_after_the_last_capture_is_uploaded_before_the_handoff() {
    run(async {
        let rig = rig();
        let path = lazy_lifetime(&rig).await;
        synced(&rig).await;
        write(&path, "INSERT INTO t VALUES (2);");

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
        assert_eq!(successor_rows(&rig).await, [1, 2]);
    });
}

/// More than sixteen journaled objects keep the snapshot, so a restore reads
/// a bounded number of objects.
#[test]
fn a_chain_past_sixteen_objects_keeps_its_snapshot() {
    run(async {
        let rig = rig();
        let path = lazy_lifetime(&rig).await;
        synced(&rig).await;
        for value in 2..=17 {
            write(&path, &format!("INSERT INTO t VALUES ({value});"));
            synced(&rig).await;
        }
        assert_eq!(level(&rig, 1, 0).await.len(), 17);

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        assert_eq!(successor_rows(&rig).await.len(), 17);
    });
}

/// A cell that wakes at its own epoch continues a prefix this handle did not
/// journal, so its eviction keeps the snapshot, and the bucket alone restores
/// the rows of both lifetimes.
#[test]
fn a_cell_resumed_at_its_epoch_keeps_its_snapshot() {
    run(async {
        let rig = rig();
        lazy_lifetime(&rig).await;
        synced(&rig).await;
        let first = rig
            .ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("first eviction");
        assert_eq!(first, EvictionRestoreArtifact::L0Chain);

        let resumed = rig
            .ltx
            .activate(options(1, false, true))
            .await
            .expect("resume");
        write(&resumed.path, "INSERT INTO t VALUES (2);");
        synced(&rig).await;
        let second = rig
            .ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("second eviction");

        assert_eq!(second, EvictionRestoreArtifact::Snapshot);
        assert_eq!(successor_rows(&rig).await, [1, 2]);
    });
}

/// A cell restored from the bucket continues an older epoch's chain, so its
/// eviction keeps the snapshot.
#[test]
fn a_cell_restored_from_the_bucket_keeps_its_snapshot() {
    run(async {
        let rig = rig();
        lazy_lifetime(&rig).await;
        synced(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Nothing, None)
            .await
            .expect("first eviction");

        let restored = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        write(&restored.path, "INSERT INTO t VALUES (2);");
        synced_at(&rig, 2).await;
        let artifact = rig
            .ltx
            .evict(CELL, 2, Retained::Nothing, None)
            .await
            .expect("second eviction");

        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
    });
}
