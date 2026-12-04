// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! What an eviction deletes of the objects its handoff snapshot supersedes.

use super::*;

/// Three rows, each synced to its own L0 object at epoch 1.
async fn three_synced_writes(rig: &Rig) {
    let path = first_lifetime(rig).await;
    synced(rig).await;
    for value in 2..=3 {
        write(&path, &format!("INSERT INTO t VALUES ({value});"));
        synced(rig).await;
    }
    assert_eq!(level(rig, 1, 0).await.len(), 3);
}

fn deletes(rig: &Rig) -> usize {
    rig.store.deletes.load(Ordering::SeqCst)
}

/// The eviction deletes exactly the three L0 objects its snapshot covers, from
/// the journal, keeps the snapshot, and the next epoch restores
/// every row.
#[test]
fn an_eviction_trims_the_l0_objects_its_snapshot_covers() {
    run(async {
        let rig = rig();
        three_synced_writes(&rig).await;

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_idle(&rig).await;

        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        assert_eq!(deletes(&rig), 3);
        assert!(level(&rig, 1, 0).await.is_empty());
        assert_eq!(level(&rig, 1, replica::SNAPSHOT_LEVEL).await, [(1, 3)]);
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        assert_eq!(rows(&next.path), [1, 2, 3]);
    });
}

/// The trim runs after the eviction returns: with every delete parked,
/// `evict` still returns its snapshot, and a successor restores while the
/// superseded objects still exist.
#[test]
fn an_eviction_returns_before_the_trim_lands() {
    run(async {
        let rig = rig();
        three_synced_writes(&rig).await;
        rig.store.hanging_deletes.store(true, Ordering::SeqCst);

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        assert_eq!(level(&rig, 1, 0).await.len(), 3, "the deletes are parked");
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        assert_eq!(rows(&next.path), [1, 2, 3]);
    });
}

/// Without a snapshot no object is provably superseded: the L0 chain is the
/// restore artifact and nothing is deleted.
#[test]
fn the_l0_fallback_deletes_nothing() {
    run(async {
        let rig = rig();
        three_synced_writes(&rig).await;
        rig.ltx.snapshot_budget_bytes.store(1, Ordering::Relaxed);

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_idle(&rig).await;

        assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
        assert_eq!(deletes(&rig), 0);
        assert_eq!(level(&rig, 1, 0).await.len(), 3);
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        assert_eq!(rows(&next.path), [1, 2, 3]);
    });
}

/// A refused delete leaves garbage and never fails the eviction.
#[test]
fn a_refused_delete_leaves_garbage_and_keeps_the_eviction() {
    run(async {
        let rig = rig();
        three_synced_writes(&rig).await;
        rig.store.failing_deletes.store(true, Ordering::SeqCst);

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_idle(&rig).await;

        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        assert_eq!(level(&rig, 1, 0).await.len(), 3);
        rig.store.failing_deletes.store(false, Ordering::SeqCst);
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        assert_eq!(rows(&next.path), [1, 2, 3]);
    });
}

/// The journal stops growing at its cap, and the eviction still trims what
/// was journaled.
#[test]
fn the_upload_journal_is_bounded() {
    run(async {
        let rig = rig();
        three_synced_writes(&rig).await;
        let handle = resident(&rig, 1);
        for _ in 0..EPOCH_UPLOAD_JOURNAL_MAX + 100 {
            note_epoch_upload(&handle, 0, 1, 1);
        }
        assert_eq!(
            handle.epoch_uploads.lock().unwrap().len(),
            EPOCH_UPLOAD_JOURNAL_MAX
        );

        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_idle(&rig).await;
        assert!(level(&rig, 1, 0).await.is_empty());
    });
}

/// A cell that wakes at its own epoch after an eviction trimmed its objects
/// goes on to write, evict again and be restored from the bucket alone, with
/// every row from both lifetimes.
#[test]
fn a_cell_resumed_after_a_trim_is_restored_from_the_bucket_alone() {
    run(async {
        let rig = rig();
        three_synced_writes(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("first eviction");
        trim_idle(&rig).await;
        assert!(level(&rig, 1, 0).await.is_empty());

        let resumed = rig
            .ltx
            .activate(options(1, false, true))
            .await
            .expect("resume");
        write(&resumed.path, "INSERT INTO t VALUES (4);");
        synced(&rig).await;
        write(&resumed.path, "INSERT INTO t VALUES (5);");
        rig.ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("second eviction");
        trim_idle(&rig).await;

        let successor = rig_over(&rig);
        let next = successor
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore from the bucket");
        assert_eq!(rows(&next.path), [1, 2, 3, 4, 5]);
    });
}
