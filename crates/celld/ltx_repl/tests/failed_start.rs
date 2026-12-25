// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A runtime start that fails right after a restore or a resume. The
//! application never ran at that epoch, so the database is a copy of what the
//! bucket holds, and it may be the very reason the start failed. The stop that
//! follows discards it: nothing is captured, nothing is uploaded, and nothing
//! is left to make a later reload or restore trust it. After a generation swap
//! the application did run, so the stop proves the database first, and still
//! keeps nothing.

use super::*;

/// A cell with two rows in the bucket, evicted and kept on this node as
/// `retained`.
async fn evicted(rig: &Rig, retained: Retained) {
    let path = first_lifetime(rig).await;
    synced(rig).await;
    write(&path, "INSERT INTO t VALUES (2);");
    synced(rig).await;
    rig.ltx
        .evict(CELL, 1, retained, None)
        .await
        .expect("eviction");
}

/// What a failed start can leave: the file of the epoch overwritten, as a
/// power loss leaves pages that never reached the disk.
fn damage(path: &Path) {
    let length = std::fs::metadata(path).expect("the opened database").len();
    std::fs::write(path, vec![0x5a; length as usize]).expect("damage");
}

fn left_over(rig: &Rig) -> Vec<(String, u64, bool)> {
    rig.ltx
        .local_cells()
        .into_iter()
        .map(|cell| (cell.id, cell.epoch, cell.live))
        .collect()
}

#[test]
fn a_database_resumed_from_an_eviction_is_discarded_without_an_upload() {
    run(async {
        let rig = rig();
        evicted(&rig, Retained::Resumable).await;
        let resumed = rig
            .ltx
            .activate(options(1, false, true))
            .await
            .expect("resume");
        damage(&resumed.path);
        let puts = rig.store.puts.load(Ordering::SeqCst);

        rig.ltx
            .stop_after_failed_start(CELL, 1, false)
            .await
            .expect("the stop");

        assert_eq!(
            rig.store.puts.load(Ordering::SeqCst),
            puts,
            "the discard uploaded the damaged database"
        );
        assert_eq!(left_over(&rig), [], "files outlive the discard");
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("the next epoch restores from the bucket");
        assert_eq!(rows(&next.path), [1, 2]);
    });
}

#[test]
fn a_database_restored_from_a_kept_copy_is_discarded_without_an_upload() {
    run(async {
        let rig = rig();
        evicted(&rig, Retained::Base).await;
        // The node that evicted the cell wakes it again: the kept copy is the
        // next epoch's base, renamed into place.
        let restored = rig
            .ltx
            .activate(options(2, false, false))
            .await
            .expect("restore at the next epoch");
        damage(&restored.path);
        let puts = rig.store.puts.load(Ordering::SeqCst);

        rig.ltx
            .stop_after_failed_start(CELL, 2, false)
            .await
            .expect("the stop");

        assert_eq!(
            rig.store.puts.load(Ordering::SeqCst),
            puts,
            "the discard uploaded the damaged database"
        );
        assert_eq!(left_over(&rig), [], "a copy outlives the discard");
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(3, false, false)
            })
            .await
            .expect("the next epoch restores from the bucket");
        assert_eq!(rows(&next.path), [1, 2]);
    });
}

#[test]
fn a_paged_database_is_discarded_without_an_upload() {
    run(async {
        let rig = rig();
        rig.ltx.set_paged_fleet(true);
        rig.ltx.paged_min_bytes.store(0, Ordering::Relaxed);
        evicted(&rig, Retained::Nothing).await;
        rig.ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore at the next epoch");
        assert!(
            resident(&rig, 2).paged_vfs.is_some(),
            "the restore was not paged"
        );
        let puts = rig.store.puts.load(Ordering::SeqCst);

        rig.ltx
            .stop_after_failed_start(CELL, 2, false)
            .await
            .expect("the stop");

        assert_eq!(rig.store.puts.load(Ordering::SeqCst), puts);
        assert_eq!(left_over(&rig), [], "a sparse file outlives the discard");
        rig.ltx.set_paged_fleet(false);
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(3, false, false)
            })
            .await
            .expect("the next epoch restores from the bucket");
        assert_eq!(rows(&next.path), [1, 2]);
    });
}

#[test]
fn a_file_that_cannot_be_captured_still_ends_the_stop() {
    run(async {
        let rig = rig();
        evicted(&rig, Retained::Resumable).await;
        let resumed = rig
            .ltx
            .activate(options(1, false, true))
            .await
            .expect("resume");
        // Cut short, as when the disk lost its tail: a capture of it fails.
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&resumed.path)
            .expect("open the database file");
        file.set_len(100).expect("truncate");
        drop(file);
        let puts = rig.store.puts.load(Ordering::SeqCst);

        let stopped = rig.ltx.stop_after_failed_start(CELL, 1, false).await;

        stopped.expect("a stop that captures nothing has nothing to fail");
        assert_eq!(rig.store.puts.load(Ordering::SeqCst), puts);
        assert_eq!(left_over(&rig), []);
    });
}

#[test]
fn a_swap_restart_proves_its_database_and_keeps_nothing() {
    run(async {
        let rig = rig();
        let path = first_lifetime(&rig).await;
        synced(&rig).await;
        write(&path, "INSERT INTO t VALUES (2);");
        let puts = rig.store.puts.load(Ordering::SeqCst);

        rig.ltx
            .stop_after_failed_start(CELL, 1, true)
            .await
            .expect("the proof of a healthy database completes");

        assert!(
            rig.store.puts.load(Ordering::SeqCst) > puts,
            "the rows of the epoch were not proven"
        );
        // Not even the kept copy that an eviction would leave: a copy outside
        // the resident set makes a clean reload give up.
        assert_eq!(left_over(&rig), []);
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("the next epoch restores from the bucket");
        assert_eq!(rows(&next.path), [1, 2]);
    });
}
