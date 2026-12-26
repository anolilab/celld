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

/// The write-ahead log of the open database, damaged in place while the
/// replica holds it, after every row was captured. The proof of a swap restart
/// must neither upload what SQLite makes of it nor pass: its snapshot would
/// replace the acknowledged rows.
mod damaged_log {
    use super::*;
    use std::os::unix::fs::FileExt as _;

    const FRAME: u64 = 24 + 4096;
    const HEADER: u64 = 32;

    /// Where in the log to damage, as a frame counted from the first.
    enum Damage {
        /// Everything from the last frame on.
        LastFrameOn,
        /// Everything from the middle frame on.
        MiddleOn,
        /// Everything from the first frame on.
        FirstOn,
        /// The header of the last frame alone.
        LastFrameHeader,
        /// The log cut short in place, keeping this many frames of its
        /// length (a quarter, a half, three quarters, all but one, none). The
        /// last capture reached the end of the log, so a shorter log looks like
        /// a checkpoint of our own, except that the salts did not move.
        CutTo(u64, u64),
        /// The log cut to its header, or to nothing.
        CutToHeader,
        CutToNothing,
        /// The header of the log zeroed.
        HeaderZeroed,
    }

    async fn proving_a_damaged_log(damage: Damage) {
        let rig = rig();
        let path = first_lifetime(&rig).await;
        synced(&rig).await;
        for value in 2..=6 {
            write(&path, &format!("INSERT INTO t VALUES ({value});"));
            synced(&rig).await;
        }
        let log = Db::wal_path_for_path(&path);
        let length = std::fs::metadata(&log).expect("the log").len();
        let frames = (length - HEADER) / FRAME;
        assert!(frames >= 4, "the log holds {frames} frames");
        let frame_at = |frame: u64| HEADER + frame * FRAME;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&log)
            .expect("open the log");
        match damage {
            Damage::LastFrameOn => {
                let at = frame_at(frames - 1);
                file.write_all_at(&vec![0; (length - at) as usize], at)
            }
            Damage::MiddleOn => {
                let at = frame_at(frames / 2);
                file.write_all_at(&vec![0; (length - at) as usize], at)
            }
            Damage::FirstOn => file.write_all_at(&vec![0; (length - HEADER) as usize], HEADER),
            Damage::LastFrameHeader => file.write_all_at(&[0; 24], frame_at(frames - 1)),
            Damage::CutTo(numerator, denominator) => {
                file.set_len(frame_at(frames * numerator / denominator))
            }
            Damage::CutToHeader => file.set_len(HEADER),
            Damage::CutToNothing => file.set_len(0),
            Damage::HeaderZeroed => file.write_all_at(&[0; 32], 0),
        }
        .expect("damage the log");
        drop(file);
        let puts = rig.store.puts.load(Ordering::SeqCst);

        let proved = rig.ltx.stop_after_failed_start(CELL, 1, true).await;

        assert_eq!(
            rig.store.puts.load(Ordering::SeqCst),
            puts,
            "the proof uploaded what a damaged log makes of the database"
        );
        let error = proved.expect_err("the proof passed over a log it could not continue");
        // Retrying cannot change the answer, so the stop is told to give up.
        assert!(
            error
                .downcast_ref::<crate::replication::ProofRefused>()
                .is_some(),
            "{error:#}"
        );
        // The background worker captures the same open handle until the stop
        // that follows removes it, and its capture must not take the door the
        // proof was refused at.
        let background = rig.ltx.sync_wait(CELL, 1, Duration::from_secs(5)).await;
        assert!(
            matches!(background, SyncWait::Failed),
            "a capture of the handle restarted from a snapshot"
        );
        assert_eq!(rig.store.puts.load(Ordering::SeqCst), puts);
        // The stop goes on as a discard, once the proof has given up.
        rig.ltx
            .stop_after_failed_start(CELL, 1, false)
            .await
            .expect("the discard");
        assert_eq!(rig.store.puts.load(Ordering::SeqCst), puts);
        assert_eq!(left_over(&rig), []);
        // Nothing was lost: the bucket still holds every row that was
        // captured, and a restore at the next epoch reads them.
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("the next epoch restores from the bucket");
        assert_eq!(rows(&next.path), [1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn a_log_damaged_from_its_last_frame_fails_the_proof() {
        run(proving_a_damaged_log(Damage::LastFrameOn));
    }

    #[test]
    fn a_log_damaged_from_its_middle_fails_the_proof() {
        run(proving_a_damaged_log(Damage::MiddleOn));
    }

    #[test]
    fn a_log_damaged_from_its_first_frame_fails_the_proof() {
        run(proving_a_damaged_log(Damage::FirstOn));
    }

    #[test]
    fn a_log_whose_last_frame_header_is_damaged_fails_the_proof() {
        run(proving_a_damaged_log(Damage::LastFrameHeader));
    }

    #[test]
    fn a_log_cut_to_a_quarter_fails_the_proof() {
        run(proving_a_damaged_log(Damage::CutTo(1, 4)));
    }

    #[test]
    fn a_log_cut_to_a_half_fails_the_proof() {
        run(proving_a_damaged_log(Damage::CutTo(1, 2)));
    }

    #[test]
    fn a_log_cut_to_three_quarters_fails_the_proof() {
        run(proving_a_damaged_log(Damage::CutTo(3, 4)));
    }

    #[test]
    fn a_log_cut_by_its_last_frame_fails_the_proof() {
        run(proving_a_damaged_log(Damage::CutTo(11, 12)));
    }

    #[test]
    fn a_log_cut_to_its_header_fails_the_proof() {
        run(proving_a_damaged_log(Damage::CutToHeader));
    }

    #[test]
    fn a_log_cut_to_nothing_fails_the_proof() {
        run(proving_a_damaged_log(Damage::CutToNothing));
    }

    #[test]
    fn a_log_whose_header_is_zeroed_fails_the_proof() {
        run(proving_a_damaged_log(Damage::HeaderZeroed));
    }

    /// A frame committed after the last capture was never acknowledged. Its
    /// damage costs that row, and nothing that the bucket holds: the proof finds
    /// a commit it cannot read and fails, and the cell restarts from the bucket.
    #[test]
    fn a_damaged_frame_past_the_last_capture_costs_only_its_own_row() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            synced(&rig).await;
            write(&path, "INSERT INTO t VALUES (2);");
            synced(&rig).await;
            write(&path, "INSERT INTO t VALUES (3);");
            let log = Db::wal_path_for_path(&path);
            let length = std::fs::metadata(&log).expect("the log").len();
            let at = HEADER + ((length - HEADER) / FRAME - 1) * FRAME;
            std::fs::OpenOptions::new()
                .write(true)
                .open(&log)
                .expect("open the log")
                .write_all_at(&vec![0; (length - at) as usize], at)
                .expect("damage the log");

            let puts = rig.store.puts.load(Ordering::SeqCst);

            let proved = rig.ltx.stop_after_failed_start(CELL, 1, true).await;

            assert_eq!(
                rig.store.puts.load(Ordering::SeqCst),
                puts,
                "the proof uploaded what a damaged log makes of the database"
            );
            let error = proved.expect_err("the proof passed over a commit it could not read");
            assert!(
                error
                    .downcast_ref::<crate::replication::ProofRefused>()
                    .is_some(),
                "{error:#}"
            );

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
}

/// A proof that cannot reach the bucket is retried until its deadline and then
/// given up. The stop that goes on without it must leave what the fleet
/// acknowledged and the bucket lacks as an undrained tail: the next activation
/// folds it before it restores, and without the entry those rows are gone.
#[test]
fn a_proof_that_gave_up_leaves_what_was_acknowledged_as_an_undrained_tail() {
    run(async {
        let rig = rig();
        let path = first_lifetime(&rig).await;
        synced(&rig).await;
        write(&path, "INSERT INTO t VALUES (2);");
        let position = position(&rig, 1);
        resident(&rig, 1)
            .shipped_txid
            .fetch_max(position, Ordering::SeqCst);
        rig.store.down.store(true, Ordering::SeqCst);

        let proved = rig.ltx.stop_after_failed_start(CELL, 1, true).await;

        assert!(proved.is_err(), "the bucket is down");
        assert!(
            rig.ltx.is_resident(CELL, 1),
            "a failed proof keeps the database for the retry"
        );
        assert!(!rig.ltx.dirty_tails.lock().unwrap().contains_key(CELL));

        rig.ltx
            .stop_after_failed_start(CELL, 1, false)
            .await
            .expect("the discard that follows the deadline");

        assert!(
            rig.ltx.dirty_tails.lock().unwrap().contains_key(CELL),
            "what the fleet acknowledged is no longer recorded anywhere"
        );
        assert_eq!(left_over(&rig), []);
    });
}
