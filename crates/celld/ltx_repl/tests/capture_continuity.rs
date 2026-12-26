// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A capture never replaces a captured position by a state that holds less.
//!
//! When the write-ahead log of an open database no longer continues what was
//! captured (overwritten, zeroed or cut short in place), SQLite still reads
//! what precedes the damage. A capture that restarted from a snapshot of that
//! would upload a database that lacks rows the bucket already holds, and the
//! proof of the next write would acknowledge it. Every way a cell is captured
//! must refuse instead, and every legitimate restart of the log must keep
//! working.

use super::*;
use std::os::unix::fs::FileExt as _;

const FRAME: u64 = 24 + 4096;
const HEADER: u64 = 32;
/// The rows every case has acknowledged before its log is damaged.
const ACKED: [i64; 6] = [1, 2, 3, 4, 5, 6];

#[derive(Clone, Copy, Debug)]
enum Damage {
    /// Everything from the last frame on.
    LastFrameOn,
    /// Everything from the middle frame on.
    MiddleOn,
    /// Everything from the first frame on.
    FirstOn,
    /// The header of the last frame alone.
    LastFrameHeader,
    /// The log emptied.
    Emptied,
    /// The log cut to half its length.
    Halved,
    /// The salt in the header of the log overwritten.
    SaltOverwritten,
    /// The header of the log zeroed.
    HeaderZeroed,
    /// The page of one frame in the middle zeroed, the frames after it intact.
    /// The ordinary capture compares only the last frame it consumed.
    MiddleFramePage,
}

const DAMAGES: [Damage; 9] = [
    Damage::LastFrameOn,
    Damage::MiddleOn,
    Damage::FirstOn,
    Damage::LastFrameHeader,
    Damage::Emptied,
    Damage::Halved,
    Damage::SaltOverwritten,
    Damage::HeaderZeroed,
    Damage::MiddleFramePage,
];

/// How the damaged cell is captured.
#[derive(Clone, Copy, Debug)]
enum Capture {
    /// The object keeps writing, and the write waits for its proof.
    RunningObject,
    /// An idle eviction.
    Evict,
    /// A release.
    Release,
    /// The gate a node stop takes for a resident cell.
    NodeStop,
    /// A preserved restart.
    Reload,
}

const CAPTURES: [Capture; 5] = [
    Capture::RunningObject,
    Capture::Evict,
    Capture::Release,
    Capture::NodeStop,
    Capture::Reload,
];

/// A cell whose six rows were each captured, with the object's own connection
/// still open on its database.
async fn six_rows_captured(rig: &Rig) -> (PathBuf, rusqlite::Connection) {
    let path = first_lifetime(rig).await;
    synced(rig).await;
    let object = rusqlite::Connection::open(&path).expect("the object's connection");
    for value in 2..=6 {
        object
            .execute_batch(&format!("INSERT INTO t VALUES ({value});"))
            .expect("write");
        synced(rig).await;
    }
    (path, object)
}

fn damage_log(path: &Path, damage: Damage) {
    let log = Db::wal_path_for_path(path);
    let length = std::fs::metadata(&log).expect("the log").len();
    let frames = (length - HEADER) / FRAME;
    let at = |frame: u64| HEADER + frame * FRAME;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&log)
        .expect("open the log");
    match damage {
        Damage::LastFrameOn => {
            file.write_all_at(&vec![0; (length - at(frames - 1)) as usize], at(frames - 1))
        }
        Damage::MiddleOn => {
            file.write_all_at(&vec![0; (length - at(frames / 2)) as usize], at(frames / 2))
        }
        Damage::FirstOn => file.write_all_at(&vec![0; (length - HEADER) as usize], HEADER),
        Damage::LastFrameHeader => file.write_all_at(&[0; 24], at(frames - 1)),
        Damage::Emptied => file.set_len(0),
        Damage::Halved => file.set_len(length / 2),
        Damage::SaltOverwritten => file.write_all_at(&[0x77; 8], 16),
        Damage::HeaderZeroed => file.write_all_at(&[0; 32], 0),
        Damage::MiddleFramePage => file.write_all_at(&[0; 4096], at(frames / 2) + 24),
    }
    .expect("damage the log");
}

/// The rows a restore from the bucket alone reads, by a replicator that never
/// held the cell.
async fn rows_in_the_bucket(rig: &Rig) -> Vec<i64> {
    let reader = rig_over(rig);
    let restored = reader
        .ltx
        .activate(ActivationOptions {
            took_over: true,
            ..options(2, false, false)
        })
        .await
        .expect("the bucket restores");
    let connection = rusqlite::Connection::open_with_flags(
        &restored.path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .expect("open the restored database");
    connection
        .prepare("SELECT v FROM t ORDER BY v")
        .and_then(|mut statement| {
            statement
                .query_map([], |row| row.get(0))
                .and_then(|rows| rows.collect())
        })
        .unwrap_or_default()
}

async fn capture(rig: &Rig, object: &rusqlite::Connection, how: Capture) {
    match how {
        Capture::RunningObject => {
            let _ = object.execute_batch("INSERT INTO t VALUES (7);");
            let position = {
                let handle = resident(rig, 1);
                let mut replica = handle.replica.lock().unwrap();
                managed_db_mut(&mut replica)
                    .expect("database")
                    .pos()
                    .expect("position")
                    .txid
                    .0
                    + 1
            };
            // Whether the proof fails is the test's to judge by the bucket.
            let _ = rig.ltx.await_durable(CELL, 1, position).await;
        }
        Capture::Evict => {
            let _ = rig.ltx.evict(CELL, 1, Retained::Base, None).await;
        }
        Capture::Release => {
            let _ = rig.ltx.release(CELL, 1).await;
        }
        Capture::NodeStop => {
            let _ = rig.ltx.handoff_gate(CELL, 1, false).await;
        }
        Capture::Reload => {
            let _ = rig.ltx.close_for_reload(CELL, 1).await;
        }
    }
}

/// A checkpoint of the replicator's own: it folds the log into the database,
/// and the log restarts at the next write.
fn checkpoint(rig: &Rig, mode: celld_ltx::db::CheckpointMode) {
    let handle = resident(rig, 1);
    let mut replica = handle.replica.lock().unwrap();
    managed_db_mut(&mut replica)
        .expect("database")
        .checkpoint(mode)
        .expect("checkpoint");
}

/// Every way of capturing a cell whose log was damaged leaves every row it
/// acknowledged in the bucket, with the damage landing after a checkpoint of
/// our own as well: the replicator then accepts a log that restarted, and
/// that must not let damage through.
#[test]
fn a_damaged_log_never_replaces_the_acknowledged_rows() {
    run(async {
        let mut lost = Vec::new();
        for checkpointed in [false, true] {
            for how in CAPTURES {
                for damage in DAMAGES {
                    let rig = rig();
                    let (path, object) = six_rows_captured(&rig).await;
                    if checkpointed {
                        checkpoint(&rig, celld_ltx::db::CheckpointMode::Passive);
                        synced(&rig).await;
                    }
                    damage_log(&path, damage);
                    capture(&rig, &object, how).await;
                    let rows = rows_in_the_bucket(&rig).await;
                    if !ACKED.iter().all(|row| rows.contains(row)) {
                        lost.push(format!(
                            "{how:?} with the log {damage:?} (own checkpoint: {checkpointed}): \
                             the bucket reads {rows:?}"
                        ));
                    }
                }
            }
        }
        assert!(
            lost.is_empty(),
            "acknowledged rows left the bucket:\n{}",
            lost.join("\n")
        );
    });
}

/// The core knows the root of a facet, not the stream of its database: a
/// refusal of the stream is reported as the root's.
#[test]
fn a_refused_facet_is_reported_as_its_root() {
    use crate::ltx_repl::root_of_stream;
    assert_eq!(root_of_stream("Class:id"), "Class:id");
    assert_eq!(
        root_of_stream("Class:id/facets/00112233445566778899aabbccddeeff"),
        "Class:id"
    );
    assert_eq!(
        root_of_stream(
            "Class:id/facets/00112233445566778899aabbccddeeff/facets/ffeeddccbbaa99887766554433221100"
        ),
        "Class:id"
    );
}

/// A capture refused for the log is reported once, and the proof of the write
/// that asked fails at once instead of at its deadline.
#[test]
fn a_refused_capture_fails_the_proof_at_once() {
    run(async {
        let rig = rig();
        let (path, object) = six_rows_captured(&rig).await;
        damage_log(&path, Damage::LastFrameOn);
        object
            .execute_batch("INSERT INTO t VALUES (7);")
            .expect("the object's write");
        let position = {
            let handle = resident(&rig, 1);
            let mut replica = handle.replica.lock().unwrap();
            managed_db_mut(&mut replica)
                .expect("database")
                .pos()
                .expect("position")
                .txid
                .0
                + 1
        };
        let puts = rig.store.puts.load(Ordering::SeqCst);
        let started = std::time::Instant::now();

        let proof = rig.ltx.await_durable(CELL, 1, position).await;

        assert!(proof.is_err(), "the write was acknowledged: {proof:?}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the proof waited for its deadline"
        );
        assert_eq!(rig.store.puts.load(Ordering::SeqCst), puts);
        assert!(resident(&rig, 1).continuity_broken.load(Ordering::SeqCst));
    });
}

/// The legitimate breaks of the log, which must keep working, each with no
/// request to the bucket beyond the upload: the first
/// capture of a lineage restarts from a snapshot, and so does the first
/// capture after a close that left no log. Everything else continues.
mod legitimate {
    use super::*;

    fn snapshot_of_last_capture(rig: &Rig, epoch: u64) -> (bool, u8) {
        let handle = resident(rig, epoch);
        let mut replica = handle.replica.lock().unwrap();
        let timing = managed_db_mut(&mut replica)
            .expect("database")
            .last_sync_timing();
        (timing.snapshot, timing.snapshot_reason)
    }

    /// One capture. The check of the log is local: a capture asks the bucket
    /// for nothing but the one object it writes.
    async fn captured(rig: &Rig, epoch: u64) -> (bool, u8) {
        let store = &rig.store;
        let reads = |store: &crate::cell_directory_runs::testing::Counting| {
            [
                store.lists.load(Ordering::SeqCst),
                store.whole_gets.load(Ordering::SeqCst),
                store.ranged_gets.load(Ordering::SeqCst),
                store.heads.load(Ordering::SeqCst),
            ]
        };
        let (requests, puts, before) = (
            store.requests.load(Ordering::SeqCst),
            store.puts.load(Ordering::SeqCst),
            reads(store),
        );
        let outcome = rig.ltx.sync_wait(CELL, epoch, Duration::from_secs(5)).await;
        assert!(matches!(outcome, SyncWait::Durable), "{outcome:?}");
        assert_eq!(
            store.requests.load(Ordering::SeqCst) - requests,
            store.puts.load(Ordering::SeqCst) - puts,
            "a capture made a request that is not its upload"
        );
        assert_eq!(reads(store), before);
        snapshot_of_last_capture(rig, epoch)
    }

    fn app(path: &Path, sql: &str) {
        rusqlite::Connection::open(path)
            .expect("open")
            .execute_batch(sql)
            .expect("write");
    }

    #[test]
    fn the_first_capture_of_a_lineage_is_a_snapshot_and_the_rest_continue() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            assert_eq!(captured(&rig, 1).await, (true, 1));
            app(&path, "INSERT INTO t VALUES (2);");
            assert_eq!(captured(&rig, 1).await, (false, 0));
        });
    }

    #[test]
    fn the_first_capture_after_a_resume_may_restart_and_the_rest_continue() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            synced(&rig).await;
            app(&path, "INSERT INTO t VALUES (2);");
            synced(&rig).await;
            rig.ltx
                .evict(CELL, 1, Retained::Resumable, None)
                .await
                .expect("eviction");
            let resumed = rig
                .ltx
                .activate(options(1, false, true))
                .await
                .expect("resume");
            // The close left no log, so the first capture finds it shorter
            // than the captured position.
            assert_eq!(captured(&rig, 1).await, (true, 2));
            app(&resumed.path, "INSERT INTO t VALUES (3);");
            assert_eq!(captured(&rig, 1).await, (false, 0));
        });
    }

    #[test]
    fn a_resume_after_a_preserved_restart_captures_the_same_way() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            synced(&rig).await;
            app(&path, "INSERT INTO t VALUES (2);");
            rig.ltx.close_for_reload(CELL, 1).await.expect("reload");
            let resumed = rig
                .ltx
                .activate(options(1, false, true))
                .await
                .expect("resume");
            assert_eq!(captured(&rig, 1).await, (true, 2));
            app(&resumed.path, "INSERT INTO t VALUES (3);");
            assert_eq!(captured(&rig, 1).await, (false, 0));
        });
    }

    #[test]
    fn a_checkpoint_of_the_database_continues_the_log() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            captured(&rig, 1).await;
            for mode in [
                celld_ltx::db::CheckpointMode::Passive,
                celld_ltx::db::CheckpointMode::Full,
                celld_ltx::db::CheckpointMode::Restart,
                celld_ltx::db::CheckpointMode::Truncate,
            ] {
                app(&path, "INSERT INTO t VALUES (2);");
                captured(&rig, 1).await;
                {
                    let handle = resident(&rig, 1);
                    let mut replica = handle.replica.lock().unwrap();
                    managed_db_mut(&mut replica)
                        .expect("database")
                        .checkpoint(mode)
                        .expect("checkpoint");
                }
                assert_eq!(captured(&rig, 1).await, (false, 0), "after {mode:?}");
                app(&path, "INSERT INTO t VALUES (3);");
                assert_eq!(
                    captured(&rig, 1).await,
                    (false, 0),
                    "after {mode:?} and a write"
                );
            }
        });
    }

    /// The object's connection cannot restart the log while the replica holds
    /// its read lock, so a checkpoint it asks for leaves the capture alone.
    #[test]
    fn a_checkpoint_the_object_asks_for_continues_the_log() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            captured(&rig, 1).await;
            for mode in ["PASSIVE", "FULL", "RESTART", "TRUNCATE"] {
                app(&path, "INSERT INTO t VALUES (2);");
                app(&path, &format!("PRAGMA wal_checkpoint({mode});"));
                app(&path, "INSERT INTO t VALUES (3);");
                assert_eq!(captured(&rig, 1).await, (false, 0), "after {mode}");
            }
        });
    }

    #[test]
    fn a_burst_of_writes_between_captures_continues_the_log() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            captured(&rig, 1).await;
            let object = rusqlite::Connection::open(&path).expect("open");
            object
                .execute_batch("CREATE TABLE big (b BLOB);")
                .expect("create");
            for _ in 0..1500 {
                object
                    .execute("INSERT INTO big VALUES (zeroblob(4000))", [])
                    .expect("write");
            }
            assert_eq!(captured(&rig, 1).await, (false, 0));
        });
    }

    #[test]
    fn the_first_capture_of_a_restored_epoch_is_a_snapshot_and_the_rest_continue() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            synced(&rig).await;
            app(&path, "INSERT INTO t VALUES (2);");
            synced(&rig).await;
            rig.ltx
                .evict(CELL, 1, Retained::Base, None)
                .await
                .expect("eviction");
            let restored = rig
                .ltx
                .activate(ActivationOptions {
                    took_over: true,
                    ..options(2, false, false)
                })
                .await
                .expect("restore");
            assert_eq!(captured(&rig, 2).await, (true, 1));
            app(&restored.path, "INSERT INTO t VALUES (3);");
            assert_eq!(captured(&rig, 2).await, (false, 0));
        });
    }

    #[test]
    fn a_paged_epoch_continues_from_its_cut() {
        run(async {
            let rig = rig();
            rig.ltx.set_paged_fleet(true);
            rig.ltx.paged_min_bytes.store(0, Ordering::Relaxed);
            let path = first_lifetime(&rig).await;
            synced(&rig).await;
            app(&path, "INSERT INTO t VALUES (2);");
            synced(&rig).await;
            rig.ltx
                .evict(CELL, 1, Retained::Nothing, None)
                .await
                .expect("eviction");
            let paged = rig
                .ltx
                .activate(ActivationOptions {
                    took_over: true,
                    ..options(2, false, false)
                })
                .await
                .expect("restore");
            assert!(resident(&rig, 2).paged_vfs.is_some());
            assert_eq!(captured(&rig, 2).await, (false, 0));
            app(&paged.path, "INSERT INTO t VALUES (3);");
            assert_eq!(captured(&rig, 2).await, (false, 0));
        });
    }

    #[test]
    fn a_missing_local_l0_file_does_not_stop_the_capture() {
        run(async {
            let rig = rig();
            let path = first_lifetime(&rig).await;
            captured(&rig, 1).await;
            for value in 2..=4 {
                app(&path, &format!("INSERT INTO t VALUES ({value});"));
                captured(&rig, 1).await;
            }
            let directory =
                celld_ltx::ltx_level_dir(&Db::meta_path_for_path(&path).to_string_lossy(), 0);
            let mut files: Vec<_> = std::fs::read_dir(directory)
                .expect("the L0 directory")
                .flatten()
                .map(|entry| entry.path())
                .collect();
            files.sort();
            std::fs::remove_file(files.last().expect("a file")).expect("remove");
            app(&path, "INSERT INTO t VALUES (5);");
            captured(&rig, 1).await;
        });
    }
}
