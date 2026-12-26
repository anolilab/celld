// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A restart of the log that the replicator's own checkpoint leads to is not a
//! break of the captured position, however SQLite salts the new log, and a log
//! that was damaged in place is, whatever the replicator did before.
#![allow(clippy::disallowed_methods)]
use celld_ltx::db::{internal, CheckpointMode, Db};
use rusqlite::Connection;
use std::os::unix::fs::FileExt as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

const FRAME: u64 = 24 + 4096;

fn open() -> (tempfile::TempDir, Db, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path().join("db.sqlite")).unwrap();
    let app = app(&db);
    app.execute_batch("CREATE TABLE t(v INTEGER, b BLOB); INSERT INTO t VALUES (1, NULL);")
        .unwrap();
    (dir, db, app)
}

/// A connection set up as the object's: WAL, NORMAL, the default autocheckpoint.
fn app(db: &Db) -> Connection {
    let c = Connection::open(db.path()).unwrap();
    c.pragma_update(None, "journal_mode", "WAL").unwrap();
    c.pragma_update(None, "synchronous", "NORMAL").unwrap();
    c.busy_timeout(Duration::from_secs(5)).unwrap();
    c
}

fn salts(db: &Db) -> (u32, u32) {
    let h = internal::read_wal_header(db).unwrap();
    (internal::be_u32(&h[16..]), internal::be_u32(&h[20..]))
}

/// the read lock is released while the passive checkpoint waits for the
/// writer lock. The object restarts the log `n` times and then holds the lock.
fn restarts_while_the_barrier_waits(n: u32) -> Result<(), String> {
    let (_d, mut db, app) = open();
    db.sync().unwrap();
    let before = salts(&db).0;
    let (tx, rx) = mpsc::channel::<()>();
    let (held_tx, held_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let writer = std::thread::spawn(move || {
        go_rx.recv().unwrap();
        for _ in 0..=n {
            app.execute_batch("INSERT INTO t VALUES (2, randomblob(4500000));")
                .unwrap();
        }
        app.execute_batch("BEGIN IMMEDIATE").unwrap();
        held_tx.send(()).unwrap();
        rx.recv().unwrap();
        app.execute_batch("INSERT INTO t VALUES (3, NULL); COMMIT")
            .unwrap();
    });
    let result = internal::checkpoint_passive_with_unlocked_hook(
        &mut db,
        Box::new(move || {
            go_tx.send(()).unwrap();
            held_rx.recv().unwrap();
        }),
    );
    assert!(internal::is_sqlite_busy_error(&result.unwrap_err()));
    tx.send(()).unwrap();
    writer.join().unwrap();
    eprintln!("salt1 moved by {}", salts(&db).0.wrapping_sub(before));
    db.sync().map_err(|e| e.to_string())
}

#[test]
fn a_restart_while_the_barrier_waits_is_not_a_break() {
    restarts_while_the_barrier_waits(1).unwrap();
}

#[test]
fn three_restarts_while_the_barrier_waits_are_not_a_break() {
    restarts_while_the_barrier_waits(3).unwrap();
}

/// the sealing write of a passive checkpoint is busy, the transaction that
/// held the lock rolls back, a capture finds nothing, and the next write
/// restarts the log.
#[test]
fn a_busy_seal_then_a_rollback_then_a_write_is_not_a_break() {
    let (_d, mut db, app) = open();
    db.sync().unwrap();
    let (tx, rx) = mpsc::channel::<()>();
    let (held_tx, held_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let writer = std::thread::spawn(move || {
        go_rx.recv().unwrap();
        app.execute_batch("BEGIN IMMEDIATE").unwrap();
        held_tx.send(()).unwrap();
        rx.recv().unwrap();
        app.execute_batch("ROLLBACK").unwrap();
        app
    });
    let result = internal::checkpoint_passive_with_post_barrier_hook(
        &mut db,
        Box::new(move || {
            go_tx.send(()).unwrap();
            held_rx.recv().unwrap();
        }),
    );
    assert!(internal::is_sqlite_busy_error(&result.unwrap_err()));
    tx.send(()).unwrap();
    let app = writer.join().unwrap();
    db.sync().unwrap();
    app.execute_batch("INSERT INTO t VALUES (4, randomblob(200000))")
        .unwrap();
    db.sync().unwrap();
}

/// a transaction that spilled restarts the log and rolls back; the next
/// first writer is a connection that never restarted it, so its salts are new.
#[test]
fn a_spilled_rollback_before_the_seal_is_not_a_break() {
    let (_d, mut db, app) = open();
    db.sync().unwrap();
    let before = salts(&db);
    let result = internal::checkpoint_passive_with_post_barrier_hook(
        &mut db,
        Box::new(move || {
            app.execute_batch("PRAGMA cache_size=10; BEGIN IMMEDIATE;")
                .unwrap();
            for _ in 0..100 {
                app.execute_batch("INSERT INTO t VALUES (9, randomblob(4000));")
                    .unwrap();
            }
            app.execute_batch("ROLLBACK").unwrap();
        }),
    );
    let after = salts(&db);
    eprintln!("salts {before:x?} -> {after:x?}");
    result.unwrap();
    db.sync().unwrap();
}

/// No hooks: an object that writes 4.5 MB transactions in a loop, and
/// captures as the worker runs them. Counts refusals.
#[test]
#[ignore]
fn a_bulk_writer_is_never_refused() {
    let secs: u64 = std::env::var("SECS").map_or(60, |s| s.parse().unwrap());
    let size: u64 = std::env::var("SIZE").map_or(4_500_000, |s| s.parse().unwrap());
    let (_d, mut db, app) = open();
    db.sync().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(AtomicU64::new(0));
    let writer = {
        let (stop, writes) = (stop.clone(), writes.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                app.execute_batch(&format!(
                    "BEGIN IMMEDIATE; DELETE FROM t WHERE v = 2; \
                     INSERT INTO t VALUES (2, randomblob({size})); COMMIT;"
                ))
                .unwrap();
                writes.fetch_add(1, Ordering::SeqCst);
            }
        })
    };
    let started = Instant::now();
    let (mut captures, mut refused, mut other) = (0u64, 0u64, 0u64);
    let (mut busy, mut max_move, mut last) = (0u64, 0u32, salts(&db).0);
    while started.elapsed() < Duration::from_secs(secs) {
        match db.sync() {
            Ok(()) => {
                captures += 1;
                busy += db.last_sync_timing().checkpoint_busy_errors;
                let now = salts(&db).0;
                max_move = max_move.max(now.wrapping_sub(last));
                last = now;
            }
            Err(celld_ltx::Error::ContinuityBreak(why)) => {
                refused += 1;
                eprintln!("REFUSED after {captures} captures: {why}");
                break;
            }
            Err(e) => {
                other += 1;
                eprintln!("error {e}");
            }
        }
    }
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    eprintln!(
        "writes {} captures {captures} busy {busy} refused {refused} other {other} max salt move {max_move}",
        writes.load(Ordering::SeqCst)
    );
    assert_eq!(refused, 0);
}

fn log(db: &Db) -> std::fs::File {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(db.wal_path())
        .unwrap()
}

/// after a passive checkpoint the captured log is one frame long. Its loss
/// is not seen by the page check, which needs two frames.
#[test]
fn a_write_after_a_zeroed_one_frame_log_is_not_reported_captured() {
    let (_d, mut db, app) = open();
    db.sync().unwrap();
    db.checkpoint(CheckpointMode::Passive).unwrap();
    db.sync().unwrap();
    let before = db.pos().unwrap().txid.0;
    log(&db).write_all_at(&vec![0; FRAME as usize], 32).unwrap();
    app.execute_batch("INSERT INTO t VALUES (5, NULL)").unwrap();
    let result = db.sync();
    let after = db.pos().unwrap().txid.0;
    eprintln!("sync {result:?}, txid {before} -> {after}");
    assert!(
        result.is_err() || after > before,
        "the capture reported success and captured nothing"
    );
}

/// a page of a captured frame is damaged, the object keeps writing, a
/// checkpoint folds the damage into the file, and a snapshot is taken.
fn damaged_frame_then_checkpoint(mode: CheckpointMode) {
    let (_d, mut db, app) = open();
    app.execute_batch("CREATE TABLE k(v INTEGER PRIMARY KEY, b TEXT);")
        .unwrap();
    for v in 1..=200 {
        app.execute_batch(&format!(
            "INSERT INTO k VALUES ({v}, hex(randomblob(500)));"
        ))
        .unwrap();
        db.sync().unwrap();
    }
    let length = std::fs::metadata(db.wal_path()).unwrap().len();
    let frames = (length - 32) / FRAME;
    // The newest frame of an interior leaf: pick the last frame of a page that
    // is not written again.
    let file = log(&db);
    let mut last = std::collections::HashMap::new();
    for f in 0..frames {
        let mut h = [0u8; 4];
        file.read_exact_at(&mut h, 32 + f * FRAME).unwrap();
        last.insert(u32::from_be_bytes(h), f);
    }
    let (page, frame) = last
        .into_iter()
        .filter(|(p, f)| *p > 8 && *f < frames - 20)
        .min()
        .unwrap();
    eprintln!("damage page {page} frame {frame} of {frames}");
    file.write_all_at(&vec![0; 4096], 32 + frame * FRAME + 24)
        .unwrap();
    let step = db.checkpoint(mode).and_then(|()| {
        app.execute_batch("INSERT INTO t VALUES (6, NULL)").unwrap();
        db.sync_final()
    });
    let mut image = Vec::new();
    let snapshot = step.and_then(|()| db.snapshot_to_writer(&mut image).map(|_| ()));
    match snapshot {
        Err(error) => eprintln!("refused: {error}"),
        Ok(()) => {
            let pages = celld_ltx::ltx::decode_file_pages(&image).unwrap();
            let lost = pages
                .iter()
                .any(|(p, data)| *p == page && data.iter().all(|b| *b == 0));
            assert!(
                !lost,
                "the snapshot holds page {page} zeroed: acknowledged rows are gone"
            );
        }
    }
}

#[test]
fn a_damaged_frame_never_reaches_a_snapshot_through_a_passive_checkpoint() {
    damaged_frame_then_checkpoint(CheckpointMode::Passive);
}

#[test]
fn a_damaged_frame_never_reaches_a_snapshot_through_a_truncate_checkpoint() {
    damaged_frame_then_checkpoint(CheckpointMode::Truncate);
}

/// the time of `sync_final` over `sync_before_close` by log size.
#[test]
#[ignore]
fn the_final_check_of_a_large_log_is_bounded() {
    for megabytes in [4u64, 64, 256, 500] {
        let (_d, mut db, app) = open();
        db.min_checkpoint_page_n = u32::MAX;
        db.truncate_page_n = 0;
        for _ in 0..megabytes / 4 {
            app.execute_batch("INSERT INTO t VALUES (2, randomblob(4000000));")
                .unwrap();
            db.sync().unwrap();
        }
        let size = std::fs::metadata(db.wal_path()).unwrap().len() >> 20;
        let t = Instant::now();
        db.sync_before_close().unwrap();
        let plain = t.elapsed();
        let t = Instant::now();
        db.sync_final().unwrap();
        eprintln!(
            "log {size} MiB: before_close {plain:?}, final {:?}",
            t.elapsed()
        );
    }
}

/// No hooks: a small database, a write past the truncate threshold, and an
/// object transaction that begins while that write is captured and holds the
/// writer lock past the 1 s busy timeout of the sealing write.
#[test]
#[ignore]
fn a_long_transaction_after_a_truncate_is_never_refused() {
    let rounds: u64 = std::env::var("ROUNDS").map_or(400, |s| s.parse().unwrap());
    let (mut refused, mut errors) = (0u64, 0u64);
    let mut handles = Vec::new();
    for lane in 0..32u64 {
        handles.push(std::thread::spawn(move || {
            let (_d, mut db, app) = open();
            db.truncate_page_n = 128;
            db.sync().unwrap();
            let (go_tx, go_rx) = mpsc::channel::<u64>();
            let (done_tx, done_rx) = mpsc::channel::<()>();
            let writer = std::thread::spawn(move || {
                while let Ok(delay) = go_rx.recv() {
                    std::thread::sleep(Duration::from_micros(delay));
                    app.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (8, NULL);")
                        .unwrap();
                    std::thread::sleep(Duration::from_millis(1300));
                    app.execute_batch("COMMIT").unwrap();
                    done_tx.send(()).unwrap();
                }
            });
            let side = app_of(&db);
            let (mut refused, mut errors) = (0u64, 0u64);
            for round in 0..rounds / 32 {
                side.execute_batch(
                    "INSERT INTO t VALUES (7, randomblob(600000)); DELETE FROM t WHERE v = 7;",
                )
                .unwrap();
                db.sync().unwrap();
                side.execute_batch("INSERT INTO t VALUES (7, NULL);")
                    .unwrap();
                go_tx.send((round * 7919 + lane * 131) % 25_000).unwrap();
                let t = Instant::now();
                let first = db.sync();
                if round == 3 && lane < 3 {
                    eprintln!("sync with a checkpoint took {:?}", t.elapsed());
                }
                errors += u64::from(first.is_err());
                done_rx.recv().unwrap();
                match db.sync() {
                    Err(celld_ltx::Error::ContinuityBreak(why)) => {
                        refused += 1;
                        if refused == 1 {
                            eprintln!("REFUSED after {first:?}: {why}");
                        }
                        break;
                    }
                    other => other.unwrap(),
                }
            }
            drop(go_tx);
            writer.join().unwrap();
            (refused, errors)
        }));
    }
    for handle in handles {
        let (r, e) = handle.join().unwrap();
        refused += r;
        errors += e;
    }
    eprintln!("busy checkpoints {errors}, refused {refused} of {rounds} rounds");
    assert_eq!(refused, 0);
}

fn app_of(db: &Db) -> Connection {
    app(db)
}

#[derive(Clone, Copy, Debug)]
enum Hurt {
    Emptied,
    HeaderZeroed,
    SaltOverwritten,
    FramesZeroed,
}

fn hurt(db: &Db, how: Hurt) {
    let file = log(db);
    let length = file.metadata().unwrap().len();
    match how {
        Hurt::Emptied => file.set_len(0).unwrap(),
        Hurt::HeaderZeroed => file.write_all_at(&[0; 32], 0).unwrap(),
        Hurt::SaltOverwritten => file.write_all_at(&[0x77; 8], 16).unwrap(),
        Hurt::FramesZeroed => file
            .write_all_at(&vec![0; (length - 32) as usize], 32)
            .unwrap(),
    }
}

/// After a checkpoint of ours that a reader pinned halfway (the log did not
/// restart, and the rows written since live only in the log), a damaged log is
/// not captured, whatever the damage: the allowance for a restart of our own
/// does not cover a log that SQLite did not write.
#[test]
fn a_damaged_log_after_a_pinned_checkpoint_is_not_captured() {
    for how in [
        Hurt::Emptied,
        Hurt::HeaderZeroed,
        Hurt::SaltOverwritten,
        Hurt::FramesZeroed,
    ] {
        let (_d, mut db, app) = open();
        app.execute_batch("INSERT INTO t VALUES (2, NULL); INSERT INTO t VALUES (3, NULL);")
            .unwrap();
        db.sync().unwrap();
        let reader = Connection::open(db.path()).unwrap();
        reader
            .execute_batch("BEGIN; SELECT count(*) FROM t;")
            .unwrap();
        app.execute_batch("INSERT INTO t VALUES (4, NULL); INSERT INTO t VALUES (5, NULL);")
            .unwrap();
        db.sync().unwrap();
        db.checkpoint(CheckpointMode::Passive).unwrap();
        app.execute_batch("INSERT INTO t VALUES (6, NULL);")
            .unwrap();
        db.sync().unwrap();
        let captured = db.pos().unwrap().txid;

        hurt(&db, how);
        let _ = app.execute_batch("INSERT INTO t VALUES (7, NULL);");
        let result = db.sync();

        assert!(result.is_err(), "{how:?}: the capture went on: {result:?}");
        assert_eq!(db.pos().unwrap().txid, captured, "{how:?}: it wrote");
        drop(reader);
    }
}

/// A checkpoint that a reader pinned halfway checks only the frames above what
/// it backfilled; damage there is still found before the next checkpoint folds
/// it into the database.
#[test]
fn damage_above_the_last_backfill_is_found_before_the_next_checkpoint() {
    let (_d, mut db, app) = open();
    app.execute_batch(
        "INSERT INTO t VALUES (2, randomblob(3000)); INSERT INTO t VALUES (3, randomblob(3000));",
    )
    .unwrap();
    db.sync().unwrap();
    let reader = Connection::open(db.path()).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM t;")
        .unwrap();
    app.execute_batch(
        "INSERT INTO t VALUES (4, randomblob(3000)); INSERT INTO t VALUES (5, randomblob(3000));",
    )
    .unwrap();
    db.sync().unwrap();
    db.checkpoint(CheckpointMode::Passive).unwrap();
    app.execute_batch("INSERT INTO t VALUES (6, randomblob(3000));")
        .unwrap();
    db.sync().unwrap();
    // A frame above the last backfill and below the last captured one, which
    // the capture's own page check does not look at.
    let length = log(&db).metadata().unwrap().len();
    let frame = 32 + ((length - 32) / FRAME - 3) * FRAME;
    log(&db).write_all_at(&vec![0; 4096], frame + 24).unwrap();

    let result = db.checkpoint(CheckpointMode::Passive);

    assert!(
        matches!(result, Err(celld_ltx::Error::ContinuityBreak(_))),
        "{result:?}"
    );
    drop(reader);
}

/// A TRUNCATE checkpoint empties the log, and a transaction of the object takes
/// the writer lock before the sealing write, so that write is busy. The
/// transaction spills into the log, a capture runs while it is open (the log
/// holds frames that no commit follows, so the capture takes none), it rolls
/// back, and the object writes again into a log that SQLite salts anew. That
/// restart follows from our checkpoint, and the capture that took no frame
/// must not have ended the allowance for it.
#[test]
fn a_capture_of_spilled_frames_that_roll_back_does_not_end_the_allowance() {
    let (_d, mut db, app) = open();
    app.pragma_update(None, "cache_size", 10).unwrap();
    db.sync().unwrap();
    let app = Arc::new(Mutex::new(app));
    let spill = {
        let app = app.clone();
        Box::new(move || {
            let app = app.lock().unwrap();
            app.execute_batch("BEGIN IMMEDIATE").unwrap();
            for _ in 0..40 {
                app.execute_batch("INSERT INTO t VALUES (2, randomblob(4000))")
                    .unwrap();
            }
        })
    };

    let sealed =
        internal::checkpoint_with_post_barrier_hook(&mut db, CheckpointMode::Truncate, spill);
    assert!(
        sealed.is_err(),
        "the sealing write was not busy: {sealed:?}"
    );
    db.sync()
        .expect("the capture while the transaction is open");
    {
        let app = app.lock().unwrap();
        app.execute_batch("ROLLBACK").unwrap();
        app.execute_batch("INSERT INTO t VALUES (3, NULL)").unwrap();
    }

    let next = db.sync();

    assert!(next.is_ok(), "a healthy cell was refused: {next:?}");
}

struct Schedule(u64);

impl Schedule {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// One healthy schedule: the object writes, spills a transaction into the log
/// and rolls it back or commits it, vacuums, pins the log with a reader, and
/// the replicator captures, checkpoints in every mode and closes and resumes in
/// between. Nothing damages the log, so no capture may be refused, and the
/// handoff snapshot of where it ends reads back. Answers the first failure.
fn healthy_schedule(seed: u64) -> Option<String> {
    let mut schedule = Schedule(seed);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let mut db = Db::open(&path).unwrap();
    if schedule.below(2) == 0 {
        db.truncate_page_n = 30;
    }
    if schedule.below(2) == 0 {
        db.min_checkpoint_page_n = 20;
    }
    let cache = if schedule.below(2) == 0 { 10 } else { -2000 };
    let connect = || {
        let connection = Connection::open(&path).unwrap();
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        connection
            .pragma_update(None, "synchronous", "NORMAL")
            .unwrap();
        connection.pragma_update(None, "cache_size", cache).unwrap();
        connection.busy_timeout(Duration::from_millis(50)).unwrap();
        connection
    };
    let mut app = connect();
    app.execute_batch("CREATE TABLE t(v INTEGER PRIMARY KEY, b BLOB);")
        .unwrap();
    let mut reader: Option<Connection> = None;
    for _ in 0..60 {
        let op = schedule.below(16);
        let size = schedule.below(1000) + 10;
        let result: celld_ltx::Result<()> = match op {
            0..=3 => {
                let row = schedule.below(200);
                let _ = app.execute_batch(&format!(
                    "INSERT OR REPLACE INTO t VALUES ({row}, randomblob({size}))"
                ));
                Ok(())
            }
            4 => {
                let row = schedule.below(200);
                let _ = app.execute_batch(&format!(
                    "INSERT OR REPLACE INTO t VALUES ({row}, randomblob({}))",
                    size * 400
                ));
                Ok(())
            }
            5 => {
                if app.is_autocommit() {
                    let _ = app.execute_batch("BEGIN IMMEDIATE");
                    for i in 0..30 {
                        let _ = app.execute_batch(&format!(
                            "INSERT OR REPLACE INTO t VALUES ({}, randomblob(3000))",
                            300 + i
                        ));
                    }
                }
                Ok(())
            }
            6 | 7 => {
                if !app.is_autocommit() {
                    let _ = app.execute_batch(if op == 6 { "ROLLBACK" } else { "COMMIT" });
                }
                Ok(())
            }
            8 => {
                let _ = app.execute_batch(if schedule.below(2) == 0 {
                    "VACUUM"
                } else {
                    "CREATE TABLE x(v); DROP TABLE x; DELETE FROM t WHERE v > 100"
                });
                Ok(())
            }
            9 => {
                reader = match reader.take() {
                    Some(_) => None,
                    None => {
                        let pinned = connect();
                        let _ = pinned.execute_batch("BEGIN; SELECT count(*) FROM t");
                        Some(pinned)
                    }
                };
                Ok(())
            }
            10..=12 => db.sync(),
            13 => db.checkpoint(
                [
                    CheckpointMode::Passive,
                    CheckpointMode::Truncate,
                    CheckpointMode::Restart,
                    CheckpointMode::Full,
                ][schedule.below(4) as usize],
            ),
            14 => db.sync_final(),
            _ => {
                // A proven close and a resume.
                if !app.is_autocommit() {
                    let _ = app.execute_batch("ROLLBACK");
                }
                reader = None;
                drop(app);
                let proven = db.sync_final();
                if proven.is_ok() && !db.has_uncaptured_changes().unwrap_or(true) {
                    db.close().unwrap();
                    db = Db::open(&path).unwrap();
                    db.allow_snapshot_after_clean_close();
                }
                app = connect();
                proven
            }
        };
        if let Err(celld_ltx::Error::ContinuityBreak(reason)) = result {
            return Some(reason);
        }
    }
    // The handoff snapshot of wherever the schedule ended.
    if !app.is_autocommit() {
        let _ = app.execute_batch("ROLLBACK");
    }
    drop(reader);
    if db.sync().is_ok() && db.sync_final().is_ok() {
        let mut image = Vec::new();
        match db.snapshot_to_writer(&mut image) {
            Ok(_) => {
                if let Err(error) = celld_ltx::ltx::Header::parse(&image)
                    .map(|_| ())
                    .and_then(|()| celld_ltx::ltx::decode_file_pages(&image).map(|_| ()))
                {
                    return Some(format!("the snapshot does not read back: {error}"));
                }
            }
            Err(celld_ltx::Error::ContinuityBreak(reason)) => return Some(reason),
            Err(error) => return Some(format!("the snapshot failed: {error}")),
        }
    }
    None
}

/// Schedules that a healthy cell was refused on before the allowance of a
/// restart that follows our own checkpoint ended only when a capture had taken
/// a committed frame. Each is a spilled transaction that rolls back.
#[test]
fn schedules_that_refused_a_healthy_cell_are_not_refused() {
    let refused: Vec<_> = [
        3627012598553591981,
        5225571230692777517,
        9818768938140794469,
        8092726902593801327,
        9011783060741104013,
        7476966130305822281,
        14110754343017984259,
        18695834245277997,
        11548977140264780565,
        17153721997370524103,
    ]
    .into_iter()
    .filter_map(|seed| healthy_schedule(seed).map(|reason| (seed, reason)))
    .collect();
    assert!(refused.is_empty(), "{refused:?}");
}

/// Random healthy schedules, `CASES` of them from `SEED`.
#[test]
#[ignore]
fn random_healthy_schedules_are_never_refused() {
    let cases: u64 = std::env::var("CASES").map_or(300, |s| s.parse().unwrap());
    let first: u64 = std::env::var("SEED").map_or(1, |s| s.parse().unwrap());
    let refused: Vec<_> = (first..first + cases)
        .map(|n| n.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
        .filter_map(|seed| healthy_schedule(seed).map(|reason| (seed, reason)))
        .collect();
    assert!(refused.is_empty(), "{refused:?}");
}

/// The handoff snapshot of a log that ends in the frames of a transaction that
/// spilled into it and rolled back: no commit follows those frames, and the
/// header of the snapshot must still name a position it can be read back from.
#[test]
fn a_snapshot_of_a_log_that_ends_in_a_rolled_back_transaction_reads_back() {
    let (_d, mut db, app) = open();
    app.pragma_update(None, "cache_size", 10).unwrap();
    app.execute_batch("INSERT INTO t VALUES (1, randomblob(100000));")
        .unwrap();
    db.sync().unwrap();
    let before = std::fs::metadata(db.wal_path()).unwrap().len();
    app.execute_batch("BEGIN IMMEDIATE").unwrap();
    for _ in 0..40 {
        app.execute_batch("INSERT INTO t VALUES (2, randomblob(4000))")
            .unwrap();
    }
    app.execute_batch("ROLLBACK").unwrap();
    drop(app);
    assert!(
        std::fs::metadata(db.wal_path()).unwrap().len() > before + 20 * 4096,
        "the transaction did not spill into the log"
    );
    db.sync_before_close().unwrap();

    let mut image = Vec::new();
    db.snapshot_to_writer(&mut image).unwrap();

    celld_ltx::ltx::Header::parse(&image).expect("the header of the snapshot");
    let pages = celld_ltx::ltx::decode_file_pages(&image).expect("the snapshot");
    assert!(!pages.is_empty());
}
