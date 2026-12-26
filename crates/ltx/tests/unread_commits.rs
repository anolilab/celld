// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A capture that began after a commit has read the frame of that commit, or it
//! fails: SQLite publishes the index of its last committed frame, and a frame at
//! or below it that the capture cannot read is damaged. Nothing is
//! acknowledged on a capture that did not read it.
#![allow(clippy::disallowed_methods)]

use celld_ltx::db::{internal, Db};
use celld_ltx::Error;
use rusqlite::Connection;
use std::os::unix::fs::FileExt as _;
use std::time::Duration;

const FRAME: u64 = 24 + 4096;

fn open() -> (tempfile::TempDir, Db, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path().join("db.sqlite")).unwrap();
    let app = Connection::open(db.path()).unwrap();
    app.pragma_update(None, "journal_mode", "WAL").unwrap();
    app.pragma_update(None, "synchronous", "NORMAL").unwrap();
    app.busy_timeout(Duration::from_secs(5)).unwrap();
    app.execute_batch("CREATE TABLE t(v INTEGER PRIMARY KEY, b BLOB);")
        .unwrap();
    (dir, db, app)
}

fn put(app: &Connection, row: i64) {
    app.execute_batch(&format!("INSERT INTO t VALUES ({row}, randomblob(3000));"))
        .unwrap();
}

fn log_frames(db: &Db) -> u64 {
    (std::fs::metadata(db.wal_path()).unwrap().len() - 32) / FRAME
}

/// Zero the page of frame `index` (counted from 0) of the log.
fn zero_frame(db: &Db, index: u64) {
    std::fs::OpenOptions::new()
        .write(true)
        .open(db.wal_path())
        .unwrap()
        .write_all_at(&[0; 4096], 32 + index * FRAME + 24)
        .unwrap();
}

fn is_break<T: std::fmt::Debug>(result: &celld_ltx::Result<T>) -> bool {
    matches!(result, Err(Error::ContinuityBreak(_)))
}

/// The header of the wal-index, as the code reads it, names the last committed
/// frame and the salts of the log: on a log that ends in a commit, and on one
/// that ends in the frames of a transaction that rolled back.
#[test]
fn the_published_log_is_the_last_commit_and_the_salts_of_the_log() {
    let (_dir, db, app) = open();
    app.pragma_update(None, "cache_size", 10).unwrap();
    put(&app, 1);
    let log = std::fs::read(db.wal_path()).unwrap();
    let (committed, salt) = internal::published_log(&db).expect("the wal-index");
    assert_eq!(u64::from(committed), log_frames(&db));
    assert_eq!(salt, log[16..24]);

    app.execute_batch("BEGIN IMMEDIATE").unwrap();
    for row in 100..140 {
        put(&app, row);
    }
    assert!(
        log_frames(&db) > u64::from(committed) + 10,
        "it did not spill"
    );
    app.execute_batch("ROLLBACK").unwrap();
    let (after, _) = internal::published_log(&db).expect("the wal-index");
    assert_eq!(
        after, committed,
        "the frames of the rolled-back transaction"
    );
}

/// A frame of a commit that the capture has not read, damaged below the
/// frames that follow it, is not a log with nothing new in it.
#[test]
fn a_damaged_frame_of_an_uncaptured_commit_fails_the_capture() {
    let (_dir, mut db, app) = open();
    put(&app, 1);
    db.sync().unwrap();
    let captured = db.pos().unwrap().txid;
    let first_new = log_frames(&db);
    put(&app, 2);
    put(&app, 3);
    zero_frame(&db, first_new);

    let result = db.sync();

    assert!(is_break(&result), "{result:?}");
    // What was captured before is untouched.
    assert!(db.pos().unwrap().txid >= captured);
}

/// The same when the damaged frame is the last one, the case of a log that is
/// damaged as soon as it is written.
#[test]
fn a_damaged_last_frame_of_an_uncaptured_commit_fails_the_capture() {
    let (_dir, mut db, app) = open();
    put(&app, 1);
    db.sync().unwrap();
    put(&app, 2);
    zero_frame(&db, log_frames(&db) - 1);

    let result = db.sync();

    assert!(is_break(&result), "{result:?}");
}

/// A log whose first frame is damaged, with nothing captured from it yet: the
/// situation of a cell that was restored and wrote at once.
#[test]
fn a_damaged_first_frame_of_a_log_with_no_capture_from_it_fails_the_capture() {
    let (_dir, mut db, app) = open();
    put(&app, 1);
    db.sync().unwrap();
    db.checkpoint(celld_ltx::db::CheckpointMode::Truncate).ok();
    db.sync().unwrap();
    let before = log_frames(&db);
    put(&app, 2);
    put(&app, 3);
    zero_frame(&db, before);

    let result = db.sync();

    assert!(is_break(&result), "{result:?}");
}

/// A commit that lands between the moment the capture asks what SQLite has
/// published and the moment it reads the log is read by it, and is no break.
#[test]
fn a_commit_that_lands_while_the_capture_runs_is_no_break() {
    let (_dir, mut db, app) = open();
    put(&app, 1);
    db.sync().unwrap();
    put(&app, 2);
    let app = std::sync::Arc::new(std::sync::Mutex::new(app));
    let lander = app.clone();

    let result = internal::sync_with_verify_hook(&mut db, move || {
        put(&lander.lock().unwrap(), 3);
    });

    assert!(result.is_ok(), "{result:?}");
    // The commit that landed is captured by the next capture.
    db.sync().unwrap();
    assert!(!db.has_uncaptured_changes().unwrap());
}

/// A commit that was published and that the capture cannot read is uncaptured,
/// not clean.
#[test]
fn a_damaged_commit_is_not_taken_for_a_clean_database() {
    let (_dir, mut db, app) = open();
    put(&app, 1);
    db.sync().unwrap();
    put(&app, 2);
    // The header of the frame, which makes it look like bytes that a restart of
    // the log left behind.
    let last = log_frames(&db) - 1;
    std::fs::OpenOptions::new()
        .write(true)
        .open(db.wal_path())
        .unwrap()
        .write_all_at(&[0; 24], 32 + last * FRAME)
        .unwrap();

    assert!(db.has_uncaptured_changes().unwrap());
}

/// The frames of one transaction that spilled into the log: any of them
/// damaged, the last of them the commit, fails the capture.
#[test]
fn a_damaged_frame_of_a_transaction_that_spilled_fails_the_capture() {
    for damaged in [0, 5, u64::MAX] {
        let (_dir, mut db, app) = open();
        app.pragma_update(None, "cache_size", 10).unwrap();
        put(&app, 1);
        db.sync().unwrap();
        let first = log_frames(&db);
        app.execute_batch("BEGIN IMMEDIATE").unwrap();
        for row in 100..140 {
            put(&app, row);
        }
        app.execute_batch("COMMIT").unwrap();
        let frames = log_frames(&db) - first;
        assert!(frames > 10, "it did not spill: {frames} frames");
        zero_frame(&db, first + damaged.min(frames - 1));

        let result = db.sync();

        assert!(is_break(&result), "frame {damaged}: {result:?}");
    }
}

/// A group of writes that one capture covers: the damage of one write in the
/// middle of the group is as much a break as that of the last.
#[test]
fn a_damaged_write_in_the_middle_of_a_group_fails_the_capture() {
    let (_dir, mut db, app) = open();
    put(&app, 1);
    db.sync().unwrap();
    let first = log_frames(&db);
    for row in 2..6 {
        put(&app, row);
    }
    zero_frame(&db, first + 1);

    let result = db.sync();

    assert!(is_break(&result), "{result:?}");
}

/// A checkpoint that runs between the commit and the capture copies the frames
/// into the database file, but the capture is of the log: the damaged frame
/// still ends in a break, here or at the capture after it.
#[test]
fn a_checkpoint_between_the_commit_and_the_capture_does_not_hide_the_damage() {
    let (_dir, mut db, app) = open();
    put(&app, 1);
    db.sync().unwrap();
    put(&app, 2);
    app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    zero_frame(&db, log_frames(&db) - 1);

    let result = db.sync();

    assert!(is_break(&result), "{result:?}");
}

/// The same checkpoint with a healthy log is no break, and is captured: the
/// frames that were copied are still in the log until it restarts.
#[test]
fn a_checkpoint_between_the_commit_and_the_capture_of_a_healthy_log_is_no_break() {
    let (_dir, mut db, app) = open();
    put(&app, 1);
    db.sync().unwrap();
    put(&app, 2);
    app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    put(&app, 3);

    let result = db.sync();

    assert!(result.is_ok(), "{result:?}");
    assert!(!db.has_uncaptured_changes().unwrap());
}

/// A log that restarts has new salts and starts from frame 1 again, so its
/// index of the last commit is a small number against a captured offset that is
/// far past it. The salts say it is another log: no false break, and the
/// frames of the new log are owed all the same.
#[test]
fn a_log_that_restarted_is_compared_by_its_salts_not_by_its_length() {
    let (_dir, mut db, app) = open();
    for row in 1..20 {
        put(&app, row);
    }
    db.sync().unwrap();
    let (before, salt) = internal::published_log(&db).expect("the wal-index");
    db.checkpoint(celld_ltx::db::CheckpointMode::Truncate).ok();
    db.sync().unwrap();
    put(&app, 100);
    let (after, new_salt) = internal::published_log(&db).expect("the wal-index");
    assert!(
        after < before,
        "the log did not restart: {after} >= {before}"
    );
    assert_ne!(new_salt, salt, "the salts of a restarted log are new");

    let healthy = db.sync();
    assert!(healthy.is_ok(), "a restarted log was refused: {healthy:?}");

    put(&app, 101);
    zero_frame(&db, log_frames(&db) - 1);
    let damaged = db.sync();
    assert!(is_break(&damaged), "{damaged:?}");
}
