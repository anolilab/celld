// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! The paged VFS keeps an exact, cut-relative hydration count that stays
//! cheap to read: a walk of the whole cut per faulted read made the fill of a
//! large cell quadratic in its size and held the hydration mutex for the
//! length of each walk.

#![allow(clippy::disallowed_methods)] // Test tempfiles live outside the injected filesystem.

use celld_ltx::error::Result;
use celld_ltx::ltx::lock_pgno;
use celld_ltx::paged_vfs::{
    hydration, open_connection, register_paged_vfs, unregister_paged_vfs, Hydrator, PageReader,
};
use rusqlite::ffi;
use std::os::raw::c_int;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A synthetic cut: every page holds its own number, served in runs.
struct TestReader {
    page_size: u32,
    commit: u32,
    run_len: u32,
    faults: AtomicU64,
}

impl TestReader {
    fn new(page_size: u32, commit: u32, run_len: u32) -> Self {
        Self {
            page_size,
            commit,
            run_len,
            faults: AtomicU64::new(0),
        }
    }

    fn page(&self, pgno: u32) -> Vec<u8> {
        let mut page = vec![0u8; self.page_size as usize];
        page[..4].copy_from_slice(&pgno.to_le_bytes());
        page
    }
}

impl PageReader for TestReader {
    fn page_size(&self) -> u32 {
        self.page_size
    }

    fn commit(&self) -> u32 {
        self.commit
    }

    fn read_run(&self, pgno: u32) -> Result<Vec<(u32, Vec<u8>)>> {
        self.faults.fetch_add(1, Ordering::Relaxed);
        if pgno == lock_pgno(self.page_size) {
            // Served with content like any in-cut page: the write extends the
            // sparse file, and the mark stays uncounted.
            return Ok(vec![(pgno, self.page(pgno))]);
        }
        if pgno > self.commit {
            return Ok(Vec::new());
        }
        Ok((pgno..(pgno + self.run_len).min(self.commit + 1))
            .map(|p| (p, self.page(p)))
            .collect())
    }

    fn faults(&self) -> u64 {
        self.faults.load(Ordering::Relaxed)
    }
}

fn register(name: &str, path: &Path, reader: TestReader) -> Arc<TestReader> {
    std::fs::write(path, []).expect("empty sparse file");
    // Grow past the cut the way a checkpoint-grown file would: reads past the
    // commit resolve from these holes instead of failing.
    let grown = 2 * u64::from(reader.commit) * u64::from(reader.page_size);
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open sparse file")
        .set_len(grown)
        .expect("grow sparse file");
    let reader = Arc::new(reader);
    register_paged_vfs(name, None, path, reader.clone()).expect("register");
    reader
}

fn counted(name: &str) -> u32 {
    hydration(name).expect("hydration").hydrated
}

/// Borrow the live main-db file of a connection opened through the VFS.
fn main_file(conn: &rusqlite::Connection) -> *mut ffi::sqlite3_file {
    let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
    let rc = unsafe {
        ffi::sqlite3_file_control(
            conn.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_FILE_POINTER,
            (&mut file as *mut *mut ffi::sqlite3_file).cast(),
        )
    };
    assert_eq!(rc, ffi::SQLITE_OK, "file pointer");
    assert!(!file.is_null());
    file
}

fn raw_read(file: *mut ffi::sqlite3_file, pgno: u32, page_size: u32) -> Vec<u8> {
    let mut page = vec![0u8; page_size as usize];
    let rc = unsafe {
        let read = (*(*file).pMethods).xRead.expect("xRead");
        read(
            file,
            page.as_mut_ptr().cast(),
            page_size as c_int,
            (i64::from(pgno) - 1) * i64::from(page_size),
        )
    };
    assert_eq!(rc, ffi::SQLITE_OK, "raw read of page {pgno}");
    page
}

fn raw_write(file: *mut ffi::sqlite3_file, pgno: u32, page: &[u8], page_size: u32) {
    let rc = unsafe {
        let write = (*(*file).pMethods).xWrite.expect("xWrite");
        write(
            file,
            page.as_ptr().cast(),
            page.len() as c_int,
            (i64::from(pgno) - 1) * i64::from(page_size),
        )
    };
    assert_eq!(rc, ffi::SQLITE_OK, "raw write of page {pgno}");
}

fn raw_truncate(file: *mut ffi::sqlite3_file, bytes: i64) {
    let rc = unsafe {
        let truncate = (*(*file).pMethods).xTruncate.expect("xTruncate");
        truncate(file, bytes)
    };
    assert_eq!(rc, ffi::SQLITE_OK, "truncate to {bytes}");
}

fn open_conn(path: &Path, vfs: &str) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags_and_vfs(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        vfs,
    )
    .expect("open through the paged vfs")
}

fn page_no(page: &[u8]) -> u32 {
    u32::from_le_bytes(page[..4].try_into().expect("four content bytes"))
}

/// The count stays exact through foreground faults, background faults,
/// writes, lock-page and past-cut marks, duplicates, and truncate/regrow.
#[test]
fn hydration_count_is_exact_through_every_mutation() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("exact.sqlite");
    let name = "test-paged-exact";
    let (page_size, commit, run_len) = (1024, 64, 4);
    let reader = register(name, &path, TestReader::new(page_size, commit, run_len));
    let lock = lock_pgno(page_size);
    assert!(lock > commit, "the lock page sits past this cut");

    let conn = open_conn(&path, name);
    let file = main_file(&conn);
    // Opening the database faults page 1 for its header.
    assert_eq!(reader.faults(), 1, "open faults the header run once");
    assert_eq!(counted(name), 4, "the header run covers pages 1..=4");

    // Foreground faults, one run at a time; the second read of a held page
    // must not fault or count again.
    let faults_before = reader.faults();
    for pgno in [5u32, 6, 7] {
        let page = raw_read(file, pgno, page_size);
        assert_eq!(page_no(&page), pgno, "filled from the cut");
    }
    assert_eq!(reader.faults(), faults_before + 1, "one run faults once");
    assert_eq!(counted(name), 8, "two runs of four faulted");
    raw_read(file, 5, page_size);
    assert_eq!(
        reader.faults(),
        faults_before + 1,
        "a held page never re-faults"
    );
    assert_eq!(counted(name), 8, "a duplicate read does not count again");

    // The lock page resolves with content but without counting, and a
    // past-cut page resolves from the holes the pre-sized file holds.
    raw_read(file, lock, page_size);
    raw_read(file, commit + 9, page_size);
    assert_eq!(counted(name), 8, "neither mark counts");

    // Foreground writes mark their range.
    let mut written = reader.page(20);
    written[4] = 0xA5;
    raw_write(file, 20, &written, page_size);
    raw_write(file, 21, &reader.page(21), page_size);
    assert_eq!(counted(name), 10, "two written pages count");
    assert_eq!(&raw_read(file, 20, page_size)[..5], &[20u8, 0, 0, 0, 0xA5]);

    // A fault run skips pages that already hold newer bytes.
    let mut written31 = reader.page(31);
    written31[4] = 0xB7;
    raw_write(file, 31, &written31, page_size);
    assert_eq!(counted(name), 11);
    raw_read(file, 30, page_size);
    assert_eq!(counted(name), 14, "the run around page 31 adds 30, 32, 33");
    assert_eq!(
        raw_read(file, 31, page_size)[4],
        0xB7,
        "writes win over fault runs"
    );

    // Truncation forgets pages past the new size, including counted ones;
    // regrowth faults and writes them afresh.
    raw_truncate(file, 16 * i64::from(page_size));
    assert_eq!(counted(name), 8, "only the two fault runs survive");
    raw_write(file, 40, &reader.page(40), page_size);
    assert_eq!(counted(name), 9, "regrow by write");
    raw_read(file, 50, page_size);
    assert_eq!(counted(name), 13, "regrow by fault");

    // A background hydrator step faults like a foreground read.
    drop(conn);
    let mut hydrator = Hydrator::open(name, &path).expect("hydrator");
    while !hydration(name).expect("hydration").complete() {
        let before = counted(name);
        let after = hydrator.step(8).expect("step").hydrated;
        assert!(after >= before, "the count never goes down on a fill step");
        assert!(after <= commit, "the count never passes the cut");
    }
    assert_eq!(counted(name), commit, "the cut fills completely");
    unregister_paged_vfs(name).expect("unregister");
}

/// A 128K-page cut with one-page runs fills to completion inside a deadline.
/// Each faulted read used to walk the whole cut, which made this shape
/// quadratic (minutes); it is linear now.
#[test]
fn hydrator_fill_is_linear_in_the_cut() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("whale.sqlite");
    let name = "test-paged-whale";
    let (page_size, commit) = (1024, 131_072);
    let reader = register(name, &path, TestReader::new(page_size, commit, 1));
    let total = commit - u32::from(lock_pgno(page_size) <= commit);
    let mut hydrator = Hydrator::open(name, &path).expect("hydrator");
    let started = std::time::Instant::now();
    let deadline = std::time::Duration::from_secs(30);
    loop {
        if hydration(name).expect("hydration").complete() {
            break;
        }
        assert!(
            started.elapsed() < deadline,
            "the fill is not linear: still faulting after {deadline:?}"
        );
        hydrator.step(4096).expect("step");
    }
    let done = hydration(name).expect("hydration");
    assert_eq!(done.hydrated, total, "every cut page is held");
    assert_eq!(done.hydrated, done.total);
    assert_eq!(reader.faults(), u64::from(total), "each page faulted once");
    unregister_paged_vfs(name).expect("unregister");
}

/// A cell can close at any moment of its background fill: while the hydrator
/// opens the file, between two pages of a step, while another connection opens,
/// and while another thread reads the count. Each of them uses the registration that the close ends, so its
/// memory lives until the last of them is done, and is freed then.
#[test]
fn a_registration_can_end_while_its_hydrator_opens_and_steps() {
    let dir = tempfile::tempdir().expect("temp dir");
    for round in 0..3_000_u32 {
        let path = dir.path().join(format!("{round}.sqlite"));
        let name = format!("test-paged-close-{round}");
        let reader = register(&name, &path, TestReader::new(1024, 64, 1));
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                let Ok(mut hydrator) = Hydrator::open(&name, &path) else {
                    return;
                };
                while hydrator.step(1).is_ok_and(|held| !held.complete()) {}
            });
            scope.spawn(|| {
                start.wait();
                while hydration(&name).is_some_and(|held| !held.complete()) {}
            });
            scope.spawn(|| {
                start.wait();
                let flags = rusqlite::OpenFlags::default();
                while open_connection(&path, flags, &name).is_ok() {}
            });
            start.wait();
            for _ in 0..(round % 100) * 20 {
                std::hint::spin_loop();
            }
            unregister_paged_vfs(&name).expect("unregister");
        });
        assert!(hydration(&name).is_none(), "the name is gone");
        assert_eq!(Arc::strong_count(&reader), 1, "the registration is freed");
        std::fs::remove_file(&path).expect("remove the file");
    }
}

/// Serves an ordinary database as the cut, read from a copy of its file.
struct FileReader(Vec<u8>);

impl PageReader for FileReader {
    fn page_size(&self) -> u32 {
        4096
    }

    fn commit(&self) -> u32 {
        (self.0.len() / 4096) as u32
    }

    fn read_run(&self, pgno: u32) -> Result<Vec<(u32, Vec<u8>)>> {
        let start = (pgno as usize - 1) * 4096;
        Ok(self
            .0
            .get(start..start + 4096)
            .map(|page| (pgno, page.to_vec()))
            .into_iter()
            .collect())
    }
}

/// A connection outlives the name it was opened by: it reads pages it has not
/// seen, writes, and deletes its log at the close, all through the registration,
/// which goes with the connection's last file.
#[test]
fn an_open_connection_keeps_its_registration_until_it_closes() {
    let dir = tempfile::tempdir().expect("temp dir");
    let source = dir.path().join("source.sqlite");
    let made = rusqlite::Connection::open(&source).expect("source");
    made.execute_batch(
        "PRAGMA page_size=4096; CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
         INSERT INTO t SELECT i, zeroblob(1000) FROM n;",
    )
    .expect("fill");
    drop(made);
    let reader = Arc::new(FileReader(std::fs::read(&source).expect("read")));

    let path = dir.path().join("cell.sqlite");
    let name = "test-paged-outlives";
    register_paged_vfs(name, None, &path, reader.clone()).expect("register");
    let conn = open_connection(&path, rusqlite::OpenFlags::default(), name).expect("open");
    conn.pragma_update(None, "journal_mode", "WAL")
        .expect("wal");
    unregister_paged_vfs(name).expect("unregister");
    assert!(
        Arc::strong_count(&reader) > 1,
        "the connection still uses it"
    );
    let rows = |conn: &rusqlite::Connection| -> i64 {
        conn.query_row("SELECT count(*) FROM t WHERE length(v) = 1000", [], |row| {
            row.get(0)
        })
        .expect("count")
    };
    assert_eq!(rows(&conn), 200);
    conn.execute("INSERT INTO t(v) VALUES (zeroblob(1000))", [])
        .expect("write");
    assert_eq!(rows(&conn), 201);
    conn.close().expect("close");
    assert_eq!(
        Arc::strong_count(&reader),
        1,
        "and it goes with the connection"
    );
}

/// One name is one registration, and a connection without a file, which would
/// not keep it alive, is refused.
#[test]
fn a_name_is_registered_once_and_opens_only_files() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("once.sqlite");
    let name = "test-paged-once";
    let first = register(name, &path, TestReader::new(1024, 8, 1));
    let second: Arc<TestReader> = Arc::new(TestReader::new(1024, 8, 1));
    assert!(register_paged_vfs(name, None, &path, second.clone()).is_err());
    assert_eq!(Arc::strong_count(&second), 1, "the refused one is freed");
    for no_file in [":memory:", "", "file::memory:"] {
        let flags = rusqlite::OpenFlags::default();
        assert!(
            open_connection(Path::new(no_file), flags, name).is_err(),
            "{no_file:?}"
        );
    }
    unregister_paged_vfs(name).expect("unregister");
    assert!(hydration(name).is_none());
    assert_eq!(Arc::strong_count(&first), 1);
}
