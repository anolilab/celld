// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A cell evicted and woken at its own epoch, against an in-memory bucket.

// The tests look at the files an eviction leaves and edit them from the
// outside, so they are not part of the execution boundary that the
// disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::cell_directory_runs::testing::Counting;
use celld_ltx::object_store::path::Path as ObjPath;
use celld_ltx::object_store::PutPayload;

mod capture_continuity;
mod close;
mod compaction;
mod confirm;
mod damage_below_the_captured_position;
mod failed_start;
mod gate;
mod l0_retention;
mod lazy;
mod prune_epochs;
mod restore;
mod retained;
mod spilled_rollback;
mod standing;
mod trim;

const CELL: &str = "cell";
const PREFIX: &str = "fleet/";

fn run(future: impl std::future::Future<Output = ()>) {
    crate::asyncrt::install_test_host_runtime().block_on(future)
}

struct Rig {
    ltx: LtxRepl,
    store: Arc<Counting>,
    _directory: tempfile::TempDir,
}

fn rig() -> Rig {
    rig_with(None)
}

fn rig_with(compaction: Option<CompactionConfig>) -> Rig {
    rig_on(compaction, production_ltx_host())
}

fn rig_on(compaction: Option<CompactionConfig>, host: LtxHost) -> Rig {
    rig_configured(compaction, host, None)
}

/// A rig whose epoch GC runs with `grace_ms`, or does not run at all.
fn rig_with_retention(grace_ms: Option<u64>) -> Rig {
    rig_configured(None, production_ltx_host(), grace_ms)
}

fn rig_configured(
    compaction: Option<CompactionConfig>,
    host: LtxHost,
    epoch_gc_grace_ms: Option<u64>,
) -> Rig {
    // The trim follows epoch GC here; `rig_with_retention_only` is epoch GC
    // without it.
    rig_with_settings(
        compaction,
        host,
        epoch_gc_grace_ms,
        epoch_gc_grace_ms.is_some(),
    )
}

/// A rig whose epoch GC runs with `grace_ms` and whose trim of superseded
/// objects is off, as with `CELLD_LTX_RETENTION_SECS` alone.
fn rig_with_retention_only(grace_ms: Option<u64>) -> Rig {
    rig_with_settings(None, production_ltx_host(), grace_ms, false)
}

fn rig_with_settings(
    compaction: Option<CompactionConfig>,
    host: LtxHost,
    epoch_gc_grace_ms: Option<u64>,
    trim_superseded: bool,
) -> Rig {
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = Arc::new(Counting::default());
    let ltx = LtxRepl::assemble(
        directory.path(),
        store.clone(),
        TimestampMetadataKey::Litestream,
        "bucket".to_string(),
        PREFIX.to_string(),
        None,
        "us-east-1".to_string(),
        None,
        compaction,
        // The sync loop runs only when a test asks for a durability pass.
        3_600_000,
        host,
        5_000,
        LtxConfig {
            epoch_gc_grace_ms,
            trim_superseded,
            ..LtxConfig::from_lookup(|_| Ok(None))
        },
        None,
        None,
    );
    Rig {
        ltx,
        store,
        _directory: directory,
    }
}

/// A replicator that never served the cell, over the same bucket.
fn rig_over(rig: &Rig) -> Rig {
    let directory = tempfile::tempdir().expect("temporary directory");
    let ltx = LtxRepl::assemble(
        directory.path(),
        rig.store.clone(),
        TimestampMetadataKey::Litestream,
        "bucket".to_string(),
        PREFIX.to_string(),
        None,
        "us-east-1".to_string(),
        None,
        None,
        3_600_000,
        production_ltx_host(),
        5_000,
        LtxConfig::from_lookup(|_| Ok(None)),
        None,
        None,
    );
    Rig {
        ltx,
        store: rig.store.clone(),
        _directory: directory,
    }
}

fn options(epoch: u64, fresh: bool, resume_local: bool) -> ActivationOptions<'static> {
    ActivationOptions {
        cell: CELL,
        epoch,
        fresh,
        took_over: false,
        resume_local,
        prior: None,
    }
}

fn write(path: &Path, sql: &str) {
    let connection = rusqlite::Connection::open(path).expect("open the cell database");
    connection.execute_batch(sql).expect("write");
}

fn rows(path: &Path) -> Vec<i64> {
    let connection =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open the restored database");
    let mut statement = connection
        .prepare("SELECT v FROM t ORDER BY v")
        .expect("prepare");
    statement
        .query_map([], |row| row.get(0))
        .expect("query")
        .map(|row| row.expect("row"))
        .collect()
}

/// The position the open database has captured, after its writes.
fn position(rig: &Rig, epoch: u64) -> u64 {
    let handle = rig
        .ltx
        .cells
        .lock()
        .unwrap()
        .get(&(CELL.to_string(), epoch))
        .cloned()
        .expect("resident handle");
    let mut replica = handle.replica.lock().unwrap();
    let db = managed_db_mut(&mut replica).expect("open database");
    db.sync().expect("capture");
    db.pos().expect("position").txid.0
}

async fn put_empty(rig: &Rig, epoch: u64, level: i32, min: u64, max: u64) {
    let key = format!(
        "{PREFIX}cells/{CELL}/ltx/e{epoch}/{level:04x}/{}",
        celld_ltx::ltx::format_filename(TXID(min), TXID(max))
    );
    rig.store
        .put(&ObjPath::from(key), PutPayload::from_static(b"x"))
        .await
        .expect("put");
}

/// Wait for the rows written so far to reach the bucket's per-cell layout.
async fn synced(rig: &Rig) {
    assert!(matches!(
        rig.ltx.sync_wait(CELL, 1, Duration::from_secs(10)).await,
        SyncWait::Durable
    ));
}

/// Await every background trim handed off so far. The spawn counts the trim
/// before `evict` returns, and the last task to finish wakes waiters, so this
/// needs no sleep and no polling.
async fn trim_idle(rig: &Rig) {
    loop {
        // Register as a waiter before looking at the count, so a trim that
        // finishes in between is not missed.
        let changed = rig.ltx.trim_changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if rig.ltx.trim_inflight.load(Ordering::SeqCst) == 0 {
            return;
        }
        changed.await;
    }
}

/// The maintenance pass that deletes superseded objects, with the ownership
/// record naming this node, and then the deletes it started.
async fn trim_as_owner(rig: &Rig) {
    rig.ltx.trim_superseded(0, |_, _| async { Ok(true) }).await;
    trim_idle(rig).await;
}

fn live(rig: &Rig, epoch: u64) -> PathBuf {
    rig.ltx.db_path(CELL, epoch)
}

fn evicted(rig: &Rig, epoch: u64) -> PathBuf {
    live(rig, epoch).with_extension("evicted")
}

fn meta(rig: &Rig, epoch: u64) -> PathBuf {
    Db::meta_path_for_path(live(rig, epoch))
}

/// The first lifetime of the cell, with its database created and one row
/// written. Its journal is padded past the lazy handoff's bound, so the
/// eviction of this cell publishes the snapshot that most tests look at;
/// `lazy_lifetime` leaves the journal as the uploads made it.
async fn first_lifetime(rig: &Rig) -> PathBuf {
    let path = lazy_lifetime(rig).await;
    keep_snapshot(rig, 1);
    path
}

async fn lazy_lifetime(rig: &Rig) -> PathBuf {
    let activated = rig
        .ltx
        .activate(options(1, true, false))
        .await
        .expect("activate");
    write(
        &activated.path,
        "CREATE TABLE t (v INTEGER); INSERT INTO t VALUES (1);",
    );
    activated.path
}

/// Make the lazy handoff keep its snapshot for the cell's eviction: journal
/// more objects than the policy allows. The padded keys name txids no
/// transaction reaches, so the trim leaves them alone.
fn keep_snapshot(rig: &Rig, epoch: u64) {
    let handle = resident(rig, epoch);
    for _ in 0..=celld_logic::handoff::HANDOFF_CHAIN_MAX_OBJECTS {
        note_epoch_upload(&handle, 0, 1 << 40, 1 << 40);
    }
}

const EVERY_ROW: CompactionConfig = CompactionConfig {
    min_txids: 1,
    min_bytes: u64::MAX,
    concurrency: 1,
};

fn resident(rig: &Rig, epoch: u64) -> CellHandle {
    rig.ltx
        .cells
        .lock()
        .unwrap()
        .get(&(CELL.to_string(), epoch))
        .cloned()
        .expect("resident handle")
}

async fn level(rig: &Rig, epoch: u64, level: i32) -> Vec<(u64, u64)> {
    rig.ltx
        .client_for(CELL, epoch)
        .ltx_files(level, TXID(0))
        .await
        .expect("list")
        .iter()
        .map(|file| (file.min_txid.0, file.max_txid.0))
        .collect()
}

/// One round on the resident handle. A queued round of the same handle can
/// have folded the rows already, so the caller checks the level and not
/// whether this round was the one that advanced it.
async fn round(rig: &Rig, epoch: u64) {
    let outcome = compact_cell(
        resident(rig, epoch),
        asyncrt::mono_ms(),
        "test",
        false,
        None,
    )
    .await;
    assert!(
        matches!(
            outcome,
            CompactionOutcome::Advanced | CompactionOutcome::Current
        ),
        "the round {outcome:?}"
    );
}

#[test]
fn raw_l0_upload_passes_a_closed_gate_only_inside_a_predecessor_repair() {
    run(async {
        let hold: &'static crate::registry_seed::GateHold =
            Box::leak(Box::new(crate::registry_seed::GateHold::new()));
        hold.require();
        let gated: Arc<dyn celld_ltx::object_store::ObjectStore> =
            Arc::new(crate::registry_seed::GatedStore::new(
                Arc::new(celld_ltx::object_store::memory::InMemory::new()),
                PREFIX.to_owned(),
                hold,
            ));
        let directory = tempfile::tempdir().expect("temporary directory");
        let ltx = LtxRepl::assemble(
            directory.path(),
            gated,
            TimestampMetadataKey::Litestream,
            "bucket".to_string(),
            PREFIX.to_string(),
            None,
            "us-east-1".to_string(),
            None,
            None,
            3_600_000,
            production_ltx_host(),
            5_000,
            LtxConfig::from_lookup(|_| Ok(None)),
            None,
            None,
        );
        let header = celld_ltx::ltx::Header {
            min_txid: TXID(1),
            max_txid: TXID(1),
            ..Default::default()
        };
        let bytes = header.marshal();

        // A sweep or cold-route recovery is not the boot's predecessor repair.
        let swept = crate::asyncrt::timeout(
            Duration::from_millis(150),
            ltx.upload_raw_l0(CELL, 1, 1, 1, &bytes),
        )
        .await;
        assert!(
            swept.is_err(),
            "a raw L0 upload outside a repair waits for the gate"
        );

        crate::asyncrt::timeout(
            Duration::from_secs(2),
            crate::registry_seed::repairing_predecessor(ltx.upload_raw_l0(CELL, 1, 2, 2, &bytes)),
        )
        .await
        .expect("a predecessor repair does not wait for the gate")
        .unwrap();
        assert!(hold.is_pending(), "the gate itself is still closed");
    });
}
