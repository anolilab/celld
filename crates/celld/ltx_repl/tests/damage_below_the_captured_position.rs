// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A frame damaged below the captured position is not folded into what the
//! replicator publishes or keeps, and a write after a zeroed log is not
//! acknowledged.
use super::*;
use std::os::unix::fs::FileExt as _;
const FRAME: u64 = 24 + 4096;

async fn bucket_rows(rig: &Rig, sql: &str) -> Result<Vec<i64>, String> {
    let reader = rig_over(rig);
    let restored = reader
        .ltx
        .activate(ActivationOptions {
            took_over: true,
            ..options(3, false, false)
        })
        .await
        .expect("the bucket restores");
    ids(&restored.path, sql)
}

fn ids(path: &Path, sql: &str) -> Result<Vec<i64>, String> {
    let c = rusqlite::Connection::open(path).map_err(|e| e.to_string())?;
    let mut s = c.prepare(sql).map_err(|e| e.to_string())?;
    let rows = s.query_map([], |r| r.get(0)).map_err(|e| e.to_string())?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

fn checkpoint(rig: &Rig, mode: celld_ltx::db::CheckpointMode) -> Result<(), String> {
    let handle = resident(rig, 1);
    let mut replica = handle.replica.lock().unwrap();
    managed_db_mut(&mut replica)
        .unwrap()
        .checkpoint(mode)
        .map_err(|e| e.to_string())
}

/// A write is proven after a checkpoint left one captured frame and that frame
/// was zeroed. An acknowledged write must be in the bucket.
#[test]
fn a_write_after_a_checkpoint_on_a_zeroed_log_is_not_acknowledged_and_lost() {
    run(async {
        let rig = rig();
        let path = first_lifetime(&rig).await;
        synced(&rig).await;
        let object = rusqlite::Connection::open(&path).unwrap();
        checkpoint(&rig, celld_ltx::db::CheckpointMode::Passive).unwrap();
        synced(&rig).await;
        let log = std::fs::OpenOptions::new()
            .write(true)
            .open(Db::wal_path_for_path(&path))
            .unwrap();
        let length = log.metadata().unwrap().len();
        log.write_all_at(&vec![0; (length - 32) as usize], 32)
            .unwrap();
        object.execute_batch("INSERT INTO t VALUES (7);").unwrap();
        let position = resident(&rig, 1).percell_txid.load(Ordering::SeqCst) + 1;
        let proof = rig.ltx.await_durable(CELL, 1, position).await;
        let acknowledged = proof.is_ok();
        eprintln!("proof {proof:?}");
        drop(object);
        let rows = bucket_rows(&rig, "SELECT v FROM t ORDER BY v").await;
        assert!(
            !acknowledged || rows.as_ref().is_ok_and(|r| r.contains(&7)),
            "row 7 was acknowledged and the bucket reads {rows:?}"
        );
    });
}

/// Forty rows, a page each, all captured; the only frame of one is zeroed.
async fn one_page_damaged(rig: &Rig, path: &Path) -> rusqlite::Connection {
    let object = rusqlite::Connection::open(path).unwrap();
    object
        .execute_batch("CREATE TABLE b (v INTEGER PRIMARY KEY, x TEXT);")
        .unwrap();
    for v in 1..=40 {
        object
            .execute(
                "INSERT INTO b VALUES (?1, ?2)",
                rusqlite::params![v, format!("ROW{v:03}").repeat(500)],
            )
            .unwrap();
        synced(rig).await;
    }
    let wal = Db::wal_path_for_path(path);
    let bytes = std::fs::read(&wal).unwrap();
    let log = std::fs::OpenOptions::new().write(true).open(&wal).unwrap();
    let mut damaged = 0;
    for f in 0..(bytes.len() as u64 - 32) / FRAME {
        let at = (32 + f * FRAME) as usize;
        if bytes[at + 24..at + 24 + 4096]
            .windows(6)
            .any(|w| w == b"ROW010")
        {
            log.write_all_at(&[0; 4096], at as u64 + 24).unwrap();
            damaged += 1;
        }
    }
    assert!(damaged > 0);
    object
}

const B: &str = "SELECT v FROM b ORDER BY v";

fn lacks(rows: &Result<Vec<i64>, String>) -> bool {
    rows.as_ref().map_or(true, |r| r.len() < 40)
}

/// The timed or size checkpoint folds the damage into the database, then an
/// eviction publishes its snapshot of it.
#[test]
fn a_damaged_frame_then_a_passive_checkpoint_then_an_eviction() {
    run(async {
        let rig = rig();
        let path = first_lifetime(&rig).await;
        synced(&rig).await;
        let object = one_page_damaged(&rig, &path).await;
        let c = checkpoint(&rig, celld_ltx::db::CheckpointMode::Passive);
        drop(object);
        let e = rig.ltx.evict(CELL, 1, Retained::Nothing, None).await;
        let rows = bucket_rows(&rig, B).await;
        eprintln!("checkpoint {c:?} evict {:?}", e.is_ok());
        assert!(!lacks(&rows), "the bucket reads {rows:?}");
    });
}

/// An eviction that hands off through the L0 chain captures nothing, so it does
/// not read the log; the file it keeps becomes the base of the next epoch.
#[test]
fn a_damaged_frame_then_a_lazy_eviction_then_the_next_epoch() {
    run(async {
        for retained in [Retained::Base, Retained::Resumable] {
            let rig = rig();
            let path = lazy_lifetime(&rig).await;
            synced(&rig).await;
            // Few enough objects for the lazy handoff.
            let object = rusqlite::Connection::open(&path).unwrap();
            object
                .execute_batch("CREATE TABLE b (v INTEGER PRIMARY KEY, x TEXT);")
                .unwrap();
            {
                let tx = object.unchecked_transaction().unwrap();
                for v in 1..=40 {
                    tx.execute(
                        "INSERT INTO b VALUES (?1, ?2)",
                        rusqlite::params![v, format!("ROW{v:03}").repeat(500)],
                    )
                    .unwrap();
                }
                tx.commit().unwrap();
            }
            synced(&rig).await;
            let wal = Db::wal_path_for_path(&path);
            let bytes = std::fs::read(&wal).unwrap();
            let log = std::fs::OpenOptions::new().write(true).open(&wal).unwrap();
            for f in 0..(bytes.len() as u64 - 32) / FRAME {
                let at = (32 + f * FRAME) as usize;
                if bytes[at + 24..at + 24 + 4096]
                    .windows(6)
                    .any(|w| w == b"ROW010")
                {
                    log.write_all_at(&[0; 4096], at as u64 + 24).unwrap();
                }
            }
            drop(object);
            let e = rig.ltx.evict(CELL, 1, retained, None).await;
            let before = {
                let reader = rig_over(&rig);
                let r = reader
                    .ltx
                    .activate(ActivationOptions {
                        took_over: true,
                        ..options(2, false, false)
                    })
                    .await
                    .unwrap();
                ids(&r.path, B)
            };
            let resumed = retained == Retained::Resumable;
            let epoch = if resumed { 1 } else { 2 };
            let next = rig.ltx.activate(options(epoch, false, resumed)).await;
            let Ok(next) = next else {
                eprintln!("{retained:?}: evict {:?}, activation refused", e.is_ok());
                continue;
            };
            write(&next.path, "INSERT INTO t VALUES (9);");
            let s = rig.ltx.sync_wait(CELL, epoch, Duration::from_secs(5)).await;
            let rows = bucket_rows(&rig, B).await;
            eprintln!(
                "{retained:?}: evict {:?}, bucket before {:?}, capture {s:?}, after {:?}",
                e.is_ok(),
                before.map(|r| r.len()),
                rows.as_ref().map(|r| r.len())
            );
            assert!(!lacks(&rows), "{retained:?}: the bucket reads {rows:?}");
        }
    });
}
