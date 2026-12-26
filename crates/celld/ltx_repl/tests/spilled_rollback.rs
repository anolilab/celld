// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A transaction that spilled into the write-ahead log and rolled back leaves
//! frames that no commit follows. The eviction that follows publishes its
//! handoff snapshot all the same, and the snapshot restores.

use super::*;

/// The log holds the frames of a rolled-back transaction after the last commit,
/// and an eviction that needs a snapshot takes one: it returns, and the bucket
/// holds exactly one snapshot, which restores every row.
#[test]
fn an_eviction_after_a_rolled_back_spill_publishes_one_snapshot() {
    run(async {
        let rig = rig();
        let path = first_lifetime(&rig).await;
        synced(&rig).await;
        let object = rusqlite::Connection::open(&path).expect("the object's connection");
        object
            .pragma_update(None, "cache_size", 10)
            .expect("a small cache, so the transaction spills");
        for value in 2..=20 {
            object
                .execute_batch(&format!("INSERT INTO t VALUES ({value});"))
                .expect("write");
            synced(&rig).await;
        }
        let before = std::fs::metadata(Db::wal_path_for_path(&path))
            .expect("the log")
            .len();
        object.execute_batch("BEGIN IMMEDIATE").expect("begin");
        for _ in 0..40 {
            object
                .execute_batch("INSERT INTO t SELECT randomblob(4000) FROM (SELECT 1);")
                .expect("spill");
        }
        object.execute_batch("ROLLBACK").expect("rollback");
        drop(object);
        assert!(
            std::fs::metadata(Db::wal_path_for_path(&path))
                .expect("the log")
                .len()
                > before + 20 * 4096,
            "the transaction did not spill into the log"
        );

        let evicted = rig.ltx.evict(CELL, 1, Retained::Nothing, None).await;

        evicted.expect("the eviction");
        assert_eq!(level(&rig, 1, 9).await.len(), 1, "one snapshot");
        let reader = rig_over(&rig);
        let restored = reader
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("the bucket restores");
        assert_eq!(rows(&restored.path), (1..=20).collect::<Vec<_>>());
    });
}
