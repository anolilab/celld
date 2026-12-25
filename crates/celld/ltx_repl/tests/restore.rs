// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A restore that plans against a snapshot an eviction then replaces.

use super::*;
use crate::cell_directory_runs::testing::Swap;

fn snapshot_key(end: u64) -> ObjPath {
    ObjPath::from(format!(
        "{PREFIX}cells/{CELL}/ltx/e1/{:04x}/{}",
        replica::SNAPSHOT_LEVEL,
        celld_ltx::ltx::format_filename(TXID(1), TXID(end))
    ))
}

/// A cell evicted twice at epoch 1, so the bucket holds two snapshots, with
/// the newer one hidden until the first read of the older one. A restore that
/// lists in between plans against the older snapshot, which the owner then
/// replaces with the newer one and deletes.
async fn replaced_between_plan_and_read(rig: &Rig) {
    first_lifetime(rig).await;
    rig.ltx
        .evict(CELL, 1, Retained::Resumable, None)
        .await
        .expect("first eviction");
    let resumed = rig
        .ltx
        .activate(options(1, false, true))
        .await
        .expect("resume");
    write(&resumed.path, "INSERT INTO t VALUES (2);");
    rig.ltx
        .evict(CELL, 1, Retained::Resumable, None)
        .await
        .expect("second eviction");

    let newer = rig
        .store
        .inner
        .get(&snapshot_key(2))
        .await
        .expect("the newer snapshot")
        .bytes()
        .await
        .expect("its bytes");
    rig.store
        .inner
        .delete(&snapshot_key(2))
        .await
        .expect("hide it");
    *rig.store.swap_on_first_get.lock().unwrap() = Some(Swap {
        trigger: snapshot_key(1),
        puts: vec![(snapshot_key(2), newer)],
        deletes: vec![snapshot_key(1)],
    });
}

#[test]
fn a_restore_whose_planned_snapshot_was_replaced_plans_again_and_succeeds() {
    run(async {
        let rig = rig();
        replaced_between_plan_and_read(&rig).await;

        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("the restore plans again from a fresh listing");

        assert_eq!(rows(&next.path), [1, 2]);
    });
}

fn l0_key(txid: u64) -> ObjPath {
    ObjPath::from(format!(
        "{PREFIX}cells/{CELL}/ltx/e1/0000/{}",
        celld_ltx::ltx::format_filename(TXID(txid), TXID(txid))
    ))
}

/// A restore that planned against the L0 objects of an epoch before its
/// snapshot existed, and reads them after the maintenance pass deleted them,
/// plans again from a fresh listing and restores from the snapshot.
#[test]
fn a_restore_planned_against_objects_a_trim_then_deletes_plans_again_and_succeeds() {
    run(async {
        let rig = rig();
        let path = first_lifetime(&rig).await;
        synced(&rig).await;
        write(&path, "INSERT INTO t VALUES (2);");
        synced(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        // The snapshot appears, and the objects it covers go, when the restore
        // first reads one of them.
        let snapshot = rig
            .store
            .inner
            .get(&snapshot_key(2))
            .await
            .expect("the snapshot")
            .bytes()
            .await
            .expect("its bytes");
        rig.store
            .inner
            .delete(&snapshot_key(2))
            .await
            .expect("hide it");
        *rig.store.swap_on_first_get.lock().unwrap() = Some(Swap {
            trigger: l0_key(1),
            puts: vec![(snapshot_key(2), snapshot)],
            deletes: vec![l0_key(1), l0_key(2)],
        });

        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("the restore plans again from a fresh listing");

        assert_eq!(rows(&next.path), [1, 2]);
    });
}

/// The epoch an operator writes into a repaired record: the newest `e<N>`
/// prefix plus 2^20, so an epoch that the lost record named but that shipped
/// nothing is never reused.
const REPAIR_DISTANCE: u64 = 1 << 20;

/// A cell whose newest LTX is at `e7`, woken at the epoch after a repaired
/// record at `7 + 2^20`, restores its data and writes into its own prefix.
#[test]
fn a_restore_at_an_epoch_far_above_the_newest_prefix_restores_the_data_and_wakes() {
    run(async {
        let rig = rig();
        let activated = rig
            .ltx
            .activate(options(7, true, false))
            .await
            .expect("activate at epoch 7");
        write(
            &activated.path,
            "CREATE TABLE t (v INTEGER); INSERT INTO t VALUES (1);",
        );
        keep_snapshot(&rig, 7);
        rig.ltx
            .evict(CELL, 7, Retained::Base, None)
            .await
            .expect("eviction at epoch 7");

        // A replicator that never served the cell, so the restore reads the
        // bucket and no local file of the eviction.
        let rig = rig_over(&rig);
        let woken = 7 + REPAIR_DISTANCE + 1;
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(woken, false, false)
            })
            .await
            .expect("a restore accepts an epoch far above the newest prefix");
        assert_eq!(rows(&next.path), [1]);

        // It wakes: the next write lands under its own epoch and a later
        // restore, above both, reads both rows.
        write(&next.path, "INSERT INTO t VALUES (2);");
        rig.ltx
            .evict(CELL, woken, Retained::Base, None)
            .await
            .expect("eviction at the repaired epoch");
        let again = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(woken + 1, false, false)
            })
            .await
            .expect("the next restore");
        assert_eq!(rows(&again.path), [1, 2]);
    });
}
