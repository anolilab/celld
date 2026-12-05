// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Live-named epoch directories that a newer epoch supersedes are removed at
//! an activation and by the boot sweep, and nothing a wake still needs is.

use super::*;

fn plant_live(rig: &Rig, cell: &str, epoch: u64) {
    let db = rig.ltx.db_path(cell, epoch);
    std::fs::create_dir_all(db.parent().unwrap()).expect("epoch directory");
    std::fs::write(&db, b"image").expect("live database");
}

fn plant_evicted(rig: &Rig, cell: &str, epoch: u64) {
    let db = rig.ltx.db_path(cell, epoch);
    std::fs::create_dir_all(db.parent().unwrap()).expect("epoch directory");
    std::fs::write(db.with_extension("evicted"), b"image").expect("preserved copy");
}

fn present(rig: &Rig, cell: &str, epoch: u64) -> bool {
    rig.ltx.db_path(cell, epoch).parent().unwrap().exists()
}

#[test]
fn an_activation_removes_the_older_live_epochs_of_its_cell() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1);
        plant_live(&rig, CELL, 2);
        plant_live(&rig, "other", 1);

        rig.ltx
            .activate(options(3, true, false))
            .await
            .expect("activate");

        assert!(!present(&rig, CELL, 1), "e1 is superseded");
        assert!(!present(&rig, CELL, 2), "e2 is superseded");
        assert!(present(&rig, CELL, 3), "the new epoch stays");
        assert!(present(&rig, "other", 1), "another cell is not touched");
    });
}

#[test]
fn an_activation_keeps_an_older_epoch_this_process_still_holds() {
    run(async {
        let rig = rig();
        rig.ltx
            .activate(options(1, true, false))
            .await
            .expect("first epoch");
        rig.ltx
            .activate(options(2, true, false))
            .await
            .expect("second epoch");

        assert!(
            present(&rig, CELL, 1),
            "a resident epoch keeps its files until its own eviction"
        );
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2), 0);
    });
}

#[test]
fn an_activation_keeps_a_preserved_copy_of_an_older_epoch() {
    run(async {
        let rig = rig();
        plant_evicted(&rig, CELL, 2);

        rig.ltx
            .activate(options(3, true, false))
            .await
            .expect("activate");

        assert!(
            rig.ltx.db_path(CELL, 2).with_extension("evicted").exists(),
            "the preserved copy is the next epoch's local base, not a live image"
        );
    });
}

#[test]
fn the_boot_sweep_keeps_the_newest_live_epoch_of_each_cell() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1);
        plant_live(&rig, CELL, 2);
        plant_live(&rig, "sole", 4);
        plant_live(&rig, "mixed", 1);
        plant_evicted(&rig, "mixed", 2);

        assert_eq!(rig.ltx.prune_superseded_epochs_all(), 1);

        assert!(!present(&rig, CELL, 1));
        assert!(present(&rig, CELL, 2), "the newest live epoch stays");
        assert!(present(&rig, "sole", 4), "a lone epoch stays");
        assert!(
            present(&rig, "mixed", 1) && present(&rig, "mixed", 2),
            "the sweep ranks live epochs only and never removes a preserved copy"
        );
        assert_eq!(
            rig.ltx.prune_superseded_epochs_all(),
            0,
            "a second sweep is a no-op"
        );
    });
}

#[test]
fn a_clean_reload_inventory_survives_the_boot_sweep() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 5);
        plant_live(&rig, "facet", 5);
        let keep: std::collections::BTreeSet<_> =
            [(CELL.to_owned(), 5), ("facet".to_owned(), 5)].into();
        assert_eq!(rig.ltx.prune_stale_live(&keep).expect("prune"), 0);

        // The next process starts and sweeps before it resumes anything.
        assert_eq!(rig.ltx.prune_superseded_epochs_all(), 0);
        assert!(present(&rig, CELL, 5));
        assert!(present(&rig, "facet", 5));
    });
}
