// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A fold into L1 frees the local L0 files it covered, never one that a local
//! reader or a later wake still needs.

use super::*;

fn l0_files(rig: &Rig, epoch: u64) -> Vec<u64> {
    let dir = celld_ltx::ltx_level_dir(&meta(rig, epoch).to_string_lossy(), 0);
    let mut maxes: Vec<u64> = std::fs::read_dir(dir)
        .expect("the L0 directory")
        .filter_map(|entry| {
            let name = entry.expect("entry").file_name();
            celld_ltx::ltx::parse_filename(&name.to_string_lossy())
                .ok()
                .map(|(_, max)| max.0)
        })
        .collect();
    maxes.sort_unstable();
    maxes
}

/// A resident cell with `rows` synced rows, each its own transaction.
async fn synced_rows(rig: &Rig, rows: i64) {
    first_lifetime(rig).await;
    synced(rig).await;
    for value in 2..=rows {
        write(&live(rig, 1), &format!("INSERT INTO t VALUES ({value});"));
        synced(rig).await;
    }
}

#[test]
fn a_fold_deletes_the_local_l0_files_it_covered_and_keeps_the_newest() {
    run(async {
        let rig = rig_with(Some(EVERY_ROW));
        synced_rows(&rig, 4).await;
        round(&rig, 1).await;

        let top = position(&rig, 1);
        assert_eq!(level(&rig, 1, 1).await.last().map(|file| file.1), Some(top));
        assert_eq!(
            l0_files(&rig, 1),
            [top],
            "only the newest L0 file stays after the fold"
        );

        // Capture and upload carry on from the kept file.
        write(&live(&rig, 1), "INSERT INTO t VALUES (5);");
        synced(&rig).await;
        round(&rig, 1).await;
        let top = position(&rig, 1);
        assert_eq!(level(&rig, 1, 1).await.last().map(|file| file.1), Some(top));
        assert_eq!(l0_files(&rig, 1), [top]);
    });
}

#[test]
fn retention_stops_at_the_replica_position_and_the_durable_watermark() {
    run(async {
        let rig = rig_with(Some(EVERY_ROW));
        first_lifetime(&rig).await;
        // Capture four transactions locally, with nothing uploaded.
        for value in 2..=4 {
            position(&rig, 1);
            write(&live(&rig, 1), &format!("INSERT INTO t VALUES ({value});"));
        }
        let top = position(&rig, 1);
        assert_eq!(l0_files(&rig, 1).len() as u64, top);
        let handle = resident(&rig, 1);

        // A fold that ran ahead of both watermarks (a bundle can hold rows the
        // per-cell prefix does not) deletes nothing.
        retain_local_l0(&handle, top).await;
        assert_eq!(l0_files(&rig, 1).len() as u64, top, "replica position is 0");

        // The replica has uploaded through top - 1, but a bundle has not
        // credited anything: the durable watermark still holds the files.
        handle
            .replica
            .lock()
            .unwrap()
            .as_mut()
            .expect("open replica")
            .seed_pos(Pos::new(TXID(top - 1), 0));
        retain_local_l0(&handle, top).await;
        assert_eq!(
            l0_files(&rig, 1).len() as u64,
            top,
            "durable watermark is 0"
        );

        // Both watermarks past a file: it goes, and the newest stays.
        handle.durable_txid.store(top - 1, Ordering::SeqCst);
        retain_local_l0(&handle, top).await;
        assert_eq!(l0_files(&rig, 1), [top]);
    });
}

#[test]
fn a_cell_resumes_after_its_l0_files_were_freed() {
    run(async {
        let rig = rig_with(Some(EVERY_ROW));
        synced_rows(&rig, 3).await;
        round(&rig, 1).await;
        assert_eq!(l0_files(&rig, 1).len(), 1);

        // A kept database wake continues the same epoch.
        rig.ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("eviction");
        let resumed = rig
            .ltx
            .activate(options(1, false, true))
            .await
            .expect("resume after eviction");
        write(&resumed.path, "INSERT INTO t VALUES (4);");
        synced(&rig).await;
        round(&rig, 1).await;

        // A clean reload keeps the live database and its metadata.
        rig.ltx.close_for_reload(CELL, 1).await.expect("reload");
        rig.ltx
            .activate(options(1, false, true))
            .await
            .expect("resume after reload");
        write(&live(&rig, 1), "INSERT INTO t VALUES (5);");
        synced(&rig).await;
        round(&rig, 1).await;

        let top = position(&rig, 1);
        assert_eq!(level(&rig, 1, 1).await.last().map(|file| file.1), Some(top));
        assert_eq!(rows(&live(&rig, 1)), [1, 2, 3, 4, 5]);
    });
}

/// A delete that fails is counted and returned, not reported as a success.
#[test]
fn a_delete_that_fails_is_counted() {
    use std::os::unix::fs::PermissionsExt;

    run(async {
        let rig = rig_with(Some(EVERY_ROW));
        synced_rows(&rig, 4).await;
        let top = position(&rig, 1);
        let before = l0_files(&rig, 1).len();
        assert!(before > 1, "a covered file is left to delete");
        let dir = celld_ltx::ltx_level_dir(&meta(&rig, 1).to_string_lossy(), 0);
        let writable = std::fs::metadata(&dir).unwrap().permissions();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        // A privileged user ignores the mode, so there is nothing to observe.
        let probe = std::path::Path::new(&dir).join("probe");
        let enforced = std::fs::write(&probe, b"x").is_err();
        let _ = std::fs::remove_file(&probe);

        let outcome = Db::retain_l0_through(&production_ltx_host(), &meta(&rig, 1), TXID(top));
        std::fs::set_permissions(&dir, writable).unwrap();
        let (deleted, failed) = outcome.expect("the directory lists");
        if enforced {
            assert_eq!((deleted, failed), (0, before - 1));
            assert_eq!(l0_files(&rig, 1).len(), before, "nothing was removed");
        }
    });
}
