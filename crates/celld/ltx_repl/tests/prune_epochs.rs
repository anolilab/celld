// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Live-named epoch directories that a newer epoch supersedes are removed at
//! an activation and by the boot sweep, and nothing a wake or a recovery still
//! needs is.

use super::*;

/// A live epoch whose local L0 files reach `local` and whose bucket prefix
/// holds the objects through `bucket` (0 for none).
async fn plant_live(rig: &Rig, cell: &str, epoch: u64, local: u64, bucket: u64) {
    let db = rig.ltx.db_path(cell, epoch);
    std::fs::create_dir_all(db.parent().unwrap()).expect("epoch directory");
    std::fs::write(&db, b"image").expect("live database");
    let meta = Db::meta_path_for_path(&db);
    let dir = celld_ltx::ltx_level_dir(&meta.to_string_lossy(), 0);
    std::fs::create_dir_all(&dir).expect("L0 directory");
    for txid in 1..=local {
        let file = celld_ltx::ltx_file_path(&meta.to_string_lossy(), 0, TXID(txid), TXID(txid));
        std::fs::write(file, b"x").expect("local L0 file");
    }
    for txid in 1..=bucket {
        let key = format!(
            "{PREFIX}cells/{cell}/ltx/e{epoch}/0000/{}",
            celld_ltx::ltx::format_filename(TXID(txid), TXID(txid))
        );
        rig.store
            .put(&ObjPath::from(key), PutPayload::from_static(b"x"))
            .await
            .expect("put");
    }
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
        plant_live(&rig, CELL, 1, 2, 2).await;
        plant_live(&rig, CELL, 2, 3, 3).await;
        plant_live(&rig, "other", 1, 2, 2).await;

        rig.ltx
            .activate(options(3, true, false))
            .await
            .expect("activate");
        assert!(
            present(&rig, CELL, 1),
            "the activation itself leaves the older epochs for the background prune"
        );
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 3).await, 2);

        assert!(!present(&rig, CELL, 1), "e1 is superseded");
        assert!(!present(&rig, CELL, 2), "e2 is superseded");
        assert!(present(&rig, CELL, 3), "the new epoch stays");
        assert!(present(&rig, "other", 1), "another cell is not touched");
    });
}

#[test]
fn an_epoch_whose_rows_the_bucket_lacks_survives() {
    run(async {
        let rig = rig();
        // Local files reach txid 3, the bucket holds through 2.
        plant_live(&rig, CELL, 1, 3, 2).await;
        // No local L0 at all: nothing proves what the image holds.
        plant_live(&rig, "bare", 1, 0, 0).await;
        plant_live(&rig, "bare", 2, 1, 1).await;
        plant_live(&rig, CELL, 2, 1, 1).await;

        rig.ltx
            .activate(options(3, true, false))
            .await
            .expect("activate");
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 3).await, 1);
        assert_eq!(rig.ltx.prune_superseded_epochs_all().await, 0);

        assert!(present(&rig, CELL, 1), "the bucket lacks txid 3");
        assert!(present(&rig, "bare", 1), "no L0 position proves coverage");
        assert!(!present(&rig, CELL, 2), "a covered older epoch goes");
    });
}

#[test]
fn an_epoch_whose_activation_is_in_flight_survives_a_prune() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 2, 2).await;
        // The activation created its directory and has not installed a handle.
        let hold = rig.ltx.hold_epoch(CELL, 1);

        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        assert!(present(&rig, CELL, 1), "an activating epoch is held");

        drop(hold);
        assert!(rig.ltx.activating.lock().unwrap().is_empty());
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 1);
        assert!(!present(&rig, CELL, 1));
    });
}

#[test]
fn an_activation_lists_its_epoch_until_it_returns() {
    run(async {
        let rig = rig();
        rig.ltx
            .activate(options(1, true, false))
            .await
            .expect("activate");
        assert!(
            rig.ltx.activating.lock().unwrap().is_empty(),
            "the guard clears the key when the activation returns"
        );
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
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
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
        rig.ltx.prune_superseded_epochs(CELL, 3).await;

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
        plant_live(&rig, CELL, 1, 2, 2).await;
        plant_live(&rig, CELL, 2, 2, 2).await;
        plant_live(&rig, "sole", 4, 2, 2).await;
        plant_live(&rig, "mixed", 1, 2, 2).await;
        plant_evicted(&rig, "mixed", 2);

        assert_eq!(rig.ltx.prune_superseded_epochs_all().await, 1);

        assert!(!present(&rig, CELL, 1));
        assert!(present(&rig, CELL, 2), "the newest live epoch stays");
        assert!(present(&rig, "sole", 4), "a lone epoch stays");
        assert!(
            present(&rig, "mixed", 1) && present(&rig, "mixed", 2),
            "the sweep ranks live epochs only and never removes a preserved copy"
        );
        assert_eq!(
            rig.ltx.prune_superseded_epochs_all().await,
            0,
            "a second sweep is a no-op"
        );
    });
}

#[test]
fn a_clean_reload_inventory_survives_the_boot_sweep() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 5, 2, 2).await;
        plant_live(&rig, "facet", 5, 2, 2).await;
        let keep: std::collections::BTreeSet<_> =
            [(CELL.to_owned(), 5), ("facet".to_owned(), 5)].into();
        assert_eq!(rig.ltx.prune_stale_live(&keep).expect("prune"), 0);

        assert_eq!(rig.ltx.prune_superseded_epochs_all().await, 0);
        assert!(present(&rig, CELL, 5));
        assert!(present(&rig, "facet", 5));
    });
}

#[test]
fn an_epoch_whose_lowest_transaction_the_bucket_lacks_survives() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 3, 3).await;
        let first = format!(
            "{PREFIX}cells/{CELL}/ltx/e1/0000/{}",
            celld_ltx::ltx::format_filename(TXID(1), TXID(1))
        );
        rig.store
            .delete(&ObjPath::from(first))
            .await
            .expect("delete the first object");

        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        assert!(present(&rig, CELL, 1), "txid 1 exists only locally");
    });
}

#[test]
fn an_epoch_a_removal_holds_survives_a_prune() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 2, 2).await;
        // `remove_local` and `close_for_reload` hold the epoch while they
        // close the handle and rename its files.
        let hold = rig.ltx.hold_epoch(CELL, 1);
        let again = rig.ltx.hold_epoch(CELL, 1);
        drop(hold);
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        drop(again);
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 1);
    });
}

#[test]
fn an_activation_of_an_epoch_being_pruned_refuses_and_creates_nothing() {
    run(async {
        let rig = rig();
        // A prune has claimed the epoch and its delete is in flight.
        rig.ltx.pruning.lock().unwrap().insert((CELL.to_owned(), 4));

        let refused = rig.ltx.activate(options(4, true, false)).await;
        let message = format!("{:#}", refused.err().expect("the activation refuses"));
        assert!(message.contains("being pruned"), "{message}");
        assert!(!present(&rig, CELL, 4), "no directory is created under it");
        assert!(rig.ltx.activating.lock().unwrap().is_empty());
        assert!(rig.ltx.cells.lock().unwrap().is_empty());

        // The claim ends with the delete, and the epoch activates again.
        rig.ltx.pruning.lock().unwrap().clear();
        rig.ltx
            .activate(options(4, true, false))
            .await
            .expect("activate after the prune");
        assert!(present(&rig, CELL, 4));
    });
}

#[test]
fn a_prune_skips_an_epoch_another_prune_is_deleting() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 2, 2).await;
        rig.ltx.pruning.lock().unwrap().insert((CELL.to_owned(), 1));
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        assert!(present(&rig, CELL, 1));

        rig.ltx.pruning.lock().unwrap().clear();
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 1);
        assert!(
            rig.ltx.pruning.lock().unwrap().is_empty(),
            "the claim is cleared after the delete"
        );
    });
}

#[test]
fn a_stopped_runtime_prunes_nothing_and_asks_the_bucket_nothing() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 2, 2).await;
        plant_live(&rig, CELL, 2, 2, 2).await;
        plant_live(&rig, "other", 1, 2, 2).await;
        plant_live(&rig, "other", 2, 2, 2).await;
        let before = rig.store.requests.load(Ordering::SeqCst);

        rig.ltx.stop.request_stop();
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        assert_eq!(rig.ltx.prune_superseded_epochs_all().await, 0);

        assert!(present(&rig, CELL, 1) && present(&rig, "other", 1));
        assert_eq!(rig.store.requests.load(Ordering::SeqCst), before);
    });
}

#[test]
fn an_epoch_found_uncovered_is_not_asked_about_again() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 3, 2).await;
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        let asked = rig.store.requests.load(Ordering::SeqCst);
        assert!(asked > 0);

        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        assert_eq!(rig.store.requests.load(Ordering::SeqCst), asked);
    });
}

/// A bucket error is not an answer: the epoch is asked about again once the
/// bucket answers, and it is not remembered as uncovered until restart.
#[test]
fn an_epoch_the_bucket_could_not_be_asked_about_is_asked_again() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 2, 2).await;

        rig.store.down.store(true, Ordering::SeqCst);
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        assert!(present(&rig, CELL, 1), "an error never counts as covered");
        assert!(
            rig.ltx.prune_uncovered.lock().unwrap().is_empty(),
            "an error is not a definite not-covered"
        );

        rig.store.down.store(false, Ordering::SeqCst);
        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 1);
        assert!(!present(&rig, CELL, 1), "the bucket covers it now");
    });
}

/// What a prune remembered of a deleted stream, and of the streams below it, goes
/// with them; a stream whose name only begins the same does not.
#[test]
fn deleting_a_stream_forgets_the_epochs_a_prune_found_uncovered() {
    run(async {
        let rig = rig();
        let below = format!("{CELL}/facet");
        let sibling = format!("{CELL}x");
        {
            let mut memo = rig.ltx.prune_uncovered.lock().unwrap();
            for name in [CELL, below.as_str(), sibling.as_str(), "other"] {
                memo.insert((name.to_owned(), 1));
            }
        }
        rig.ltx.delete_streams(CELL).await.expect("delete");
        let left: Vec<_> = rig
            .ltx
            .prune_uncovered
            .lock()
            .unwrap()
            .iter()
            .map(|(name, _)| name.clone())
            .collect();
        assert_eq!(left, vec![sibling, "other".to_owned()]);
    });
}

#[test]
fn an_epoch_that_gained_a_preserved_copy_after_the_listing_survives() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 2, 2).await;
        let db = rig.ltx.db_path(CELL, 1);
        std::fs::write(db.with_extension("evicted"), b"image").expect("preserved copy");

        assert_eq!(rig.ltx.prune_superseded_epochs(CELL, 2).await, 0);
        assert!(present(&rig, CELL, 1));
    });
}

#[test]
fn a_clean_reload_prune_tolerates_a_directory_already_gone() {
    run(async {
        let rig = rig();
        plant_live(&rig, CELL, 1, 2, 2).await;
        let keep = std::collections::BTreeSet::new();
        let dir = rig.ltx.db_path(CELL, 1).parent().unwrap().to_path_buf();
        // The listing sees it, then a background prune removes it first.
        assert_eq!(rig.ltx.prune_stale_live(&keep).expect("prune"), 1);
        std::fs::create_dir_all(&dir).ok();
        std::fs::remove_dir_all(&dir).ok();
        assert_eq!(rig.ltx.prune_stale_live(&keep).expect("prune again"), 0);
    });
}

/// A preserve retires a cell's restore in the core, but the restore still runs
/// here. A clean reload's prune listed the live databases while it ran, so the
/// file the restore then wrote stayed live behind the clean-reload marker, and
/// the replacement resumed that epoch as its exact base. The prune now waits
/// for the activations in flight, and refuses new ones.
#[test]
fn a_clean_reload_prune_waits_out_the_restores_in_flight() {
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

        // The restore of epoch 2 stalls on its first read, as on a slow
        // bucket, while the reload runs its prune.
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *rig.store.get_gate.lock().unwrap() = Some(gate.clone());
        let restoring = rig.ltx.activate(ActivationOptions {
            took_over: true,
            ..options(2, false, false)
        });
        let reloading = async {
            while rig.store.gated_gets.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            // Epoch 1 is the cell's preserved copy, which the prune keeps.
            let keep = std::collections::BTreeSet::from([(CELL.to_string(), 1)]);
            let pruning = rig.ltx.prepare_for_reload(&keep, || async { Ok(()) });
            let release = async {
                // Give the prune the chance to list before the restore ends.
                for _ in 0..16 {
                    tokio::task::yield_now().await;
                }
                gate.add_permits(1_000);
            };
            futures_util::future::join(pruning, release).await.0
        };
        let (restored, pruned) = futures_util::future::join(restoring, reloading).await;
        restored.expect("the restore in flight completes");
        pruned.expect("the prune");

        let live: Vec<_> = rig
            .ltx
            .local_cells()
            .into_iter()
            .filter(|cell| cell.live)
            .map(|cell| (cell.id, cell.epoch))
            .collect();
        assert!(
            live.is_empty(),
            "a live database outside the resident set outlives the prune: {live:?}"
        );
        // A restore that starts after the prune is refused, so no later write
        // can recreate a file the prune already passed.
        let late = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(3, false, false)
            })
            .await;
        assert!(late.is_err(), "the closed gate refuses an activation");
    });
}

/// An evicted cell and a restore of its next epoch that stalls on its first
/// read, as on a slow bucket. Returns the gate that lets it go.
async fn restore_stalled_on_a_slow_bucket(rig: &Rig) -> Arc<tokio::sync::Semaphore> {
    let path = first_lifetime(rig).await;
    synced(rig).await;
    write(&path, "INSERT INTO t VALUES (2);");
    synced(rig).await;
    rig.ltx
        .evict(CELL, 1, Retained::Base, None)
        .await
        .expect("eviction");
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.store.get_gate.lock().unwrap() = Some(gate.clone());
    gate
}

async fn until_the_restore_reads(rig: &Rig) {
    while rig.store.gated_gets.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
}

fn restore_of_epoch_two() -> ActivationOptions<'static> {
    ActivationOptions {
        took_over: true,
        ..options(2, false, false)
    }
}

/// The reload stops the resident set after the gate is shut, not before: an
/// activation that starts while the closes run would open a database the
/// prune has already passed.
#[test]
fn a_clean_reload_refuses_an_activation_while_it_stops_the_resident_set() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        let keep = std::collections::BTreeSet::from([(CELL.to_string(), 1)]);

        let pruned = rig
            .ltx
            .prepare_for_reload(&keep, || async {
                let during = rig.ltx.activate(restore_of_epoch_two()).await;
                assert!(
                    during.is_err(),
                    "an activation started while the resident set was stopping"
                );
                Ok(())
            })
            .await;

        pruned.expect("the reload prepares");
    });
}

/// The reload does not stop the resident set until the activations in flight
/// have written their last page.
#[test]
fn a_clean_reload_stops_the_resident_set_after_the_restores_in_flight() {
    run(async {
        let rig = rig();
        let gate = restore_stalled_on_a_slow_bucket(&rig).await;
        let finished = std::sync::atomic::AtomicBool::new(false);
        let restoring = async {
            let restored = rig.ltx.activate(restore_of_epoch_two()).await;
            finished.store(true, Ordering::SeqCst);
            restored
        };
        let reloading = async {
            until_the_restore_reads(&rig).await;
            let keep = std::collections::BTreeSet::from([(CELL.to_string(), 1)]);
            let reload = rig.ltx.prepare_for_reload(&keep, || async {
                assert!(
                    finished.load(Ordering::SeqCst),
                    "the resident set was stopped under a restore in flight"
                );
                Ok(())
            });
            let release = async {
                for _ in 0..16 {
                    tokio::task::yield_now().await;
                }
                gate.add_permits(1_000);
            };
            futures_util::future::join(reload, release).await.0
        };

        let (restored, reloaded) = futures_util::future::join(restoring, reloading).await;

        restored.expect("the restore in flight completes");
        reloaded.expect("the reload prepares");
    });
}

/// The reload says which activations it waits for.
#[test]
fn the_activations_a_clean_reload_waits_for_are_listed() {
    run(async {
        let rig = rig();
        let gate = restore_stalled_on_a_slow_bucket(&rig).await;
        assert_eq!(rig.ltx.activations_in_flight(), []);
        let restoring = rig.ltx.activate(restore_of_epoch_two());
        let watching = async {
            until_the_restore_reads(&rig).await;
            let waiting = rig.ltx.activations_in_flight();
            gate.add_permits(1_000);
            waiting
        };

        let (restored, waiting) = futures_util::future::join(restoring, watching).await;

        restored.expect("the restore completes");
        assert_eq!(waiting, [(CELL.to_string(), 2)]);
        assert_eq!(rig.ltx.activations_in_flight(), []);
    });
}
