// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! What the maintenance pass deletes of the objects an eviction's handoff snapshot
//! supersedes.

use super::*;
use std::sync::atomic::AtomicUsize;

/// Three rows, each synced to its own L0 object at epoch 1.
async fn three_synced_writes(rig: &Rig) {
    let path = first_lifetime(rig).await;
    synced(rig).await;
    for value in 2..=3 {
        write(&path, &format!("INSERT INTO t VALUES ({value});"));
        synced(rig).await;
    }
    assert_eq!(level(rig, 1, 0).await.len(), 3);
}

fn deletes(rig: &Rig) -> usize {
    rig.store.deletes.load(Ordering::SeqCst)
}

/// The eviction deletes exactly the three L0 objects its snapshot covers, from
/// the journal, keeps the snapshot, and the next epoch restores
/// every row.
#[test]
fn an_eviction_trims_the_l0_objects_its_snapshot_covers() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_as_owner(&rig).await;

        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        assert_eq!(deletes(&rig), 3);
        assert!(level(&rig, 1, 0).await.is_empty());
        assert_eq!(level(&rig, 1, replica::SNAPSHOT_LEVEL).await, [(1, 3)]);
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        assert_eq!(rows(&next.path), [1, 2, 3]);
    });
}

/// The trim runs after the eviction returns: with every delete parked,
/// `evict` still returns its snapshot, and a successor restores while the
/// superseded objects still exist.
#[test]
fn an_eviction_returns_before_the_trim_lands() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        rig.store.hanging_deletes.store(true, Ordering::SeqCst);

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        rig.ltx.trim_superseded(0, |_, _| async { Ok(true) }).await;

        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        assert_eq!(level(&rig, 1, 0).await.len(), 3, "the deletes are parked");
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        assert_eq!(rows(&next.path), [1, 2, 3]);
    });
}

/// Without a snapshot no object is provably superseded: the L0 chain is the
/// restore artifact and nothing is deleted.
#[test]
fn the_l0_fallback_deletes_nothing() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        rig.ltx.snapshot_budget_bytes.store(1, Ordering::Relaxed);

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_as_owner(&rig).await;

        assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
        assert_eq!(deletes(&rig), 0);
        assert_eq!(level(&rig, 1, 0).await.len(), 3);
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        assert_eq!(rows(&next.path), [1, 2, 3]);
    });
}

/// A refused delete leaves garbage and never fails the eviction.
#[test]
fn a_refused_delete_leaves_garbage_and_keeps_the_eviction() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        rig.store.failing_deletes.store(true, Ordering::SeqCst);

        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_as_owner(&rig).await;

        assert_eq!(artifact, EvictionRestoreArtifact::Snapshot);
        assert_eq!(level(&rig, 1, 0).await.len(), 3);
        rig.store.failing_deletes.store(false, Ordering::SeqCst);
        let next = rig
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore");
        assert_eq!(rows(&next.path), [1, 2, 3]);
    });
}

/// The journal stops growing at its cap, and the eviction still trims what
/// was journaled.
#[test]
fn the_upload_journal_is_bounded() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        let handle = resident(&rig, 1);
        for _ in 0..EPOCH_UPLOAD_JOURNAL_MAX + 100 {
            note_epoch_upload(&handle, 0, 1, 1);
        }
        assert_eq!(
            handle.epoch_uploads.lock().unwrap().len(),
            EPOCH_UPLOAD_JOURNAL_MAX
        );

        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_as_owner(&rig).await;
        assert!(level(&rig, 1, 0).await.is_empty());
    });
}

/// A cell that wakes at its own epoch after an eviction trimmed its objects
/// goes on to write, evict again and be restored from the bucket alone, with
/// every row from both lifetimes.
#[test]
fn a_cell_resumed_after_a_trim_is_restored_from_the_bucket_alone() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("first eviction");
        trim_as_owner(&rig).await;
        assert!(level(&rig, 1, 0).await.is_empty());

        let resumed = rig
            .ltx
            .activate(options(1, false, true))
            .await
            .expect("resume");
        write(&resumed.path, "INSERT INTO t VALUES (4);");
        synced(&rig).await;
        write(&resumed.path, "INSERT INTO t VALUES (5);");
        rig.ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("second eviction");
        trim_as_owner(&rig).await;

        let successor = rig_over(&rig);
        let next = successor
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("restore from the bucket");
        assert_eq!(rows(&next.path), [1, 2, 3, 4, 5]);
    });
}

/// Nothing is deleted before the grace has passed, so a restore that planned
/// against the objects before the snapshot existed can finish.
#[test]
fn a_trim_waits_for_the_grace() {
    run(async {
        let rig = rig_with_retention(Some(60_000));
        three_synced_writes(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        rig.ltx
            .trim_superseded(60_000, |_, _| async { Ok(true) })
            .await;
        trim_idle(&rig).await;
        assert_eq!(deletes(&rig), 0, "inside the grace");
        assert_eq!(level(&rig, 1, 0).await.len(), 3);

        trim_as_owner(&rig).await;
        assert_eq!(deletes(&rig), 3, "after the grace");
    });
}

/// Without epoch GC there is no grace to wait for, so nothing is trimmed.
#[test]
fn nothing_is_trimmed_without_epoch_gc() {
    run(async {
        let rig = rig();
        three_synced_writes(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        trim_as_owner(&rig).await;

        assert_eq!(deletes(&rig), 0);
        assert_eq!(level(&rig, 1, 0).await.len(), 3);
    });
}

/// A failed ownership read keeps the trim, which is tried again after a back-off.
#[test]
fn a_failed_ownership_read_keeps_the_trim_for_the_next_pass() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        rig.ltx
            .trim_superseded(0, |_, _| async { Err(anyhow!("the store is down")) })
            .await;
        assert_eq!(deletes(&rig), 0);

        rig.ltx
            .trim_superseded_at(asyncrt::mono_ms() + TRIM_RETRY_MS, 0, |_, _| async {
                Ok(true)
            })
            .await;
        trim_idle(&rig).await;
        assert_eq!(deletes(&rig), 3);
    });
}

/// A node that lost the cell evicts it late. Its snapshot ends above the
/// position the successor's chain cuts the epoch at, so a restore of the
/// successor's epoch reads the objects below that snapshot. The trim must not
/// delete them.
#[test]
fn a_late_snapshot_from_a_node_that_lost_the_cell_deletes_nothing_a_successor_needs() {
    run(async {
        let a = rig_with_retention(Some(0));
        let path = first_lifetime(&a).await;
        synced(&a).await;
        for value in 2..=3 {
            write(&path, &format!("INSERT INTO t VALUES ({value});"));
            synced(&a).await;
        }

        // The successor takes the cell at epoch 2, restoring the chain as it
        // stands (rows 1 to 3), and writes on.
        let b = rig_over(&a);
        let taken = b
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("takeover");
        assert_eq!(rows(&taken.path), [1, 2, 3]);
        write(&taken.path, "INSERT INTO t VALUES (5);");
        assert!(matches!(
            b.ltx.sync_wait(CELL, 2, Duration::from_secs(10)).await,
            SyncWait::Durable
        ));

        // The node that lost it had a write nobody acknowledged, and evicts
        // late: its snapshot ends above the position epoch 2 started at.
        write(&path, "INSERT INTO t VALUES (4);");
        a.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("late eviction");
        // The ownership record names the successor.
        a.ltx.trim_superseded(0, |_, _| async { Ok(false) }).await;
        trim_idle(&a).await;

        assert_eq!(deletes(&a), 0, "the late snapshot trims nothing");
        assert_eq!(level(&a, 1, 0).await.len(), 3, "the objects below it stay");
        let c = rig_over(&a);
        let next = c
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(3, false, false)
            })
            .await
            .expect("a restore of the successor's epoch");
        assert_eq!(rows(&next.path), [1, 2, 3, 5]);
    });
}

fn l0_file(txid: u64) -> celld_ltx::FileInfo {
    celld_ltx::FileInfo {
        level: 0,
        min_txid: TXID(txid),
        max_txid: TXID(txid),
        ..Default::default()
    }
}

fn delete_calls(rig: &Rig) -> usize {
    rig.store.delete_calls.load(Ordering::SeqCst)
}

fn pending(rig: &Rig) -> Vec<(usize, u64)> {
    rig.ltx
        .pending_trims
        .lock()
        .unwrap()
        .by_stream
        .values()
        .map(|trim| (trim.files.len(), trim.generation))
        .collect()
}

/// The trim asks the store for one bulk request per thousand keys, and not one
/// per key: the store's single delete is the same bulk request with one key.
#[test]
fn a_trim_is_one_bulk_request_per_thousand_keys() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let files: Vec<_> = (1..=2500).map(|txid| (0, txid, txid)).collect();

        LtxRepl::run_epoch_trim(
            SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1))),
            Arc::new(Semaphore::new(4)),
            CELL.to_string(),
            1,
            files,
            rig.ltx.tasks.stop_token(),
        )
        .await;

        assert_eq!(delete_calls(&rig), 3, "2,500 keys in three requests");
        assert_eq!(deletes(&rig), 2500);
    });
}

/// An eviction that trims its three objects costs one bulk request.
#[test]
fn an_eviction_trim_of_three_objects_is_one_request() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_as_owner(&rig).await;

        assert_eq!(deletes(&rig), 3);
        assert_eq!(delete_calls(&rig), 1);
    });
}

/// The node's request budget bounds every trim at once: with one slot, a second
/// trim waits for the first's request.
#[test]
fn trims_share_the_nodes_bulk_request_budget() {
    run(async {
        let rig = rig_with_retention(Some(0));
        rig.store.hanging_deletes.store(true, Ordering::SeqCst);
        let requests = Arc::new(Semaphore::new(1));
        let trim = |cell: &str| {
            LtxRepl::run_epoch_trim(
                SharedObjectStoreClient(Arc::new(rig.ltx.client_for(cell, 1))),
                requests.clone(),
                cell.to_string(),
                1,
                vec![(0, 1, 1)],
                rig.ltx.tasks.stop_token(),
            )
        };

        let both = futures_util::future::join(trim("a"), trim("b"));
        let outcome = asyncrt::timeout(Duration::from_millis(300), both).await;

        assert!(outcome.is_err(), "the deletes are parked");
        assert_eq!(delete_calls(&rig), 1, "the second trim waits for the slot");
    });
}

/// A failed delete says why: the count, the first cause and the kinds.
#[test]
fn a_failed_delete_reports_its_cause() {
    run(async {
        let rig = rig_with_retention(Some(0));
        rig.store.failing_deletes.store(true, Ordering::SeqCst);

        let report = rig
            .ltx
            .client_for(CELL, 1)
            .delete_ltx_keys(&[l0_file(1), l0_file(2), l0_file(3)])
            .await;

        assert_eq!(report.failed, 3);
        assert!(report
            .first_error
            .as_deref()
            .is_some_and(|error| error.contains("refuses deletes")));
        assert_eq!(report.by_kind.get("generic"), Some(&3));
    });
}

/// An eviction of the same epoch while the pass reads the ownership record
/// adds files that have not waited out a grace. The pass deletes only what it
/// selected, which is nothing, and the next pass takes them all.
#[test]
fn a_second_eviction_during_the_ownership_read_keeps_its_grace() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        assert_eq!(pending(&rig), [(3, 2)]);

        // The cell wakes and is evicted again while the record is read.
        rig.ltx
            .trim_superseded(0, |_, _| async {
                rig.ltx.park_trim(
                    CELL,
                    1,
                    SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1))),
                    vec![(0, 4, 4)],
                    None,
                );
                Ok(true)
            })
            .await;
        trim_idle(&rig).await;

        assert_eq!(deletes(&rig), 0, "the pass deletes only what it selected");
        assert_eq!(
            pending(&rig),
            [(4, 3)],
            "the entry waits with its new files"
        );

        trim_as_owner(&rig).await;
        assert_eq!(deletes(&rig), 4);
        assert!(pending(&rig).is_empty());
    });
}

/// The grace is read off the clock the pass is given, a monotonic one, so a
/// jump of the wall clock cannot end it early.
#[test]
fn the_grace_runs_on_the_monotonic_clock() {
    run(async {
        let rig = rig_with_retention(Some(60_000));
        three_synced_writes(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        let evicted = rig
            .ltx
            .pending_trims
            .lock()
            .unwrap()
            .by_stream
            .values()
            .map(|trim| trim.evicted_ms)
            .next()
            .expect("a parked trim");
        assert!(
            evicted <= asyncrt::mono_ms(),
            "the eviction is stamped on the monotonic clock"
        );

        rig.ltx
            .trim_superseded_at(evicted + 59_999, 60_000, |_, _| async { Ok(true) })
            .await;
        trim_idle(&rig).await;
        assert_eq!(deletes(&rig), 0, "a millisecond short of the grace");

        rig.ltx
            .trim_superseded_at(evicted + 60_000, 60_000, |_, _| async { Ok(true) })
            .await;
        trim_idle(&rig).await;
        assert_eq!(deletes(&rig), 3, "at the grace");
    });
}

/// A key the stream neither confirmed nor named in an error was never answered,
/// and counts under its own kind even when another kind was recorded.
#[test]
fn keys_a_stream_never_answered_count_under_their_own_kind() {
    run(async {
        let rig = rig_with_retention(Some(0));
        rig.store.truncated_deletes.store(true, Ordering::SeqCst);

        let report = rig
            .ltx
            .client_for(CELL, 1)
            .delete_ltx_keys(&[l0_file(1), l0_file(2), l0_file(3)])
            .await;

        assert_eq!(report.failed, 3);
        assert_eq!(report.by_kind.get("generic"), Some(&1), "the error it gave");
        assert_eq!(
            report.by_kind.get("incomplete"),
            Some(&2),
            "the two it never answered"
        );
    });
}

/// Entries whose ownership read keeps failing do not keep the entries behind
/// them from being examined: a pass examines at most sixty-four, and the failed
/// ones back off.
#[test]
fn entries_that_keep_failing_do_not_starve_the_ones_behind_them() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let client = || SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1)));
        // Sixty-four streams whose record cannot be read, ahead in key order of
        // one that can.
        for index in 0..64 {
            rig.ltx
                .park_trim(&format!("a{index:02}"), 1, client(), vec![(0, 1, 1)], None);
        }
        rig.ltx.park_trim("z", 1, client(), vec![(0, 2, 2)], None);
        let owns = |cell: String, _| async move {
            if cell == "z" {
                Ok(true)
            } else {
                Err(anyhow!("the store is down"))
            }
        };
        let now = asyncrt::mono_ms() + 1;

        rig.ltx.trim_superseded_at(now, 0, owns).await;
        trim_idle(&rig).await;
        assert_eq!(
            deletes(&rig),
            0,
            "the first pass reaches only the failing entries"
        );

        rig.ltx.trim_superseded_at(now + 1, 0, owns).await;
        trim_idle(&rig).await;
        assert_eq!(deletes(&rig), 1, "the next pass reaches the good entry");
        assert_eq!(pending(&rig).len(), 64, "the failing entries wait");
    });
}

/// The running count of held keys follows the entries, so the cap holds
/// without summing every entry on each eviction.
#[test]
fn the_held_key_count_follows_the_parked_entries() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let client = || SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1)));
        rig.ltx
            .park_trim("a", 1, client(), vec![(0, 1, 1), (0, 2, 2)], None);
        rig.ltx.park_trim("a", 1, client(), vec![(0, 3, 3)], None);
        rig.ltx.park_trim("b", 1, client(), vec![(0, 1, 1)], None);
        assert_eq!(
            rig.ltx.pending_trims.lock().unwrap().held,
            4 + 2,
            "four keys and two entries"
        );

        rig.ltx.trim_superseded(0, |_, _| async { Ok(false) }).await;
        assert_eq!(rig.ltx.pending_trims.lock().unwrap().held, 0);
    });
}

/// The ownership reads of one pass run together, a few at a time, and not one
/// after the other.
#[test]
fn the_ownership_reads_of_a_pass_run_concurrently_within_a_limit() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let client = || SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1)));
        for index in 0..20 {
            rig.ltx
                .park_trim(&format!("c{index:02}"), 1, client(), vec![(0, 1, 1)], None);
        }
        let running = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let owns = {
            let (running, most) = (running.clone(), most.clone());
            move |_: String, _| {
                let (running, most) = (running.clone(), most.clone());
                async move {
                    let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(now, Ordering::SeqCst);
                    asyncrt::sleep(Duration::from_millis(30)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    Ok(false)
                }
            }
        };

        rig.ltx
            .trim_superseded_at(asyncrt::mono_ms() + 1, 0, owns)
            .await;

        let most = most.load(Ordering::SeqCst);
        assert!(most > 1, "the reads overlap");
        assert!(
            most <= TRIM_OWNER_READS_IN_FLIGHT,
            "and are bounded: {most}"
        );
        assert!(pending(&rig).is_empty(), "every entry was settled");
    });
}

/// A read that never answers is given up on: the pass returns, and the entry
/// waits for its back-off.
#[test]
fn a_slow_ownership_read_does_not_hold_the_pass() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let client = || SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1)));
        for index in 0..10 {
            rig.ltx
                .park_trim(&format!("c{index:02}"), 1, client(), vec![(0, 1, 1)], None);
        }
        let now = asyncrt::mono_ms() + 1;

        let pass = rig.ltx.trim_superseded_with(
            now,
            0,
            Duration::from_millis(50),
            Duration::from_secs(5),
            |_, _| std::future::pending::<anyhow::Result<bool>>(),
        );
        asyncrt::timeout(Duration::from_secs(5), pass)
            .await
            .expect("the pass returns although no read answers");

        assert_eq!(pending(&rig).len(), 10, "nothing was deleted or dropped");
        assert!(rig
            .ltx
            .pending_trims
            .lock()
            .unwrap()
            .by_stream
            .values()
            .all(|trim| trim.retry_at_ms == now + TRIM_RETRY_MS));
    });
}

/// The ownership record decides nothing with the setting off: epoch GC alone
/// does not turn the trim on, and the journal is not even kept.
#[test]
fn epoch_gc_alone_does_not_turn_the_trim_on() {
    run(async {
        let rig = rig_with_retention_only(Some(0));
        three_synced_writes(&rig).await;
        assert!(
            resident(&rig, 1).epoch_uploads.lock().unwrap().is_empty(),
            "nothing reads a journal, so none is kept"
        );

        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        trim_as_owner(&rig).await;

        assert!(pending(&rig).is_empty());
        assert_eq!(deletes(&rig), 0);
        assert_eq!(level(&rig, 1, 0).await.len(), 3);
    });
}

/// With the trim on, the journal is kept.
#[test]
fn the_journal_is_kept_when_the_trim_is_on() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        // The padding that keeps a first lifetime's snapshot names txids no
        // transaction reaches; the three uploads are the keys below them.
        let kept = resident(&rig, 1)
            .epoch_uploads
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, max_txid)| *max_txid < 1 << 40)
            .count();
        assert_eq!(kept, 3);
    });
}

/// An upload that completes after the eviction drained the journal still
/// reaches the trim, if the snapshot covers it, and one above the snapshot does
/// not.
#[test]
fn an_upload_that_lands_after_the_journal_was_drained_is_trimmed_with_the_rest() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        let handle = resident(&rig, 1);

        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");
        // A sync that was in flight acknowledges its PUT now.
        note_epoch_upload(&handle, 0, 1, 3);
        note_epoch_upload(&handle, 0, 9, 9);

        trim_as_owner(&rig).await;

        assert_eq!(deletes(&rig), 4, "the three journaled and the late one");
    });
}

/// The trim is its own setting: off by default, on for `1`, and epoch GC does
/// not imply it.
#[test]
fn the_trim_setting_is_off_by_default_and_read_from_the_environment() {
    let with = |pairs: &'static [(&'static str, &'static str)]| {
        LtxConfig::from_lookup(move |name| {
            Ok(pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_string()))
        })
    };
    assert!(!with(&[]).trim_superseded);
    assert!(!with(&[("CELLD_LTX_RETENTION_SECS", "60")]).trim_superseded);
    let on = with(&[
        ("CELLD_LTX_RETENTION_SECS", "60"),
        ("CELLD_LTX_TRIM_SUPERSEDED", "1"),
    ]);
    assert!(on.trim_superseded);
    assert_eq!(on.epoch_gc_grace_ms, Some(60_000));
}

/// A cell that wakes at its own epoch and is evicted again before its trim runs
/// parks again and again. The entry keeps one sink, and the keys held, sinks
/// included, stay within the cap.
#[test]
fn repeated_evictions_of_one_epoch_cannot_exhaust_the_pending_list() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let client = || SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1)));
        for _ in 0..200 {
            // Uploads that landed after the drain: a full sink.
            let sink: LateKeys = Arc::new(Mutex::new(
                (0..LATE_KEYS_MAX as u64)
                    .map(|txid| (0, txid, txid))
                    .collect(),
            ));
            let files = (0..8192_u64).map(|txid| (0, txid, txid)).collect();
            rig.ltx
                .park_trim(CELL, 1, client(), files, Some((sink, u64::MAX)));
            let held = rig.ltx.pending_trims.lock().unwrap().held;
            assert!(held <= PENDING_TRIM_ENTRIES_MAX, "the cap holds: {held}");
        }

        let pending = rig.ltx.pending_trims.lock().unwrap();
        assert_eq!(pending.by_stream.len(), 1);
        let entry = pending.by_stream.values().next().unwrap();
        assert_eq!(
            pending.held,
            entry.files.len() + LATE_KEYS_MAX + PENDING_ENTRY_CHARGE,
            "the count is the files, one sink and the entry"
        );
    });
}

/// A late-upload sink takes a bounded number of keys.
#[test]
fn a_late_upload_sink_is_bounded() {
    run(async {
        let rig = rig_with_retention(Some(0));
        three_synced_writes(&rig).await;
        let handle = resident(&rig, 1);
        rig.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        for _ in 0..500 {
            note_epoch_upload(&handle, 0, 1, 3);
        }

        let pending = rig.ltx.pending_trims.lock().unwrap();
        let sink = &pending.by_stream.values().next().unwrap().late;
        let late = sink.as_ref().expect("a sink").0.lock().unwrap().len();
        assert_eq!(late, LATE_KEYS_MAX);
    });
}

/// A pass has a budget in all: reads that never answer cannot hold it past
/// the budget, and the next pass reaches the entries this one did not.
#[test]
fn a_pass_stops_at_its_budget_and_the_next_one_goes_on() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let client = || SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1)));
        for index in 0..64 {
            rig.ltx
                .park_trim(&format!("a{index:02}"), 1, client(), vec![(0, 1, 1)], None);
        }
        let now = asyncrt::mono_ms() + 1;
        let started = std::time::Instant::now();

        rig.ltx
            .trim_superseded_with(
                now,
                0,
                Duration::from_secs(60),
                Duration::from_millis(200),
                |_, _| std::future::pending::<anyhow::Result<bool>>(),
            )
            .await;

        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the budget, not the 60 s read bound, ends the pass"
        );
        assert_eq!(pending(&rig).len(), 64, "nothing was settled or dropped");
    });
}

/// The scenario that leaves a successor's chain without a base. The trim took
/// the objects below the first snapshot while the cell was owned, the cell woke
/// and was lost, and the old node publishes a late second snapshot above the
/// position its successor cut at. The prune that the second snapshot licenses
/// must not run for a node that no longer owns the cell.
#[test]
fn a_late_snapshot_cannot_prune_the_base_of_a_successors_chain() {
    run(async {
        let a = rig_with_retention(Some(0));
        let path = first_lifetime(&a).await;
        synced(&a).await;
        for value in 2..=3 {
            write(&path, &format!("INSERT INTO t VALUES ({value});"));
            synced(&a).await;
        }
        // The first eviction publishes S1 and, owning the cell, trims the
        // objects below it.
        a.ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("first eviction");
        trim_as_owner(&a).await;
        assert!(level(&a, 1, 0).await.is_empty());
        assert_eq!(level(&a, 1, replica::SNAPSHOT_LEVEL).await, [(1, 3)]);

        // The cell wakes at its own epoch and writes; it is then taken at
        // epoch 2, which restores from S1 and the rows after it.
        let resumed = a.ltx.activate(options(1, false, true)).await.expect("wake");
        write(&resumed.path, "INSERT INTO t VALUES (4);");
        synced(&a).await;
        let b = rig_over(&a);
        let taken = b
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(2, false, false)
            })
            .await
            .expect("takeover");
        assert_eq!(rows(&taken.path), [1, 2, 3, 4]);
        write(&taken.path, "INSERT INTO t VALUES (6);");
        assert!(matches!(
            b.ltx.sync_wait(CELL, 2, Duration::from_secs(10)).await,
            SyncWait::Durable
        ));

        // The old node, which lost the cell, evicts late with a write nobody
        // acknowledged: a second snapshot above the successor's cut.
        write(&resumed.path, "INSERT INTO t VALUES (5);");
        a.ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("late eviction");
        a.ltx.trim_superseded(0, |_, _| async { Ok(false) }).await;
        trim_idle(&a).await;

        assert_eq!(
            level(&a, 1, replica::SNAPSHOT_LEVEL).await.first(),
            Some(&(1, 3)),
            "the base of the successor's chain stays"
        );
        let c = rig_over(&a);
        let next = c
            .ltx
            .activate(ActivationOptions {
                took_over: true,
                ..options(3, false, false)
            })
            .await
            .expect("a restore of the successor's epoch");
        assert_eq!(rows(&next.path), [1, 2, 3, 4, 6]);
    });
}

/// An owner that is still the owner prunes the snapshot a newer one supersedes,
/// once the pass has confirmed it.
#[test]
fn the_owner_prunes_a_superseded_snapshot_after_the_pass_confirms_it() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let path = first_lifetime(&rig).await;
        synced(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("first eviction");
        let resumed = rig
            .ltx
            .activate(options(1, false, true))
            .await
            .expect("wake");
        write(&resumed.path, "INSERT INTO t VALUES (2);");
        synced(&rig).await;
        let _ = path;
        rig.ltx
            .evict(CELL, 1, Retained::Resumable, None)
            .await
            .expect("second eviction");
        assert_eq!(
            level(&rig, 1, replica::SNAPSHOT_LEVEL).await.len(),
            2,
            "nothing is pruned before the pass"
        );

        trim_as_owner(&rig).await;
        // The prune runs as a detached task; wait for it through the listing.
        for _ in 0..100 {
            if level(&rig, 1, replica::SNAPSHOT_LEVEL).await.len() == 1 {
                break;
            }
            asyncrt::sleep(Duration::from_millis(20)).await;
        }

        assert_eq!(level(&rig, 1, replica::SNAPSHOT_LEVEL).await.len(), 1);
    });
}

/// Entries that hold no keys and only wait to prune a snapshot count against the
/// cap too. At the cap the snapshot stays, which is safe, and the map does not
/// grow.
#[test]
fn prune_only_entries_count_against_the_cap() {
    run(async {
        let rig = rig_with_retention(Some(0));
        let client = || SharedObjectStoreClient(Arc::new(rig.ltx.client_for(CELL, 1)));
        rig.ltx.pending_trims.lock().unwrap().held = PENDING_TRIM_ENTRIES_MAX;

        for index in 0..100 {
            rig.ltx.park_prune(&format!("c{index:03}"), 1, client(), 10);
        }

        let pending = rig.ltx.pending_trims.lock().unwrap();
        assert!(
            pending.by_stream.is_empty(),
            "no entry was added at the cap"
        );
        assert_eq!(pending.held, PENDING_TRIM_ENTRIES_MAX);
        drop(pending);

        // Below the cap each new entry is charged, and a second prune of the
        // same entry is not.
        rig.ltx.pending_trims.lock().unwrap().held = PENDING_TRIM_ENTRIES_MAX - 2;
        rig.ltx.park_prune("a", 1, client(), 10);
        rig.ltx.park_prune("a", 1, client(), 20);
        rig.ltx.park_prune("b", 1, client(), 10);
        rig.ltx.park_prune("c", 1, client(), 10);
        let pending = rig.ltx.pending_trims.lock().unwrap();
        assert_eq!(pending.by_stream.len(), 2, "the third entry did not fit");
        assert_eq!(pending.held, PENDING_TRIM_ENTRIES_MAX);
        assert_eq!(
            pending
                .by_stream
                .get(&("a".to_string(), 1))
                .unwrap()
                .prune_end,
            Some(20)
        );
    });
}
