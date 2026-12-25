// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! An eviction that skips the handoff snapshot reuses the visibility answer of
//! the gate that preceded it, and only that answer.

use super::lazy::successor_rows;
use super::*;
use futures_util::TryStreamExt as _;

fn heads(rig: &Rig) -> usize {
    rig.store.heads.load(Ordering::SeqCst)
}

/// A cell with three synced writes: a short chain born in its epoch, which an
/// eviction hands off through its L0 chain.
async fn short_chain(rig: &Rig) -> PathBuf {
    let path = lazy_lifetime(rig).await;
    synced(rig).await;
    for value in 2..=3 {
        write(&path, &format!("INSERT INTO t VALUES ({value});"));
        synced(rig).await;
    }
    path
}

async fn gate(rig: &Rig) {
    rig.ltx.handoff_gate(CELL, 1, true).await.expect("gate");
}

async fn delete_every_object(rig: &Rig) {
    let objects: Vec<_> = rig.store.inner.list(None).try_collect().await.unwrap();
    for object in objects {
        rig.store.inner.delete(&object.location).await.unwrap();
    }
}

async fn evict_l0(rig: &Rig) {
    let artifact = rig
        .ltx
        .evict(CELL, 1, Retained::Base, None)
        .await
        .expect("eviction");
    assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
}

#[test]
fn an_eviction_reuses_the_gates_answer_with_one_head_in_all() {
    run(async {
        let rig = rig();
        short_chain(&rig).await;
        let before = heads(&rig);

        gate(&rig).await;
        evict_l0(&rig).await;

        assert_eq!(heads(&rig) - before, 1);
        assert_eq!(successor_rows(&rig).await, [1, 2, 3]);
    });
}

#[test]
fn a_write_between_the_gate_and_the_eviction_asks_again() {
    run(async {
        let rig = rig();
        let path = short_chain(&rig).await;
        let before = heads(&rig);
        gate(&rig).await;

        write(&path, "INSERT INTO t VALUES (4);");
        synced(&rig).await;
        evict_l0(&rig).await;

        assert_eq!(heads(&rig) - before, 2);
        assert_eq!(successor_rows(&rig).await, [1, 2, 3, 4]);
    });
}

#[test]
fn a_cancelled_gate_leaves_no_answer() {
    run(async {
        let rig = rig();
        short_chain(&rig).await;
        gate(&rig).await;

        // The second gate reaches its HEAD and never gets the answer.
        rig.store.hanging_heads.store(true, Ordering::SeqCst);
        let before = heads(&rig);
        let cancelled = asyncrt::timeout_at(
            asyncrt::mono_ms() + 300,
            rig.ltx.handoff_gate(CELL, 1, true),
        )
        .await;
        assert!(cancelled.is_err(), "the gate was cancelled at its HEAD");
        assert_eq!(heads(&rig) - before, 1, "it did reach the HEAD");
        rig.store.hanging_heads.store(false, Ordering::SeqCst);

        let before = heads(&rig);
        evict_l0(&rig).await;
        assert_eq!(heads(&rig) - before, 1);
    });
}

#[test]
fn a_failed_gate_leaves_no_answer() {
    run(async {
        let rig = rig();
        short_chain(&rig).await;
        gate(&rig).await;
        delete_every_object(&rig).await;

        rig.ltx
            .handoff_gate(CELL, 1, true)
            .await
            .expect_err("the bucket no longer holds the position");

        let error = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect_err("the answer of the first gate is gone");
        assert!(error
            .to_string()
            .contains("no replica objects through txid"));
    });
}

#[test]
fn a_retried_eviction_asks_again() {
    run(async {
        let rig = rig();
        short_chain(&rig).await;
        gate(&rig).await;

        let abandon = crate::replication::EvictionAbandon::default();
        abandon.request();
        rig.ltx
            .evict(CELL, 1, Retained::Base, Some(&abandon))
            .await
            .expect_err("the eviction was abandoned");
        let before = heads(&rig);

        evict_l0(&rig).await;

        assert_eq!(heads(&rig) - before, 1);
    });
}

#[test]
fn an_expired_answer_is_not_used() {
    run(async {
        let rig = rig();
        short_chain(&rig).await;
        gate(&rig).await;
        // Age the answer past its lifetime on the monotonic clock.
        {
            let handle = resident(&rig, 1);
            let mut held = handle.gate_confirm.lock().unwrap();
            held.as_mut().expect("the gate left an answer").confirmed_ms = 0;
        }
        let age = asyncrt::mono_ms();
        if age < GATE_CONFIRM_TTL_MS {
            tokio::time::sleep(Duration::from_millis(GATE_CONFIRM_TTL_MS - age + 1)).await;
        }
        let before = heads(&rig);

        evict_l0(&rig).await;

        assert_eq!(heads(&rig) - before, 1);
    });
}

#[test]
fn the_fallback_after_a_failed_snapshot_asks_again() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        synced(&rig).await;
        gate(&rig).await;

        // The snapshot is written and never lands, so the eviction falls back
        // to its L0 chain, and the bucket that just failed is asked.
        rig.store.dropping_puts.store(true, Ordering::SeqCst);
        let before = heads(&rig);
        let artifact = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect("eviction");

        assert_eq!(artifact, EvictionRestoreArtifact::L0Chain);
        assert_eq!(
            heads(&rig) - before,
            2,
            "the snapshot's HEAD, then the L0's"
        );
    });
}

#[test]
fn an_eviction_without_a_gate_refuses_an_object_the_bucket_lost() {
    run(async {
        let rig = rig();
        short_chain(&rig).await;
        delete_every_object(&rig).await;

        let error = rig
            .ltx
            .evict(CELL, 1, Retained::Base, None)
            .await
            .expect_err("the bucket cannot restore this state");

        assert!(error
            .to_string()
            .contains("no replica objects through txid"));
        assert!(rig.ltx.is_resident(CELL, 1));
    });
}
