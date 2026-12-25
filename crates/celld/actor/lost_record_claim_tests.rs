use super::*;
use crate::bucket::Bucket;
use crate::ownership_store::BucketOwnership;

fn node(bucket: &Bucket, name: &str) -> Ownership {
    Ownership::Bucket(Arc::new(BucketOwnership::new(
        bucket.clone(),
        bucket.clone(),
        name.to_owned(),
        "key".to_owned(),
    )))
}

/// A cell that has not written LTX yet (or whose acknowledged writes sit only
/// in a node bundle) has nothing under `cells/<cell>/ltx/`. If its record is
/// deleted while it is live, another node's claim must not become a second
/// owner at epoch one.
///
/// Steps against the real path:
/// - node A's first claim is `Ownership::cas_owner(Absent, 1)`, the same call
///   as `Effect::CasOwner` for a cell without a record;
/// - the loss is `Bucket::delete` of `cells/c/own.json`;
/// - node B's claim read is `Ownership::read_owner_for_claim`, the call behind
///   `Effect::ReadOwner`, which refuses the cell: no record beside the marker;
/// - the core answers `Ok(None)` with `CasGuard::Absent` at epoch one
///   (`crates/logic/lib.rs`, `Event::OwnerRead`), simulated here by calling
///   `cas_owner(Absent, 1)` directly instead of running the actor.
#[tokio::test]
async fn a_lost_record_without_ltx_does_not_admit_a_second_first_claim() {
    crate::asyncrt::install_test_host_runtime();
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::open_dev(&dir.path().join("bucket.db")).unwrap();
    let a = node(&bucket, "node-a");
    let b = node(&bucket, "node-b");

    let first = a.cas_owner("c", CasGuard::Absent, 1).await.unwrap();
    assert!(matches!(first, CasOutcome::Applied));
    assert!(a
        .read_owner("c", crate::ownership_store::RecordReader::Claim)
        .await
        .unwrap()
        .is_some());

    bucket.delete("cells/c/own.json").await.unwrap();
    // The claim left no LTX, only its marker, and the marker is what B finds.
    assert_eq!(
        bucket
            .list_names("cells/c/ltx", 2, |_| false)
            .await
            .unwrap(),
        ["claim.json"]
    );

    // Refused is either a failed read or a rejected create.
    let refused = match b.read_owner_for_claim("c").await {
        Err(_) => true,
        Ok(Some(_)) => true,
        Ok(None) => matches!(
            b.cas_owner("c", CasGuard::Absent, 1).await.unwrap(),
            CasOutcome::Rejected
        ),
    };
    assert!(
        refused,
        "node-b claimed `c` as a new cell at epoch 1 after node-a's record was lost; \
         node-a still serves it"
    );
}

/// An operator's repair: a released record at the newest `e<N>` prefix plus
/// 2^20. A claim reads it as an ordinary record, over LTX that it has, and the
/// takeover at the next epoch applies.
#[tokio::test]
async fn a_released_record_far_above_the_newest_prefix_is_claimed_at_the_next_epoch() {
    crate::asyncrt::install_test_host_runtime();
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::open_dev(&dir.path().join("bucket.db")).unwrap();
    let node_b = node(&bucket, "node-b");
    let newest = 7_u64;
    let repaired = newest + (1 << 20);

    bucket
        .put(
            "cells/c/ltx/e7/0000/0000000000000001-0000000000000001.ltx",
            b"ltx".to_vec(),
        )
        .await
        .unwrap();
    bucket
        .put(
            "cells/c/own.json",
            format!(r#"{{"node": "", "epoch": {repaired}}}"#).into_bytes(),
        )
        .await
        .unwrap();

    let record = node_b
        .read_owner_for_claim("c")
        .await
        .unwrap()
        .expect("the repaired record is read, not refused");
    assert_eq!((record.node, record.epoch), (None, repaired));
    let claimed = node_b
        .cas_owner("c", CasGuard::Match(record.etag), repaired + 1)
        .await
        .unwrap();
    assert!(matches!(claimed, CasOutcome::Applied));
}
