//! The claim marker on the reader side, against a store that counts its
//! requests: what a claim reads and writes over a record that names the two new
//! fields, what the listing answers, and that a claim over a record that names
//! neither sends the requests it always did.

// The tests edit objects from the outside, so they are not part of the
// execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::actor::Ownership;
use crate::bucket::{Bucket, StorageBackend};
use crate::cell_directory_runs::testing::Counting;
use crate::session::{Mode, Session};
use celld_logic::Failure;
use std::sync::atomic::Ordering::SeqCst;

const MINE: &str = "node-a";
const THEIRS: &str = "node-b";
const CELL: &str = "c";

struct Rig {
    counting: Arc<Counting>,
    bucket: Bucket,
    _dir: tempfile::TempDir,
}

fn rig() -> Rig {
    rig_at("")
}

/// A rig whose keys all begin with `prefix`, as a bucket opened with a key prefix.
fn rig_at(prefix: &str) -> Rig {
    crate::asyncrt::install_test_host_runtime();
    let dir = tempfile::tempdir().unwrap();
    let counting = Arc::new(Counting::default());
    let local =
        Arc::new(crate::local_store::LocalStore::open(dir.path().join("db.sqlite")).unwrap());
    let bucket = Bucket::for_test(counting.clone(), local, prefix, StorageBackend::Local);
    Rig {
        counting,
        bucket,
        _dir: dir,
    }
}

impl Rig {
    fn node(&self, name: &str) -> Ownership {
        Ownership::Bucket(Arc::new(BucketOwnership::new(
            self.bucket.clone(),
            self.bucket.clone(),
            name.to_owned(),
            "key".to_owned(),
        )))
    }

    /// Forget the requests so far.
    fn reset(&self) {
        self.counting.touched.lock().unwrap().clear();
        self.counting.requests.store(0, SeqCst);
        self.counting.reset();
    }

    /// The keys of the requests since the last reset, in order.
    fn keys(&self) -> Vec<String> {
        self.counting.touched.lock().unwrap().clone()
    }

    async fn put(&self, key: &str, body: &str) -> String {
        self.bucket
            .put_cas(key, body.as_bytes().to_vec(), None)
            .await
            .unwrap()
            .expect("the key was free")
    }

    async fn record(&self, body: &str) -> String {
        self.put(&format!("cells/{CELL}/own.json"), body).await
    }

    async fn marker(&self, nonce: &str) {
        self.put(
            &format!("cells/{CELL}/ltx/claim.json"),
            &format!(r#"{{"v":1,"nonce":"{nonce}","node":"x","epoch":1}}"#),
        )
        .await;
    }

    async fn ltx(&self) {
        self.put(&format!("cells/{CELL}/ltx/e1/0000/0001-0001.ltx"), "ltx")
            .await;
    }

    async fn text(&self, key: &str) -> Option<String> {
        self.bucket
            .get(key)
            .await
            .unwrap()
            .map(|(bytes, _)| String::from_utf8(bytes.to_vec()).unwrap())
    }

    async fn record_text(&self) -> serde_json::Value {
        serde_json::from_str(&self.text(&format!("cells/{CELL}/own.json")).await.unwrap()).unwrap()
    }

    async fn marker_nonce(&self) -> Option<String> {
        let text = self.text(&format!("cells/{CELL}/ltx/claim.json")).await?;
        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
        Some(json["nonce"].as_str().unwrap().to_owned())
    }
}

fn bucket_of(node: &Ownership) -> &Arc<BucketOwnership> {
    match node {
        Ownership::Bucket(bucket) => bucket,
        Ownership::Memory(_) => unreachable!("a bucket node"),
    }
}

const OWN: &str = "cells/c/own.json";
const LTX: &str = "cells/c/ltx";
const MARKER: &str = "cells/c/ltx/claim.json";

// ---- the listing ----

#[tokio::test]
async fn the_listing_answers_in_three_ways_with_one_request() {
    let rig = rig();
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);

    rig.reset();
    assert_eq!(bucket.ltx_listing(CELL).await.unwrap(), Listing::Empty);
    assert_eq!(rig.keys(), [LTX]);
    assert_eq!(rig.counting.lists.load(SeqCst), 1);

    rig.marker("n1").await;
    rig.reset();
    assert_eq!(bucket.ltx_listing(CELL).await.unwrap(), Listing::MarkerOnly);
    assert_eq!(rig.keys(), [LTX], "one listing, one request");

    rig.ltx().await;
    rig.reset();
    assert_eq!(bucket.ltx_listing(CELL).await.unwrap(), Listing::Ltx);
    assert_eq!(rig.keys(), [LTX], "the marker is not a second request");
}

/// The names that the listing returns carry the key prefix; if it were not
/// stripped, the marker would read as another object and a cell that holds only
/// the marker would read as one with LTX.
#[tokio::test]
async fn the_listing_tells_the_marker_from_ltx_under_a_key_prefix() {
    let rig = rig_at("fleet/");
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);
    assert_eq!(bucket.ltx_listing(CELL).await.unwrap(), Listing::Empty);
    rig.marker("n1").await;
    rig.reset();
    assert_eq!(bucket.ltx_listing(CELL).await.unwrap(), Listing::MarkerOnly);
    assert_eq!(rig.keys(), ["fleet/cells/c/ltx"], "one request");
    rig.ltx().await;
    assert_eq!(bucket.ltx_listing(CELL).await.unwrap(), Listing::Ltx);
}

#[tokio::test]
async fn an_object_beside_ltx_counts_as_ltx_and_the_marker_alone_does_not() {
    let rig = rig();
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);
    rig.put("cells/c/ltx/retired.json", "{}").await;
    assert_eq!(
        bucket.ltx_listing(CELL).await.unwrap(),
        Listing::Ltx,
        "as it was before the marker"
    );
    let other = self::rig();
    let node = other.node(MINE);
    other.ltx().await;
    assert_eq!(
        bucket_of(&node).ltx_listing(CELL).await.unwrap(),
        Listing::Ltx
    );
}

// ---- no request in normal operation ----

#[tokio::test]
async fn a_first_claim_sends_the_requests_it_always_did() {
    let rig = rig();
    let node = rig.node(MINE);
    rig.reset();
    assert!(node.read_owner_for_claim(CELL).await.unwrap().is_none());
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Absent, 1)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    // The read of the record, the one listing, the create-only write.
    assert_eq!(rig.keys(), [OWN, LTX, OWN]);
    assert_eq!(rig.counting.requests.load(SeqCst), 3);
    assert_eq!(rig.counting.lists.load(SeqCst), 1);
    assert_eq!(rig.counting.puts.load(SeqCst), 1);
    assert_eq!(
        rig.record_text().await,
        serde_json::json!({"node": MINE, "epoch": 1}),
        "no claim, no mark: this build writes no marker"
    );
    assert!(rig.marker_nonce().await.is_none());
}

/// A claim over a record that names neither field, or says `marked`, or a
/// released one, reads the record and writes the next: no listing, no marker.
#[tokio::test]
async fn a_claim_over_a_record_without_a_claim_sends_the_requests_it_always_did() {
    for (body, written) in [
        (
            r#"{"node":"node-b","epoch":3}"#,
            serde_json::json!({"node": MINE, "epoch": 4}),
        ),
        (
            r#"{"node":"node-b","epoch":3,"marked":true}"#,
            serde_json::json!({"node": MINE, "epoch": 4, "marked": true}),
        ),
        (
            r#"{"node":"","epoch":3}"#,
            serde_json::json!({"node": MINE, "epoch": 4}),
        ),
        (
            r#"{"node":"node-a","epoch":3,"marked":true}"#,
            serde_json::json!({"node": MINE, "epoch": 4, "marked": true}),
        ),
    ] {
        let rig = rig();
        rig.record(body).await;
        let node = rig.node(MINE);
        rig.reset();
        let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
        let outcome = bucket_of(&node)
            .cas_owner(CELL, CasGuard::Match(record.etag), 4)
            .await
            .unwrap();
        assert!(matches!(outcome, CasOutcome::Applied), "{body}");
        assert_eq!(rig.keys(), [OWN, OWN], "{body}");
        assert_eq!(rig.counting.requests.load(SeqCst), 2, "{body}");
        assert_eq!(rig.record_text().await, written, "{body}");
        assert!(rig.marker_nonce().await.is_none(), "{body}");
    }
}

// ---- a record that carries a claim ----

/// The claimer stopped between its two writes: the marker is absent, and the
/// claim over its record writes it, with the record's nonce.
#[tokio::test]
async fn a_takeover_over_a_claim_whose_marker_is_missing_writes_the_marker() {
    let rig = rig();
    rig.record(r#"{"node":"node-b","epoch":1,"claim":"n1"}"#)
        .await;
    let node = rig.node(MINE);
    rig.reset();
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    assert_eq!(
        rig.keys(),
        [OWN],
        "another node's record is checked at the write"
    );
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    // The marker read, its create-only write, then the record.
    assert_eq!(rig.keys(), [OWN, MARKER, MARKER, OWN]);
    assert_eq!(rig.marker_nonce().await.as_deref(), Some("n1"));
    assert_eq!(
        rig.record_text().await,
        serde_json::json!({"node": MINE, "epoch": 2, "marked": true}),
        "promoted by the marker this claim wrote, and the claim is gone"
    );
}

#[tokio::test]
async fn a_takeover_over_a_claim_the_marker_confirms_reads_it_once() {
    let rig = rig();
    rig.record(r#"{"node":"node-b","epoch":1,"claim":"n1"}"#)
        .await;
    rig.marker("n1").await;
    let node = rig.node(MINE);
    rig.reset();
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(rig.keys(), [OWN, MARKER, OWN], "one marker read, no write");
    assert_eq!(rig.counting.puts.load(SeqCst), 1);
    assert_eq!(rig.record_text().await["marked"], true);
}

/// The marker names another claim: the record is not the claim it proves, and
/// the cell is refused and held, with nothing written.
#[tokio::test]
async fn a_takeover_over_a_claim_the_marker_contradicts_is_refused_and_held() {
    let rig = rig();
    let before = r#"{"node":"node-b","epoch":1,"claim":"n1"}"#;
    rig.record(before).await;
    rig.marker("other").await;
    let node = rig.node(MINE);
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    rig.reset();
    let refused = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await;
    assert!(refused.is_err(), "the claim is answered with an error");
    assert_eq!(
        rig.keys(),
        [MARKER],
        "the marker is read, and nothing is written"
    );
    assert_eq!(rig.counting.puts.load(SeqCst), 0);
    assert_eq!(
        rig.text(OWN).await.as_deref(),
        Some(before),
        "the record is as it was"
    );
    // The read that settles the claim refuses, from the hold, without a request.
    rig.reset();
    assert_eq!(
        node.read_owner_for_claim(CELL).await.unwrap_err(),
        Failure::Definite
    );
    assert_eq!(rig.counting.requests.load(SeqCst), 0, "held");
}

/// The claim of this node whose answer was lost: the read that settles it is
/// the check, because the core activates such a record without another write.
#[tokio::test]
async fn the_read_that_settles_its_own_claim_finishes_the_marker_once() {
    let rig = rig();
    rig.record(r#"{"node":"node-a","epoch":1,"claim":"n1"}"#)
        .await;
    let node = rig.node(MINE);
    rig.reset();
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    assert_eq!(rig.keys(), [OWN, MARKER, MARKER]);
    assert_eq!(rig.marker_nonce().await.as_deref(), Some("n1"));
    // The wake that follows replaces the record: it does not read the marker
    // again, and it promotes what the settling read confirmed.
    rig.reset();
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(rig.keys(), [OWN]);
    assert_eq!(rig.record_text().await["marked"], true);
}

#[tokio::test]
async fn the_read_that_settles_its_own_claim_is_refused_when_the_marker_is_another() {
    let rig = rig();
    rig.record(r#"{"node":"node-a","epoch":1,"claim":"n1"}"#)
        .await;
    rig.marker("n2").await;
    let node = rig.node(MINE);
    assert_eq!(
        node.read_owner_for_claim(CELL).await.unwrap_err(),
        Failure::Definite
    );
    rig.reset();
    assert_eq!(
        node.read_owner_for_claim(CELL).await.unwrap_err(),
        Failure::Definite
    );
    assert_eq!(
        rig.counting.requests.load(SeqCst),
        0,
        "held for ten seconds"
    );
}

/// A record the claim path did not read is read again, and a claim whose record
/// changed meanwhile is lost, not written.
#[tokio::test]
async fn a_claim_whose_record_was_not_read_here_reads_it_and_is_lost_if_it_changed() {
    let rig = rig();
    let etag = rig
        .record(r#"{"node":"node-b","epoch":1,"marked":true}"#)
        .await;
    let node = rig.node(MINE);
    rig.reset();
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(etag), 2)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(
        rig.keys(),
        [OWN, OWN],
        "the read of the record, then the write"
    );
    assert_eq!(rig.record_text().await["marked"], true, "carried over");

    let lost = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match("stale".into()), 3)
        .await
        .unwrap();
    assert!(matches!(lost, CasOutcome::Rejected));
    assert_eq!(rig.record_text().await["epoch"], 2);
}

// ---- the records kept for the claim that follows a read ----

#[test]
fn the_records_kept_for_a_claim_are_bounded_by_age_and_by_count() {
    let seen = |read_ms: u64| SeenRecord {
        etag: "e".into(),
        epoch: 1,
        marks: Marks::default(),
        confirmed: false,
        read_ms,
    };
    let kept = SeenRecords::default();
    for index in 0..SEEN_RECORDS_CAP {
        kept.set(&format!("c{index}"), seen(0));
    }
    // A read after the keep time drops what nobody claimed.
    kept.set("fresh", seen(SEEN_RECORDS_KEEP_MS + 1));
    assert_eq!(kept.0.lock().unwrap().len(), 1);
    assert!(kept.take("fresh", "e").is_some());
    assert!(kept.take("fresh", "e").is_none(), "used once");

    // More cells than the cap inside one keep time: the map still holds the cap.
    for index in 0..=SEEN_RECORDS_CAP {
        kept.set(&format!("c{index}"), seen(1));
    }
    assert!(kept.0.lock().unwrap().len() <= SEEN_RECORDS_CAP);
    // A record of another etag is not the one that was read.
    kept.set("one", seen(2));
    assert!(kept.take("one", "other").is_none());
}

// ---- release and re-tag ----

/// A release writes the fields it read, and never promotes.
#[tokio::test]
async fn a_release_copies_the_fields_it_read() {
    for (body, expected) in [
        (
            r#"{"node":"node-a","epoch":4}"#,
            serde_json::json!({"node": "", "epoch": 4}),
        ),
        (
            r#"{"node":"node-a","epoch":4,"claim":"n1"}"#,
            serde_json::json!({"node": "", "epoch": 4, "claim": "n1"}),
        ),
        (
            r#"{"node":"node-a","epoch":4,"marked":true}"#,
            serde_json::json!({"node": "", "epoch": 4, "marked": true}),
        ),
    ] {
        let rig = rig();
        rig.record(body).await;
        let node = rig.node(MINE);
        let outcome = bucket_of(&node).release_owner(CELL, 4).await.unwrap();
        assert!(matches!(outcome, CasOutcome::Applied), "{body}");
        assert_eq!(rig.record_text().await, expected, "{body}");
        assert!(
            rig.marker_nonce().await.is_none(),
            "a release writes no marker"
        );
    }
}

#[tokio::test]
async fn a_retag_keeps_the_fields_it_read() {
    for body in [
        r#"{"node":"node-a","epoch":4,"by":"aa"}"#,
        r#"{"node":"node-a","epoch":4,"by":"aa","claim":"n1"}"#,
        r#"{"node":"node-a","epoch":4,"by":"aa","marked":true}"#,
    ] {
        let rig = rig();
        rig.record(body).await;
        let node = rig.node(MINE);
        assert!(bucket_of(&node)
            .retag_owner(CELL, 4, "aa", "bb")
            .await
            .unwrap());
        let mut expected: serde_json::Value = serde_json::from_str(body).unwrap();
        expected["by"] = "bb".into();
        assert_eq!(rig.record_text().await, expected, "{body}");
    }
}

// ---- a marker without a record ----

/// A marker is a trace of a claim as LTX is: a record that is absent beside it
/// is lost, and the cell is refused and held.
#[tokio::test]
async fn a_marker_without_a_record_refuses_the_cell() {
    for with_ltx in [false, true] {
        let rig = rig();
        rig.marker("n1").await;
        if with_ltx {
            rig.ltx().await;
        }
        let node = rig.node(MINE);
        rig.reset();
        assert_eq!(
            node.read_owner_for_claim(CELL).await.unwrap_err(),
            Failure::Definite
        );
        // The read, the listing, and the read that proves the loss.
        assert_eq!(rig.keys(), [OWN, LTX, OWN], "ltx {with_ltx}");
        rig.reset();
        assert_eq!(
            node.read_owner_for_claim(CELL).await.unwrap_err(),
            Failure::Definite
        );
        assert_eq!(
            rig.counting.requests.load(SeqCst),
            0,
            "held, ltx {with_ltx}"
        );
        assert!(rig.text(OWN).await.is_none(), "nothing was claimed");
    }
}

/// The record that appears between the first read and the listing is a claim
/// made elsewhere, not a loss: the listing that finds the marker is followed by
/// a read that finds the record.
#[tokio::test]
async fn a_claim_made_between_the_read_and_the_listing_is_not_a_loss() {
    let rig = rig();
    rig.marker("n1").await;
    rig.record(r#"{"node":"node-b","epoch":1,"claim":"n1"}"#)
        .await;
    let node = rig.node(MINE);
    // The first read finds it, so the cell is judged as a record.
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    assert_eq!(record.node.as_deref(), Some(THEIRS));
}

// ---- the registry and the directory ----

#[test]
fn the_registry_audit_counts_ltx_and_not_the_marker() {
    use crate::registry_objects::{cell_of_ltx_key, cell_of_ltx_object};
    assert_eq!(
        cell_of_ltx_object("p/", "p/cells/a:1/ltx/e3/0000/0001.ltx"),
        Some("a:1")
    );
    assert_eq!(
        cell_of_ltx_object("p/", "p/cells/a:1/ltx/retired.json"),
        Some("a:1"),
        "anything else under ltx/ counts as before"
    );
    assert_eq!(
        cell_of_ltx_object("p/", "p/cells/a:1/ltx/claim.json"),
        None,
        "the marker is no LTX"
    );
    assert_eq!(
        cell_of_ltx_key("p/", "p/cells/a:1/ltx/claim.json"),
        Some("a:1"),
        "the writers' gates still hold it back like any key under ltx/"
    );
}

// ---- the birth-form guard ----

mod birth_guard {
    use super::*;
    use crate::session_reader::Verdict;
    use crate::session_store::{self as store, Chunk, Header, State};

    /// A sealed session, its header and one chunk, and the scope of its first id.
    /// A sealed header is kept by tag for the life of the process, so each test
    /// has a tag of its own.
    async fn sealed(rig: &Rig, tag: u8) -> (Session, String) {
        crate::session::register_class("script", "Agent");
        let session = Session::with_tag(Mode::Read, [tag; 8], &[]);
        let tag = session.tag();
        let header = Header {
            node: THEIRS.into(),
            generation: "g".into(),
            mode: Mode::Read,
            state: State::Sealed,
            chunks: 1,
            rev: 1,
            key: crate::session::hex(session.counter_key_for_tests()),
            lost: false,
        };
        store::create_header(&rig.bucket, &tag, &header)
            .await
            .unwrap();
        let (_, token) = store::create_chunk(&rig.bucket, &tag, 0).await.unwrap();
        let sealed = Chunk {
            state: State::Sealed,
            rev: 1,
            ..Chunk::default()
        };
        store::swap_chunk(&rig.bucket, &tag, 0, &sealed, &token)
            .await
            .unwrap();
        let key = crate::engine_api::durable_object_id_key(&crate::engine_api::namespace_key(
            "script", "Agent",
        ));
        let id = crate::engine_api::tagged_object_id(
            &key,
            session.tag_bytes(),
            crate::session::encrypt_counter(session.counter_key_for_tests(), 0),
        );
        let scope = format!("Agent:{}", crate::engine_api::durable_object_id_hex(&id));
        (session, scope)
    }

    /// The birth-form record of the minting session at epoch 1, which no grant
    /// covers.
    fn birth_record(session: &Session, etag: &str) -> (OwnerRecord, OwnerForm) {
        (
            OwnerRecord {
                node: Some(THEIRS.into()),
                epoch: 1,
                etag: etag.into(),
                by: Some(session.tag()),
            },
            OwnerForm {
                birth: true,
                ..OwnerForm::default()
            },
        )
    }

    async fn put_at(rig: &Rig, scope: &str, key: &str, body: &str) -> String {
        rig.put(&format!("cells/{scope}/{key}"), body).await
    }

    #[tokio::test]
    async fn a_birth_form_record_over_a_cell_with_nothing_under_ltx_is_replaced() {
        let rig = rig();
        let (session, scope) = sealed(&rig, 0xc1).await;
        let node = rig.node(MINE);
        let (record, form) = birth_record(&session, "e");
        let verdict = bucket_of(&node)
            .judge_tagged(&scope, Some((&record, &form)))
            .await
            .unwrap();
        assert_eq!(verdict, Verdict::Proceed);
    }

    #[tokio::test]
    async fn a_birth_form_record_over_a_cell_with_only_the_marker_is_refused() {
        let rig = rig();
        let (session, scope) = sealed(&rig, 0xc2).await;
        let own = format!(
            r#"{{"node":"{THEIRS}","epoch":1,"by":"{}","birth":true}}"#,
            session.tag()
        );
        let etag = put_at(&rig, &scope, "own.json", &own).await;
        put_at(&rig, &scope, "ltx/claim.json", r#"{"v":1,"nonce":"n1"}"#).await;
        let node = rig.node(MINE);
        let (record, form) = birth_record(&session, &etag);
        rig.reset();
        let verdict = bucket_of(&node)
            .judge_tagged(&scope, Some((&record, &form)))
            .await
            .unwrap();
        assert_eq!(
            verdict,
            Verdict::Refuse("a birth-form record over a cell that has a claim marker")
        );
        // The listing, and the read of the record that shows it is unchanged.
        let keys = rig.keys();
        assert!(
            keys.iter().filter(|key| key.ends_with("/ltx")).count() == 1
                && keys.iter().filter(|key| key.ends_with("/own.json")).count() == 1,
            "{keys:?}"
        );
    }

    #[tokio::test]
    async fn a_birth_form_record_over_a_cell_with_ltx_keeps_its_reason() {
        let rig = rig();
        let (session, scope) = sealed(&rig, 0xc3).await;
        let own = format!(
            r#"{{"node":"{THEIRS}","epoch":1,"by":"{}","birth":true}}"#,
            session.tag()
        );
        let etag = put_at(&rig, &scope, "own.json", &own).await;
        put_at(&rig, &scope, "ltx/e1/0000/0001-0001.ltx", "ltx").await;
        let node = rig.node(MINE);
        let (record, form) = birth_record(&session, &etag);
        let verdict = bucket_of(&node)
            .judge_tagged(&scope, Some((&record, &form)))
            .await
            .unwrap();
        assert_eq!(
            verdict,
            Verdict::Refuse("a birth-form record over a cell that has LTX"),
            "the line that docs/guarantees.md quotes"
        );
    }

    /// The record was read before the listing. A claim that another node made in
    /// between shows in the listing, and the record read again is another one:
    /// the cell is judged again by that record, and is not reported as lost.
    #[tokio::test]
    async fn a_record_that_changed_under_the_guard_is_judged_again_and_not_refused() {
        let rig = rig();
        let (session, scope) = sealed(&rig, 0xc4).await;
        // What is stored now is a later, plain record of the minting session.
        put_at(
            &rig,
            &scope,
            "own.json",
            &format!(
                r#"{{"node":"{THEIRS}","epoch":2,"by":"{}"}}"#,
                session.tag()
            ),
        )
        .await;
        put_at(&rig, &scope, "ltx/claim.json", r#"{"v":1,"nonce":"n1"}"#).await;
        let node = rig.node(MINE);
        // What this node read before the listing: the birth record, with an etag
        // that is no longer the stored one.
        let (record, form) = birth_record(&session, "stale");
        let verdict = bucket_of(&node)
            .judge_tagged(&scope, Some((&record, &form)))
            .await
            .unwrap();
        assert_eq!(verdict, Verdict::Proceed);
        assert!(
            !bucket_of(&node).lost_record_held(&scope, crate::asyncrt::mono_ms()),
            "no hold: nothing was lost"
        );
    }
}
