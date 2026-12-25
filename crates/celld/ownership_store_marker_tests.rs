//! The claim marker, against a store that counts its requests and can fail them:
//! what a first claim writes and in which order, what a claim reads and writes
//! over a record that names the two fields or neither, what the listing answers,
//! the crash points of a claim, and what the birth-form guard does with a marker.

// The tests edit objects from the outside, so they are not part of the
// execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::actor::Ownership;
use crate::bucket::{Bucket, StorageBackend};
use crate::cell_directory_runs::testing::Counting;
use crate::session::{Mode, Session};
use celld_logic::Failure;
use object_store::path::Path;
use std::sync::atomic::Ordering::SeqCst;

const MINE: &str = "node-a";
const THEIRS: &str = "node-b";
const CELL: &str = "c";

struct Rig {
    counting: Arc<Counting>,
    shaped: Arc<Shaped>,
    bucket: Bucket,
    _dir: tempfile::TempDir,
}

/// The counting store, which can also fail a request, apply a write and then fail
/// it, count the names a listing hands out, and change an object as a listing
/// starts. It does nothing of this until a test asks.
#[derive(Debug)]
struct Shaped {
    inner: Arc<Counting>,
    /// The next read of a key that ends so fails.
    fail_get: std::sync::Mutex<Vec<String>>,
    /// The next write of a key that ends so fails, applied or not.
    fail_put: std::sync::Mutex<Vec<String>>,
    put_applies_then_fails: std::sync::atomic::AtomicBool,
    /// The next write of a key that ends so is answered "exists" and not applied:
    /// a conflict that leaves nothing behind.
    reject_put: std::sync::Mutex<Vec<String>>,
    /// Names that listings handed out.
    pulled: Arc<std::sync::atomic::AtomicUsize>,
    /// An object written every time a listing under `.../ltx` starts.
    churn: std::sync::Mutex<Option<(String, String)>>,
    /// An object written once, when the first listing under `.../ltx` starts, as
    /// a write that lands late does.
    late: std::sync::Mutex<Option<(String, String)>>,
}

impl std::fmt::Display for Shaped {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.inner, formatter)
    }
}

fn injected() -> object_store::Error {
    object_store::Error::Generic {
        store: "shaped",
        source: "injected".into(),
    }
}

fn take_match(list: &std::sync::Mutex<Vec<String>>, location: &Path) -> bool {
    let mut list = list.lock().unwrap();
    match list
        .iter()
        .position(|suffix| location.as_ref().ends_with(suffix.as_str()))
    {
        Some(index) => {
            list.remove(index);
            true
        }
        None => false,
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for Shaped {
    async fn put_opts(
        &self,
        location: &Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if take_match(&self.reject_put, location) {
            return Err(object_store::Error::AlreadyExists {
                path: location.to_string(),
                source: "conflict that left nothing".into(),
            });
        }
        if take_match(&self.fail_put, location) {
            if self.put_applies_then_fails.load(SeqCst) {
                self.inner.put_opts(location, payload, options).await?;
            }
            return Err(injected());
        }
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if take_match(&self.fail_get, location) {
            return Err(injected());
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        use object_store::ObjectStoreExt as _;
        let inner = self.inner.clone();
        let prefix = prefix.cloned();
        let listing_ltx = prefix
            .as_ref()
            .is_some_and(|prefix| prefix.as_ref().ends_with("/ltx"));
        let churn = listing_ltx
            .then(|| {
                let late = self.late.lock().unwrap().take();
                late.or_else(|| self.churn.lock().unwrap().clone())
            })
            .flatten();
        // The names are counted where the caller pulls them.
        let pulled = self.pulled.clone();
        futures_util::stream::once(async move {
            if let Some((key, body)) = churn {
                let _ = inner.put(&Path::from(key), body.into_bytes().into()).await;
            }
            inner.list(prefix.as_ref())
        })
        .flatten()
        .inspect(move |_| {
            pulled.fetch_add(1, SeqCst);
        })
        .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn rig() -> Rig {
    rig_at("")
}

/// A rig whose keys all begin with `prefix`, as a bucket opened with a key prefix.
fn rig_at(prefix: &str) -> Rig {
    crate::asyncrt::install_test_host_runtime();
    let dir = tempfile::tempdir().unwrap();
    let counting = Arc::new(Counting::default());
    let shaped = Arc::new(Shaped {
        inner: counting.clone(),
        fail_get: Default::default(),
        fail_put: Default::default(),
        reject_put: Default::default(),
        put_applies_then_fails: Default::default(),
        pulled: Default::default(),
        churn: Default::default(),
        late: Default::default(),
    });
    let local =
        Arc::new(crate::local_store::LocalStore::open(dir.path().join("db.sqlite")).unwrap());
    let bucket = Bucket::for_test(shaped.clone(), local, prefix, StorageBackend::Local);
    Rig {
        counting,
        shaped,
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

    async fn marker_nonce_of(&self, scope: &str) -> Option<String> {
        let text = self.text(&format!("cells/{scope}/ltx/claim.json")).await?;
        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
        Some(json["nonce"].as_str().unwrap().to_owned())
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
async fn any_object_but_the_marker_counts_as_ltx() {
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

/// The first object that is not the marker answers: a cell with LTX takes one name
/// of the listing, as before the marker, so a store that hands out one key at a
/// time is not asked for another page.
#[tokio::test]
async fn the_listing_takes_no_more_names_than_it_needs() {
    let rig = rig();
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);
    let pulled = |rig: &Rig| rig.shaped.pulled.swap(0, SeqCst);

    rig.ltx().await;
    rig.put("cells/c/ltx/e1/0000/0002-0002.ltx", "ltx").await;
    pulled(&rig);
    assert_eq!(bucket.ltx_listing(CELL).await.unwrap(), Listing::Ltx);
    assert_eq!(pulled(&rig), 1, "LTX: one name");

    rig.marker("n1").await;
    assert_eq!(bucket.ltx_listing(CELL).await.unwrap(), Listing::Ltx);
    assert_eq!(pulled(&rig), 2, "the marker, then the first other name");

    let only = self::rig();
    only.marker("n1").await;
    let node = only.node(MINE);
    assert_eq!(
        bucket_of(&node).ltx_listing(CELL).await.unwrap(),
        Listing::MarkerOnly
    );
    assert_eq!(pulled(&only), 1, "the marker is all there is");
}

// ---- the requests of a claim ----

/// A first claim: the read of the record, the one listing, the create-only write
/// of the record with a nonce, and the create-only write of the marker with the
/// same one. A cell that acts after it finds both.
#[tokio::test]
async fn a_first_claim_writes_its_record_and_then_the_marker_with_one_nonce() {
    let rig = rig();
    let node = rig.node(MINE);
    rig.reset();
    assert!(node.read_owner_for_claim(CELL).await.unwrap().is_none());
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Absent, 1)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(rig.keys(), [OWN, LTX, OWN, MARKER]);
    assert_eq!(rig.counting.requests.load(SeqCst), 4);
    assert_eq!(rig.counting.lists.load(SeqCst), 1);
    assert_eq!(rig.counting.puts.load(SeqCst), 2);
    let record = rig.record_text().await;
    let nonce = rig.marker_nonce().await.expect("the marker is there");
    assert_eq!(record["claim"], nonce.as_str(), "{record}");
    assert_eq!(nonce.len(), 16);
    assert!(record.get("marked").is_none());
}

/// The same node wakes the cell after an eviction that kept its record. The
/// record still says `claim`, and this process wrote the marker, so the wake does
/// not read it: a read and a write of the record, and `marked` after it.
#[tokio::test]
async fn a_wake_by_the_process_that_claimed_does_not_read_the_marker() {
    let rig = rig();
    let node = rig.node(MINE);
    assert!(node.read_owner_for_claim(CELL).await.unwrap().is_none());
    bucket_of(&node)
        .cas_owner(CELL, CasGuard::Absent, 1)
        .await
        .unwrap();
    rig.reset();
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(rig.keys(), [OWN, OWN]);
    assert_eq!(rig.record_text().await["marked"], true);
    assert!(rig.record_text().await.get("claim").is_none());

    // A process that did not write it reads the marker once, at its first claim,
    // and not at the next.
    let first = self::rig();
    first
        .record(r#"{"node":"node-a","epoch":1,"claim":"n1"}"#)
        .await;
    first.marker("n1").await;
    let node = first.node(MINE);
    first.reset();
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    assert_eq!(first.keys(), [OWN, MARKER], "one marker read, by the read");
    bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await
        .unwrap();
    assert_eq!(first.keys(), [OWN, MARKER, OWN], "none at the claim");
    node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    assert_eq!(first.keys().len(), 4, "the next read is of the record only");
}

/// A claim over a record that says `marked` reads it and writes the next: no
/// listing, no marker.
#[tokio::test]
async fn a_claim_over_a_marked_record_sends_the_requests_it_always_did() {
    for body in [
        r#"{"node":"node-b","epoch":3,"marked":true}"#,
        r#"{"node":"node-a","epoch":3,"marked":true}"#,
        r#"{"node":"","epoch":3,"marked":true}"#,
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
        assert_eq!(
            rig.record_text().await,
            serde_json::json!({"node": MINE, "epoch": 4, "marked": true}),
            "{body}"
        );
        assert!(rig.marker_nonce().await.is_none(), "{body}");
    }
}

/// A record that names neither field was written by an older binary. The claim
/// over it writes the marker, once, whatever is there, and says `marked`.
#[tokio::test]
async fn a_claim_over_a_record_without_the_fields_writes_the_marker_once() {
    for body in [
        r#"{"node":"node-b","epoch":3}"#,
        r#"{"node":"","epoch":3}"#,
        r#"{"node":"node-a","epoch":3}"#,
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
        assert_eq!(rig.keys(), [OWN, MARKER, OWN], "{body}");
        assert_eq!(
            rig.record_text().await,
            serde_json::json!({"node": MINE, "epoch": 4, "marked": true}),
            "{body}"
        );
        assert!(rig.marker_nonce().await.is_some(), "{body}");
        // The next claim is over a record that says so.
        let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
        rig.reset();
        bucket_of(&node)
            .cas_owner(CELL, CasGuard::Match(record.etag), 5)
            .await
            .unwrap();
        assert_eq!(rig.keys(), [OWN], "{body}");
    }
}

/// The marker is there already, written by someone else: it is a trace of a claim
/// all the same, and the backfill accepts it.
#[tokio::test]
async fn the_backfill_accepts_a_marker_that_is_there() {
    let rig = rig();
    rig.record(r#"{"node":"node-b","epoch":3}"#).await;
    rig.marker("other").await;
    let node = rig.node(MINE);
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 4)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(rig.marker_nonce().await.as_deref(), Some("other"));
    assert_eq!(rig.record_text().await["marked"], true);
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

// ---- requests that fail ----

/// Read the record of a cell that another node holds, for a claim over it.
async fn read_theirs(rig: &Rig, body: &str) -> (Ownership, String) {
    rig.record(body).await;
    let node = rig.node(MINE);
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    (node, record.etag)
}

const THEIR_CLAIM: &str = r#"{"node":"node-b","epoch":1,"claim":"n1"}"#;

#[tokio::test]
async fn a_failed_read_of_the_marker_fails_the_claim_and_writes_nothing() {
    let rig = rig();
    let (node, etag) = read_theirs(&rig, THEIR_CLAIM).await;
    rig.shaped
        .fail_get
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    let claim = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(etag.clone()), 2)
        .await;
    assert!(claim.is_err());
    assert_eq!(rig.text(OWN).await.as_deref(), Some(THEIR_CLAIM));
    assert!(rig.marker_nonce().await.is_none());
    assert!(
        !bucket_of(&node).lost_record_held(CELL, crate::asyncrt::mono_ms()),
        "nothing is known to be lost, so nothing is held"
    );
    // The read that settles it, and the claim again, go through.
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(rig.record_text().await["marked"], true);
    assert_eq!(rig.marker_nonce().await.as_deref(), Some("n1"));
}

#[tokio::test]
async fn a_failed_write_of_the_marker_fails_the_claim_and_leaves_the_record() {
    let rig = rig();
    let (node, etag) = read_theirs(&rig, THEIR_CLAIM).await;
    rig.shaped
        .fail_put
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    let claim = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(etag), 2)
        .await;
    assert!(claim.is_err());
    assert_eq!(rig.text(OWN).await.as_deref(), Some(THEIR_CLAIM));
    assert!(rig.marker_nonce().await.is_none(), "it did not apply");
    assert!(!bucket_of(&node).lost_record_held(CELL, crate::asyncrt::mono_ms()));
}

/// The marker was written and its answer was an error: the next check finds it
/// and compares it, and does not write it again.
#[tokio::test]
async fn a_write_of_the_marker_that_applied_and_answered_with_an_error_is_found_next_time() {
    let rig = rig();
    let (node, etag) = read_theirs(&rig, THEIR_CLAIM).await;
    rig.shaped
        .fail_put
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    rig.shaped.put_applies_then_fails.store(true, SeqCst);
    let claim = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(etag), 2)
        .await;
    assert!(claim.is_err());
    assert_eq!(rig.marker_nonce().await.as_deref(), Some("n1"), "it landed");
    assert_eq!(rig.text(OWN).await.as_deref(), Some(THEIR_CLAIM));

    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    rig.reset();
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(
        rig.keys(),
        [MARKER, OWN],
        "read once, written once, no marker write"
    );
    assert_eq!(rig.record_text().await["marked"], true);
}

#[tokio::test]
async fn a_failed_read_while_a_claim_is_settled_fails_the_read_without_a_hold() {
    let rig = rig();
    rig.record(r#"{"node":"node-a","epoch":1,"claim":"n1"}"#)
        .await;
    let node = rig.node(MINE);
    rig.shaped
        .fail_get
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    assert_eq!(
        node.read_owner_for_claim(CELL).await.unwrap_err(),
        Failure::Definite
    );
    assert!(!bucket_of(&node).lost_record_held(CELL, crate::asyncrt::mono_ms()));
    assert!(rig.marker_nonce().await.is_none());
    // The next read does the check.
    assert!(node.read_owner_for_claim(CELL).await.unwrap().is_some());
    assert_eq!(rig.marker_nonce().await.as_deref(), Some("n1"));
}

// ---- the crash points of a first claim ----

/// Read the cell and claim it as a new one. Returns the outcome of the claim.
async fn first_claim(node: &Ownership) -> anyhow::Result<CasOutcome> {
    assert!(node.read_owner_for_claim(CELL).await.unwrap().is_none());
    bucket_of(node).cas_owner(CELL, CasGuard::Absent, 1).await
}

/// The claimer stops after its record. Its own settling read finishes the marker;
/// so does the claim of another node. The cell is never stuck.
#[tokio::test]
async fn a_claim_that_stopped_after_its_record_is_finished_by_whoever_reads_it() {
    for by_the_claimer in [true, false] {
        let rig = rig();
        let node = rig.node(MINE);
        rig.shaped
            .fail_put
            .lock()
            .unwrap()
            .push("ltx/claim.json".into());
        assert!(first_claim(&node).await.is_err(), "the answer is an error");
        assert!(rig.marker_nonce().await.is_none());
        let nonce = rig.record_text().await["claim"]
            .as_str()
            .unwrap()
            .to_owned();

        if by_the_claimer {
            // Its process forgot nothing, but the read that settles the claim
            // is the check that finishes it.
            let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
            assert_eq!(record.node.as_deref(), Some(MINE));
        } else {
            let other = rig.node(THEIRS);
            let record = other.read_owner_for_claim(CELL).await.unwrap().unwrap();
            let taken = bucket_of(&other)
                .cas_owner(CELL, CasGuard::Match(record.etag), 2)
                .await
                .unwrap();
            assert!(matches!(taken, CasOutcome::Applied));
            assert_eq!(rig.record_text().await["marked"], true);
        }
        assert_eq!(rig.marker_nonce().await.as_deref(), Some(nonce.as_str()));
    }
}

/// The record is lost between the two writes, and another node claims the cell as
/// new: nothing was acknowledged, so that is right, and the first claimer's marker
/// then loses and it does not act.
#[tokio::test]
async fn a_record_lost_between_the_two_writes_leaves_the_cell_to_the_next_claim() {
    let rig = rig();
    let first = rig.node(MINE);
    rig.shaped
        .fail_put
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    assert!(first_claim(&first).await.is_err());
    let first_nonce = rig.record_text().await["claim"]
        .as_str()
        .unwrap()
        .to_owned();
    rig.bucket.delete(OWN).await.unwrap();

    let second = rig.node(THEIRS);
    let outcome = first_claim(&second).await.unwrap();
    assert!(
        matches!(outcome, CasOutcome::Applied),
        "a new cell, nothing was lost"
    );
    let second_nonce = rig.marker_nonce().await.unwrap();
    assert_ne!(first_nonce, second_nonce);

    // The first claimer's marker write arrives late and finds another claim's.
    let refused = bucket_of(&first)
        .write_claim_marker(CELL, &first_nonce, 1)
        .await
        .unwrap();
    assert_eq!(refused, MarkerCheck::Refused);
    assert_eq!(rig.marker_nonce().await, Some(second_nonce));
}

/// A marker write that landed after a takeover, from the claim that was taken
/// over, finds the marker that the takeover wrote with its nonce.
#[tokio::test]
async fn a_marker_write_that_lands_after_a_takeover_finds_its_own_marker() {
    let rig = rig();
    let first = rig.node(MINE);
    rig.shaped
        .fail_put
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    assert!(first_claim(&first).await.is_err());
    let nonce = rig.record_text().await["claim"]
        .as_str()
        .unwrap()
        .to_owned();
    let other = rig.node(THEIRS);
    let record = other.read_owner_for_claim(CELL).await.unwrap().unwrap();
    bucket_of(&other)
        .cas_owner(CELL, CasGuard::Match(record.etag), 2)
        .await
        .unwrap();
    let late = bucket_of(&first).write_claim_marker(CELL, &nonce, 1).await;
    assert_eq!(late.unwrap(), MarkerCheck::Proven);
}

// ---- a backfill that fails ----

/// A healthy cell that an older binary left must not stop serving because only the
/// marker's write fails: the claim goes on without `marked`, once logged and
/// counted, and the next claim tries again.
#[tokio::test]
async fn a_backfill_that_fails_lets_the_claim_go_on_without_marked_and_is_tried_again() {
    let before = backfill_failed();
    let rig = rig();
    rig.record(r#"{"node":"node-b","epoch":3}"#).await;
    let node = rig.node(MINE);
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    rig.shaped
        .fail_put
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    let outcome = bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 4)
        .await
        .unwrap();
    assert!(matches!(outcome, CasOutcome::Applied), "the cell goes on");
    assert_eq!(
        rig.record_text().await,
        serde_json::json!({"node": MINE, "epoch": 4}),
        "neither field: the next claim backfills"
    );
    assert!(rig.marker_nonce().await.is_none());
    // The counter is the process's, which other tests move too.
    assert!(backfill_failed() > before, "counted");

    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 5)
        .await
        .unwrap();
    assert_eq!(
        rig.record_text().await["marked"],
        true,
        "tried again, and written"
    );
    assert!(rig.marker_nonce().await.is_some());
}

fn backfill_failed() -> u64 {
    crate::storage_counters::to_json()["claim_marker"]["backfill_failed"]
        .as_u64()
        .unwrap()
}

/// A write of the marker that is rejected and leaves nothing says nothing. A
/// backfill does not write `marked` on it, and a first claim treats it as an error
/// to try again, not as a loss: it holds nothing and refuses nothing.
#[tokio::test]
async fn a_rejection_that_leaves_no_marker_is_neither_proof_nor_loss() {
    let rig = rig();
    rig.record(r#"{"node":"node-b","epoch":3}"#).await;
    let node = rig.node(MINE);
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    rig.shaped
        .reject_put
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    bucket_of(&node)
        .cas_owner(CELL, CasGuard::Match(record.etag), 4)
        .await
        .unwrap();
    assert!(
        rig.record_text().await.get("marked").is_none(),
        "no marker was found, so nothing is marked"
    );

    let rig = self::rig();
    let node = rig.node(MINE);
    assert!(node.read_owner_for_claim(CELL).await.unwrap().is_none());
    rig.shaped
        .reject_put
        .lock()
        .unwrap()
        .push("ltx/claim.json".into());
    let claim = bucket_of(&node).cas_owner(CELL, CasGuard::Absent, 1).await;
    assert!(claim.is_err(), "the claim fails and is tried again");
    assert!(!bucket_of(&node).lost_record_held(CELL, crate::asyncrt::mono_ms()));
    // The read that settles it finishes the marker with the record's nonce.
    let record = node.read_owner_for_claim(CELL).await.unwrap().unwrap();
    assert_eq!(record.node.as_deref(), Some(MINE));
    assert!(rig.marker_nonce().await.is_some());
}

// ---- the session's step after the first record of a waived id ----

mod session_step {
    use super::*;
    use crate::session_store::{self as store, Header, State};

    /// The scope of the id with counter 0 of `session`, which the session decided to
    /// waive: it takes the standard path, as an id does while no ensemble can prove
    /// a grant.
    fn waived_scope(session: &Session) -> String {
        crate::session::register_class("script", "Agent");
        let key = crate::engine_api::durable_object_id_key(&crate::engine_api::namespace_key(
            "script", "Agent",
        ));
        let id = crate::engine_api::tagged_object_id(
            &key,
            session.tag_bytes(),
            crate::session::encrypt_counter(session.counter_key_for_tests(), 0),
        );
        session.decide_birth(0, false);
        format!("Agent:{}", crate::engine_api::durable_object_id_hex(&id))
    }

    async fn header(rig: &Rig, session: &Session, state: State) {
        let header = Header {
            node: MINE.into(),
            generation: "g".into(),
            mode: session.mode(),
            state,
            chunks: 1,
            rev: 1,
            key: crate::session::hex(session.counter_key_for_tests()),
            lost: false,
        };
        store::create_header(&rig.bucket, &session.tag(), &header)
            .await
            .unwrap();
    }

    /// The record of the id applied, and the write of its marker fails. The session
    /// still has to read its header, because the read that settles the claim finishes
    /// the marker and then activates the cell, and only that evidence says that the
    /// session was not sealed when the record applied. A sealed header leaves the id
    /// pending, so the cell is not activated; the error is the session's.
    #[tokio::test]
    async fn a_marker_that_fails_does_not_skip_the_evidence_that_the_session_was_open() {
        let rig = rig();
        let session = Session::with_tag(Mode::On, [0xb1; 8], &[]);
        let scope = waived_scope(&session);
        header(&rig, &session, State::Sealed).await;
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        rig.shaped
            .fail_put
            .lock()
            .unwrap()
            .push("ltx/claim.json".into());
        let error = bucket
            .settle_applied_claim(Some(&session), &scope, 1, true, Some("n1"))
            .await
            .expect_err("the claim fails");
        assert!(
            format!("{error:#}").contains("no evidence"),
            "the error of the session's step wins: {error:#}"
        );
        assert!(session.is_pending_scope(&scope), "the id is pending");
        assert!(!session.is_claimed_scope(&scope));
    }

    /// The same with the header open: the claim fails with the marker's error, the
    /// evidence is noted, and the read that settles the claim finishes the marker.
    #[tokio::test]
    async fn a_marker_that_fails_with_an_open_header_is_finished_by_the_settling_read() {
        let rig = rig();
        let session = Session::with_tag(Mode::On, [0xb2; 8], &[]);
        let scope = waived_scope(&session);
        header(&rig, &session, State::Open).await;
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        rig.shaped
            .fail_put
            .lock()
            .unwrap()
            .push("ltx/claim.json".into());
        let error = bucket
            .settle_applied_claim(Some(&session), &scope, 1, true, Some("n1"))
            .await
            .expect_err("the marker failed");
        assert!(format!("{error:#}").contains("injected"), "{error:#}");
        assert!(session.is_claimed_scope(&scope), "the evidence was noted");
        assert!(!session.is_pending_scope(&scope));
        assert!(rig
            .text(&format!("cells/{scope}/ltx/claim.json"))
            .await
            .is_none());
        // The read that settles the claim compares the marker with the record's
        // nonce, and writes it when it is absent.
        let check = bucket.confirm_marker(&scope, "n1", 1).await.unwrap();
        assert_eq!(check, MarkerCheck::Proven);
        assert_eq!(rig.marker_nonce_of(&scope).await.as_deref(), Some("n1"));
    }

    /// A marker that holds another claim keeps its refusal and its hold, and the
    /// session's step runs as well.
    #[tokio::test]
    async fn a_refused_marker_keeps_its_hold_and_the_session_step_runs() {
        let rig = rig();
        let session = Session::with_tag(Mode::On, [0xb3; 8], &[]);
        let scope = waived_scope(&session);
        header(&rig, &session, State::Open).await;
        rig.put(
            &format!("cells/{scope}/ltx/claim.json"),
            r#"{"v":1,"nonce":"another"}"#,
        )
        .await;
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        let error = bucket
            .settle_applied_claim(Some(&session), &scope, 1, true, Some("n1"))
            .await
            .expect_err("refused");
        assert!(
            format!("{error:#}").contains("holds another claim"),
            "{error:#}"
        );
        assert!(bucket.lost_record_held(&scope, crate::asyncrt::mono_ms()));
        assert!(session.is_claimed_scope(&scope), "the step ran");
    }

    /// Without a session, or for a claim that is not a first record, nothing changes:
    /// the marker's result is the answer.
    #[tokio::test]
    async fn without_a_session_step_the_marker_alone_decides() {
        let rig = rig();
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        bucket
            .settle_applied_claim(None, "Agent:plain", 1, true, Some("n1"))
            .await
            .unwrap();
        assert_eq!(
            rig.marker_nonce_of("Agent:plain").await.as_deref(),
            Some("n1")
        );
        rig.shaped
            .fail_put
            .lock()
            .unwrap()
            .push("ltx/claim.json".into());
        assert!(bucket
            .settle_applied_claim(None, "Agent:other", 2, false, Some("n2"))
            .await
            .is_err());
    }
}

// ---- an id drawn here moments ago ----

/// The scope of an id that `newUniqueId` drew here, as a test: the id is noted as
/// fresh now.
fn fresh_scope(byte: u8) -> String {
    let id = [byte; 32];
    crate::fresh_ids::note(id, crate::asyncrt::mono_ms());
    format!("Agent:{}", crate::engine_api::durable_object_id_hex(&id))
}

/// While every live lease writes the marker, the first claim of such an id reads
/// no record and lists no prefix: two writes, the record and the marker, and no
/// read. Without the gate it sends the requests of any first claim.
#[tokio::test]
async fn the_first_claim_of_an_id_drawn_here_moments_ago_sends_two_writes_and_no_read() {
    let rig = rig();
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);
    let scope = fresh_scope(0x41);
    bucket.set_marker_fleet(crate::ownership_store::now_ms(), true);
    rig.reset();
    assert!(node.read_owner_for_claim(&scope).await.unwrap().is_none());
    assert_eq!(rig.counting.requests.load(SeqCst), 0, "no read, no listing");
    let outcome = bucket.cas_owner(&scope, CasGuard::Absent, 1).await.unwrap();
    assert!(matches!(outcome, CasOutcome::Applied));
    assert_eq!(
        rig.keys(),
        [
            format!("cells/{scope}/own.json"),
            format!("cells/{scope}/ltx/claim.json")
        ]
    );
    assert_eq!(rig.counting.puts.load(SeqCst), 2);
    assert_eq!(rig.counting.lists.load(SeqCst), 0);
}

#[tokio::test]
async fn an_id_is_read_and_listed_as_before_when_the_fleet_is_not_known_to_write_markers() {
    let now = crate::ownership_store::now_ms();
    // (what the sample said, when) as the claim path sees it.
    for (label, set) in [
        ("no sample yet", None),
        ("an older lease is live", Some((now, false))),
        ("a sample that is too old", Some((now - 25_000, true))),
    ] {
        let rig = rig();
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        if let Some((view_ms, open)) = set {
            bucket.set_marker_fleet(view_ms, open);
        }
        let scope = fresh_scope(0x42);
        rig.reset();
        assert!(node.read_owner_for_claim(&scope).await.unwrap().is_none());
        assert_eq!(
            rig.keys(),
            [
                format!("cells/{scope}/own.json"),
                format!("cells/{scope}/ltx")
            ],
            "{label}: the read and the listing"
        );
    }
}

/// An id that was not drawn here, a name, and an id that was already taken are
/// read and listed.
#[tokio::test]
async fn only_an_id_drawn_here_and_not_yet_claimed_skips_the_reads() {
    let rig = rig();
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);
    bucket.set_marker_fleet(crate::ownership_store::now_ms(), true);

    let elsewhere = format!(
        "Agent:{}",
        crate::engine_api::durable_object_id_hex(&[0x43; 32])
    );
    rig.reset();
    assert!(node
        .read_owner_for_claim(&elsewhere)
        .await
        .unwrap()
        .is_none());
    assert_eq!(rig.counting.requests.load(SeqCst), 2, "not drawn here");

    let scope = fresh_scope(0x44);
    rig.reset();
    assert!(node.read_owner_for_claim(&scope).await.unwrap().is_none());
    assert_eq!(rig.counting.requests.load(SeqCst), 0);
    assert!(node.read_owner_for_claim(&scope).await.unwrap().is_none());
    assert_eq!(
        rig.counting.requests.load(SeqCst),
        2,
        "taken once: the second read goes the ordinary way"
    );

    rig.reset();
    assert!(node
        .read_owner_for_claim("Agent:named")
        .await
        .unwrap()
        .is_none());
    assert_eq!(rig.counting.requests.load(SeqCst), 2, "a name");
}

/// A claim made elsewhere in those seconds: the create-only write loses, and the
/// read that follows finds the record.
#[tokio::test]
async fn a_create_that_loses_to_another_claim_reads_the_record_next() {
    let rig = rig();
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);
    bucket.set_marker_fleet(crate::ownership_store::now_ms(), true);
    let scope = fresh_scope(0x45);
    assert!(node.read_owner_for_claim(&scope).await.unwrap().is_none());
    rig.put(
        &format!("cells/{scope}/own.json"),
        r#"{"node":"node-b","epoch":1,"claim":"n1"}"#,
    )
    .await;
    let outcome = bucket.cas_owner(&scope, CasGuard::Absent, 1).await.unwrap();
    assert!(matches!(outcome, CasOutcome::Rejected));
    assert!(rig
        .text(&format!("cells/{scope}/ltx/claim.json"))
        .await
        .is_none());
    let record = node.read_owner_for_claim(&scope).await.unwrap().unwrap();
    assert_eq!(record.node.as_deref(), Some(THEIRS));
}

// ---- the records kept for the claim that follows a read ----

#[test]
fn the_records_kept_for_a_claim_are_bounded_by_age_and_by_count() {
    let seen = |read_ms: u64| SeenRecord {
        etag: "e".into(),
        epoch: 1,
        marks: Marks::default(),
        confirmed: false,
        proven: false,
        birth: false,
        read_ms,
    };
    let kept = SeenRecords::default();
    for index in 0..SEEN_RECORDS_CAP {
        kept.set(&format!("c{index}"), seen(0));
    }
    // A read after the keep time drops what nobody claimed.
    kept.set("fresh", seen(SEEN_RECORDS_KEEP_MS + 1));
    assert_eq!(kept.records.lock().unwrap().len(), 1);
    assert!(kept.take("fresh", "e").is_some());
    assert!(kept.take("fresh", "e").is_none(), "used once");

    // More cells than the cap inside one keep time: the map still holds the cap.
    for index in 0..=SEEN_RECORDS_CAP {
        kept.set(&format!("c{index}"), seen(1));
    }
    assert!(kept.records.lock().unwrap().len() <= SEEN_RECORDS_CAP);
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
            Verdict::Refuse("a birth-form record over a claimed cell")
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
            Verdict::Refuse("a birth-form record over a claimed cell"),
            "the line that docs/guarantees.md quotes"
        );
    }

    /// The birth-form record of S in the store, as the claim path read it, with the
    /// scope, the session and the record.
    async fn read_birth(rig: &Rig, tag: u8) -> (Session, String, OwnerRecord, OwnerForm) {
        let (session, scope) = sealed(rig, tag).await;
        let own = format!(
            r#"{{"node":"{THEIRS}","epoch":1,"by":"{}","birth":true}}"#,
            session.tag()
        );
        let etag = put_at(rig, &scope, "own.json", &own).await;
        let (record, form) = birth_record(&session, &etag);
        (session, scope, record, form)
    }

    /// An ungranted birth-form record is replaced as a first claim is: the record
    /// first, with a nonce, and the marker after it. Before, the marker was written
    /// first, and a failed write of the record left a marker beside a birth-form
    /// record that nothing replaced, which every claimer then refused for ever.
    #[tokio::test]
    async fn the_claim_over_an_ungranted_birth_record_writes_the_record_before_the_marker() {
        let rig = rig();
        let (_session, scope, record, form) = read_birth(&rig, 0xd1).await;
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        bucket.note_record_read(&scope, &record, &form, false);
        rig.reset();
        let outcome = bucket
            .cas_owner(&scope, CasGuard::Match(record.etag.clone()), 2)
            .await
            .unwrap();
        assert!(matches!(outcome, CasOutcome::Applied));
        assert_eq!(
            rig.keys(),
            [
                format!("cells/{scope}/own.json"),
                format!("cells/{scope}/ltx/claim.json")
            ],
            "the record, then the marker"
        );
        let body: serde_json::Value =
            serde_json::from_str(&rig.text(&format!("cells/{scope}/own.json")).await.unwrap())
                .unwrap();
        let marker: serde_json::Value = serde_json::from_str(
            &rig.text(&format!("cells/{scope}/ltx/claim.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["claim"], marker["nonce"], "{body}");
        assert!(body.get("marked").is_none() && body.get("birth").is_none());
    }

    /// The write of the record fails: no marker is left behind, so the cell is
    /// neither refused nor claimed, and the next claim replaces the record.
    #[tokio::test]
    async fn a_failed_write_of_the_record_over_an_ungranted_birth_record_leaves_no_marker() {
        let rig = rig();
        let (_session, scope, record, form) = read_birth(&rig, 0xd2).await;
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        bucket.note_record_read(&scope, &record, &form, false);
        rig.shaped.fail_put.lock().unwrap().push("own.json".into());
        let claim = bucket
            .cas_owner(&scope, CasGuard::Match(record.etag.clone()), 2)
            .await;
        assert!(claim.is_err());
        assert!(
            rig.text(&format!("cells/{scope}/ltx/claim.json"))
                .await
                .is_none(),
            "a marker beside a record that nothing replaced"
        );
        assert_eq!(
            bucket.ltx_listing(&scope).await.unwrap(),
            Listing::Empty,
            "nothing for the guard to refuse over"
        );
    }

    /// A granted birth-form record of a working cell, read while the header of its
    /// dead session was still open, so that no proof was noted for the read, as the
    /// takeover after a kill does. The claim over it is a first claim, and its
    /// marker's write fails: the claim fails and so does every read that settles
    /// it, while the marker cannot be written. Nothing is lost: the data is where it
    /// was, and the cell serves again once the marker can be written.
    #[tokio::test]
    async fn a_granted_cell_whose_proof_was_not_read_waits_for_its_marker() {
        let rig = rig();
        let (_session, scope, record, form) = read_birth(&rig, 0xe1).await;
        put_at(
            &rig,
            &scope,
            "ltx/e1/0000/0001-0001.ltx",
            "acknowledged data",
        )
        .await;
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        bucket.note_record_read(&scope, &record, &form, false);
        for _ in 0..50 {
            rig.shaped
                .fail_put
                .lock()
                .unwrap()
                .push("ltx/claim.json".into());
        }
        let claim = bucket
            .cas_owner(&scope, CasGuard::Match(record.etag.clone()), 2)
            .await;
        assert!(
            claim.is_err(),
            "the claim fails while the marker cannot be written"
        );
        let after: serde_json::Value =
            serde_json::from_str(&rig.text(&format!("cells/{scope}/own.json")).await.unwrap())
                .unwrap();
        assert!(
            after["claim"].is_string(),
            "written as a first claim: {after}"
        );
        for _ in 0..3 {
            assert!(
                node.read_owner_for_claim(&scope).await.is_err(),
                "the read that settles it fails too"
            );
        }
        assert!(
            rig.text(&format!("cells/{scope}/ltx/claim.json"))
                .await
                .is_none(),
            "no marker, and no loss declared"
        );
        assert!(!bucket.lost_record_held(&scope, crate::asyncrt::mono_ms()));
        // The marker can be written again: the read that settles the claim finishes it.
        rig.shaped.fail_put.lock().unwrap().clear();
        let settled = node.read_owner_for_claim(&scope).await.unwrap().unwrap();
        assert_eq!(settled.epoch, 2);
        assert!(rig
            .text(&format!("cells/{scope}/ltx/claim.json"))
            .await
            .is_some());
    }

    /// With a first-form plan the taken entry is the trace: neither field, no
    /// marker.
    #[tokio::test]
    async fn a_first_form_claim_over_an_ungranted_birth_record_writes_neither_field() {
        let rig = rig();
        let (session, scope, record, form) = read_birth(&rig, 0xd3).await;
        let node = rig.node(MINE);
        let bucket = bucket_of(&node);
        bucket.note_record_read(&scope, &record, &form, false);
        bucket.k5.set(
            &scope,
            crate::session_reader::K5Plan {
                nonce: "p1".into(),
                over: Vec::new(),
                tag: session.tag(),
                counter: 0,
                etag: Some(record.etag.clone()),
            },
        );
        rig.reset();
        let outcome = bucket
            .cas_owner(&scope, CasGuard::Match(record.etag.clone()), 2)
            .await
            .unwrap();
        assert!(matches!(outcome, CasOutcome::Applied));
        let body: serde_json::Value =
            serde_json::from_str(&rig.text(&format!("cells/{scope}/own.json")).await.unwrap())
                .unwrap();
        assert_eq!(body["nonce"], "p1");
        assert!(
            body.get("claim").is_none() && body.get("marked").is_none(),
            "{body}"
        );
        assert!(
            rig.text(&format!("cells/{scope}/ltx/claim.json"))
                .await
                .is_none(),
            "the taken entry is the trace"
        );
    }

    /// The record that the second read finds is judged as the first one is. A cell
    /// with a marker and no record, and a birth-form record that lands late over
    /// the lost claim: the node refuses, and does not claim it at epoch 2.
    #[tokio::test]
    async fn a_late_birth_record_found_by_the_second_read_is_refused() {
        let rig = rig();
        let (session, scope) = sealed(&rig, 0xd4).await;
        put_at(&rig, &scope, "ltx/claim.json", r#"{"v":1,"nonce":"n1"}"#).await;
        let own = format!(
            r#"{{"node":"{THEIRS}","epoch":1,"by":"{}","birth":true}}"#,
            session.tag()
        );
        // The record lands when the node lists the prefix, after its first read.
        *rig.shaped.late.lock().unwrap() = Some((format!("cells/{scope}/own.json"), own));
        let node = rig.node(MINE);
        assert_eq!(
            node.read_owner_for_claim(&scope).await.unwrap_err(),
            Failure::Definite,
            "judged as a birth-form record over a claimed cell"
        );
        assert!(bucket_of(&node).lost_record_held(&scope, crate::asyncrt::mono_ms()));
    }

    /// A record that changes at every listing is judged again twice and then fails
    /// the read, with no hold: nothing is known to be lost, and the next request
    /// reads the cell again.
    #[tokio::test]
    async fn a_record_that_keeps_changing_fails_the_read_and_is_not_held() {
        let rig = rig();
        let (session, scope) = sealed(&rig, 0xc5).await;
        let own = format!(
            r#"{{"node":"{THEIRS}","epoch":1,"by":"{}","birth":true}}"#,
            session.tag()
        );
        let etag = put_at(&rig, &scope, "own.json", &own).await;
        put_at(&rig, &scope, "ltx/claim.json", r#"{"v":1,"nonce":"n1"}"#).await;
        // Each listing rewrites the record, so each read after it finds a new one.
        *rig.shaped.churn.lock().unwrap() = Some((format!("cells/{scope}/own.json"), own));
        let node = rig.node(MINE);
        let (record, form) = birth_record(&session, &etag);
        let judged = bucket_of(&node)
            .judge_tagged(&scope, Some((&record, &form)))
            .await;
        let error = judged.expect_err("the record never settled");
        assert!(
            format!("{error:#}").contains("changed under the birth-form guard"),
            "{error:#}"
        );
        assert!(!bucket_of(&node).lost_record_held(&scope, crate::asyncrt::mono_ms()));
        assert_eq!(
            rig.counting.lists.load(SeqCst),
            3,
            "judged once, then again twice"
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

/// Another node claimed the id, ran it, and its record was lost, all inside the five
/// seconds in which the id counts as fresh, so the claim here reads and lists
/// nothing. If that node wrote the marker, the marker is what refuses the cell: the
/// claim fails, and the cell is held. If its build writes none, the loss is not
/// detected and the cell starts empty: the one case that the skip accepts, which the
/// guarantees describe.
#[tokio::test]
async fn a_fresh_id_claimed_elsewhere_whose_record_was_lost_is_refused_by_the_marker_only() {
    // With the marker of the other claim.
    let rig = rig();
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);
    bucket.set_marker_fleet(crate::ownership_store::now_ms(), true);
    let scope = fresh_scope(0x71);
    rig.put(
        &format!("cells/{scope}/ltx/e1/0000/0001-0001.ltx"),
        "acknowledged",
    )
    .await;
    rig.put(
        &format!("cells/{scope}/ltx/claim.json"),
        r#"{"v":1,"nonce":"theirs"}"#,
    )
    .await;
    assert!(node.read_owner_for_claim(&scope).await.unwrap().is_none());
    let claim = bucket.cas_owner(&scope, CasGuard::Absent, 1).await;
    assert!(claim.is_err(), "the marker holds another claim");
    assert_eq!(
        node.read_owner_for_claim(&scope).await.unwrap_err(),
        Failure::Definite,
        "and the cell is held"
    );

    // From a build that writes none.
    let rig = self::rig();
    let node = rig.node(MINE);
    let bucket = bucket_of(&node);
    bucket.set_marker_fleet(crate::ownership_store::now_ms(), true);
    let scope = fresh_scope(0x72);
    rig.put(
        &format!("cells/{scope}/ltx/e1/0000/0001-0001.ltx"),
        "acknowledged",
    )
    .await;
    assert!(node.read_owner_for_claim(&scope).await.unwrap().is_none());
    let claim = bucket.cas_owner(&scope, CasGuard::Absent, 1).await.unwrap();
    assert!(
        matches!(claim, CasOutcome::Applied),
        "nothing refuses it: the accepted case"
    );
}
