use super::*;
use async_trait::async_trait;
use object_store::list::PaginatedListResult;
use object_store::memory::InMemory;
use object_store::{CopyOptions, ListResult, PutResult};
use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};

/// A store that checks a condition and then writes, and gives other writers
/// the chance to check in between when told to. Every sequential conditional
/// write is answered correctly; the flags change what racing writers see.
#[derive(Debug, Default)]
struct CheckThenWrite {
    inner: InMemory,
    /// The condition is checked, then the write lands without it.
    unserialized_creates: bool,
    unserialized_updates: bool,
    /// The ETag is a hash of the body, as on S3 single-part uploads: a write
    /// of the same bytes keeps the ETag.
    content_hash_etag: bool,
    /// A write that arrives while another is in flight is throttled with a 429.
    throttle_concurrent: bool,
    /// A throttled write lands after the winner's and is still answered 503,
    /// as a proxy that commits and then fails would.
    throttled_writes_apply: bool,
    in_flight: AtomicUsize,
    puts: AtomicUsize,
    gets: AtomicUsize,
    /// Multipart uploads answer through this script, when set.
    parts: Option<PartScript>,
}

/// What the parts of a multipart upload do, and what they saw.
#[derive(Debug, Default)]
struct PartScript {
    log: Arc<PartLog>,
    /// The part, by order, that fails at once.
    fail_part: Option<usize>,
    /// How long every other part stays in flight.
    delay: Duration,
    /// A part fails when another is on the wire as it starts: a link that
    /// does not carry two.
    fail_when_shared: bool,
    /// The parts of the first upload that end after this long, and whether well.
    ends: Vec<(usize, Duration, bool)>,
}

#[derive(Debug, Default)]
struct PartLog {
    started: AtomicUsize,
    finished: AtomicUsize,
    completed: AtomicUsize,
    /// The parts started and finished when the abort arrived.
    aborted: std::sync::Mutex<Option<(usize, usize)>>,
}

struct ScriptedUpload {
    inner: Box<dyn MultipartUpload>,
    log: Arc<PartLog>,
    fail_part: Option<usize>,
    delay: Duration,
    fail_when_shared: bool,
    ends: Vec<(usize, Duration, bool)>,
    next: usize,
}

impl fmt::Debug for ScriptedUpload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ScriptedUpload")
    }
}

#[async_trait]
impl MultipartUpload for ScriptedUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        let part = self.inner.put_part(data);
        let shared =
            self.log.started.load(Ordering::SeqCst) > self.log.finished.load(Ordering::SeqCst);
        let end = self.ends.iter().find(|(part, ..)| *part == self.next);
        let fails = self.fail_part == Some(self.next)
            || (self.fail_when_shared && shared)
            || end.is_some_and(|(_, _, well)| !well);
        let end = end.map(|(_, after, _)| *after);
        self.next += 1;
        self.log.started.fetch_add(1, Ordering::SeqCst);
        let (log, delay) = (self.log.clone(), end.unwrap_or(self.delay));
        Box::pin(async move {
            if !fails || end.is_some() {
                crate::asyncrt::sleep(delay).await;
            }
            log.finished.fetch_add(1, Ordering::SeqCst);
            if fails {
                return Err(Error::Generic {
                    store: "test",
                    source: "a part failed".into(),
                });
            }
            part.await
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.log.completed.fetch_add(1, Ordering::SeqCst);
        self.inner.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        *self.log.aborted.lock().unwrap() = Some((
            self.log.started.load(Ordering::SeqCst),
            self.log.finished.load(Ordering::SeqCst),
        ));
        self.inner.abort().await
    }
}

impl CheckThenWrite {
    fn tag(&self, tag: Option<String>, body: &[u8]) -> Option<String> {
        if !self.content_hash_etag {
            return tag;
        }
        let mut hasher = DefaultHasher::new();
        body.hash(&mut hasher);
        Some(format!("{:016x}", hasher.finish()))
    }

    async fn held_tag(&self, location: &Path) -> object_store::Result<Option<String>> {
        match self.inner.get(location).await {
            Ok(got) => {
                let tag = got.meta.e_tag.clone();
                Ok(self.tag(tag, &got.bytes().await?))
            }
            Err(Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn apply(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let unserialized = match options.mode {
            PutMode::Create => self.unserialized_creates,
            PutMode::Update(_) => self.unserialized_updates,
            PutMode::Overwrite => false,
        };
        match (&options.mode, self.held_tag(location).await?) {
            (PutMode::Create, Some(_)) => {
                return Err(Error::AlreadyExists {
                    path: location.to_string(),
                    source: "exists".into(),
                })
            }
            (PutMode::Update(version), held) if held != version.e_tag => {
                return Err(Error::Precondition {
                    path: location.to_string(),
                    source: "stale".into(),
                })
            }
            _ => {}
        }
        if unserialized || self.throttle_concurrent {
            crate::asyncrt::sleep(Duration::from_millis(20)).await;
        }
        let body = Bytes::from(payload);
        let mut result = self.inner.put(location, body.clone().into()).await?;
        result.e_tag = self.tag(result.e_tag, &body);
        Ok(result)
    }
}

impl fmt::Display for CheckThenWrite {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, formatter)
    }
}

#[async_trait]
impl ObjectStore for CheckThenWrite {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        let first = self.in_flight.fetch_add(1, Ordering::SeqCst) == 0;
        let result = if self.throttle_concurrent && !first {
            if self.throttled_writes_apply {
                crate::asyncrt::sleep(Duration::from_millis(40)).await;
                let _ = self.inner.put(location, payload).await;
            }
            Err(Error::Generic {
                store: "test",
                source: "Server returned non-2xx status code: 429 Too Many Requests: SlowDown"
                    .into(),
            })
        } else {
            self.apply(location, payload, options).await
        };
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let upload = self.inner.put_multipart_opts(location, options).await?;
        Ok(match &self.parts {
            Some(script) => Box::new(ScriptedUpload {
                inner: upload,
                log: script.log.clone(),
                fail_part: script.fail_part,
                delay: script.delay,
                fail_when_shared: script.fail_when_shared,
                ends: if script.log.started.load(Ordering::SeqCst) == 0 {
                    script.ends.clone()
                } else {
                    Vec::new()
                },
                next: 0,
            }),
            None => upload,
        })
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The probe does not list, so the paginated half only has to exist.
#[async_trait]
impl PaginatedListStore for CheckThenWrite {
    async fn list_paginated(
        &self,
        _prefix: Option<&str>,
        _options: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(Error::NotImplemented {
            operation: "list_paginated".to_string(),
            implementer: "CheckThenWrite".to_string(),
        })
    }
}

fn bucket_on(store: &Arc<CheckThenWrite>) -> Bucket {
    Bucket {
        store: store.clone(),
        paginated: store.clone(),
        cas_store: store.clone(),
        upload_store: store.clone(),
        backend: StorageBackend::S3,
        name: "probe-test".to_string(),
        prefix: String::new(),
    }
}

fn violation(verdict: anyhow::Result<StorageProbeVerdict>) -> String {
    match verdict.expect("the probe reaches a verdict") {
        StorageProbeVerdict::Violation(reason) => reason,
        StorageProbeVerdict::Conformant => panic!("the probe passed a violating store"),
    }
}

#[tokio::test]
async fn a_store_that_serializes_racing_writes_passes_and_leaves_nothing() {
    crate::asyncrt::install_test_host_runtime();
    let store = Arc::new(CheckThenWrite::default());
    let verdict = bucket_on(&store).probe_cas_steps().await.unwrap();
    assert!(matches!(verdict, StorageProbeVerdict::Conformant));
    // Four sequential writes, and one create and one update per racer.
    assert_eq!(store.puts.load(Ordering::SeqCst), 4 + 2 * CAS_RACERS);
    // Nothing was throttled, so nothing is read back.
    assert_eq!(store.gets.load(Ordering::SeqCst), 0);
    assert_eq!(store.inner.list(None).count().await, 0);
}

#[tokio::test]
async fn a_store_whose_etag_is_a_content_hash_passes() {
    crate::asyncrt::install_test_host_runtime();
    let store = Arc::new(CheckThenWrite {
        content_hash_etag: true,
        ..CheckThenWrite::default()
    });
    let verdict = bucket_on(&store).probe_cas_steps().await.unwrap();
    assert!(matches!(verdict, StorageProbeVerdict::Conformant));
}

#[tokio::test]
async fn the_token_probe_tells_a_hashed_token_from_a_versioned_one() {
    crate::asyncrt::install_test_host_runtime();
    let versioned = Arc::new(CheckThenWrite::default());
    assert!(!bucket_on(&versioned).probe_token_repeats().await.unwrap());
    assert_eq!(versioned.inner.list(None).count().await, 0);
    let hashed = Arc::new(CheckThenWrite {
        content_hash_etag: true,
        ..CheckThenWrite::default()
    });
    assert!(bucket_on(&hashed).probe_token_repeats().await.unwrap());
    assert_eq!(hashed.inner.list(None).count().await, 0);
}

#[tokio::test]
async fn a_store_that_throttles_all_but_one_racer_passes() {
    crate::asyncrt::install_test_host_runtime();
    let store = Arc::new(CheckThenWrite {
        throttle_concurrent: true,
        ..CheckThenWrite::default()
    });
    let verdict = bucket_on(&store).probe_cas_steps().await.unwrap();
    assert!(matches!(verdict, StorageProbeVerdict::Conformant));
    assert_eq!(store.inner.list(None).count().await, 0);
    // One read-back per race, because racers were throttled in both.
    assert_eq!(store.gets.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_throttled_racer_that_applied_anyway_is_a_violation() {
    crate::asyncrt::install_test_host_runtime();
    let store = Arc::new(CheckThenWrite {
        throttle_concurrent: true,
        throttled_writes_apply: true,
        ..CheckThenWrite::default()
    });
    let reason = violation(bucket_on(&store).probe_cas_steps().await);
    assert!(
        reason.contains("answered with a throttle had in fact applied"),
        "{reason}"
    );
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);
    assert_eq!(store.inner.list(None).count().await, 0);
}

#[tokio::test]
async fn racing_creates_that_all_apply_are_a_violation() {
    crate::asyncrt::install_test_host_runtime();
    let store = Arc::new(CheckThenWrite {
        unserialized_creates: true,
        ..CheckThenWrite::default()
    });
    let reason = violation(bucket_on(&store).probe_cas_steps().await);
    assert!(
        reason.contains(&format!(
            "{CAS_RACERS} of {CAS_RACERS} racing conditional creates"
        )),
        "{reason}"
    );
    assert_eq!(store.inner.list(None).count().await, 0);
}

#[tokio::test]
async fn racing_updates_that_all_apply_are_a_violation() {
    crate::asyncrt::install_test_host_runtime();
    let store = Arc::new(CheckThenWrite {
        unserialized_updates: true,
        ..CheckThenWrite::default()
    });
    let reason = violation(bucket_on(&store).probe_cas_steps().await);
    assert!(
        reason.contains(&format!(
            "{CAS_RACERS} of {CAS_RACERS} racing conditional updates"
        )),
        "{reason}"
    );
    assert_eq!(store.inner.list(None).count().await, 0);
}

#[tokio::test]
async fn the_startup_probe_refuses_a_store_that_does_not_serialize() {
    crate::asyncrt::install_test_host_runtime();
    let store = Arc::new(CheckThenWrite {
        unserialized_creates: true,
        ..CheckThenWrite::default()
    });
    let reason = violation(bucket_on(&store).probe_startup_storage_steps().await);
    assert!(reason.contains("racing conditional creates"), "{reason}");
}

/// A conditional write is sent once. The server answers 503, which the
/// library retries for an ordinary write; for the client of conditional
/// writes it must produce exactly one request.
#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn a_conditional_write_is_sent_once() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut buffer = vec![0_u8; 16 * 1024];
                let mut pending = Vec::new();
                loop {
                    let Ok(read) = socket.read(&mut buffer).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    pending.extend_from_slice(&buffer[..read]);
                    while let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&pending[..end]).to_string();
                        let length = head
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        if pending.len() < end + 4 + length {
                            break;
                        }
                        pending.drain(..end + 4 + length);
                        seen.fetch_add(1, Ordering::SeqCst);
                        let reply =
                            b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n";
                        if socket.write_all(reply).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    let bucket = Bucket::open(
        "s3://cas-once-test",
        Some(&format!("http://127.0.0.1:{port}")),
        "us-east-1",
        Some(StaticCredentials {
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            session_token: None,
        }),
        Some("cas-once-test"),
    )
    .expect("open");
    let outcome = bucket.put_cas("record", b"body".to_vec(), None).await;
    assert!(outcome.is_err(), "a 503 is an ambiguous error: {outcome:?}");
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "the conditional write was sent again"
    );
    let outcome = bucket
        .put_cas("record", b"body".to_vec(), Some("etag"))
        .await;
    assert!(outcome.is_err());
    assert_eq!(
        requests.load(Ordering::SeqCst),
        2,
        "an update is sent once too"
    );
    server.abort();
}

/// A one-socket S3 stand-in that answers each PUT with `status` for the
/// first `aborts` requests and 200 afterwards. A 409 carries the body an
/// S3-compatible store with a per-key lock sends for a same-key race.
#[allow(clippy::disallowed_methods)]
async fn serve_puts(
    aborts: usize,
    status: &'static str,
    body: &'static str,
) -> (Bucket, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    crate::asyncrt::install_test_host_runtime();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut buffer = vec![0_u8; 16 * 1024];
                let mut pending = Vec::new();
                loop {
                    let Ok(read) = socket.read(&mut buffer).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    pending.extend_from_slice(&buffer[..read]);
                    while let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&pending[..end]).to_string();
                        let length = head
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        if pending.len() < end + 4 + length {
                            break;
                        }
                        pending.drain(..end + 4 + length);
                        let reply = if seen.fetch_add(1, Ordering::SeqCst) < aborts {
                            format!(
                                "HTTP/1.1 {status}\r\ncontent-type: application/xml\r\ncontent-length: {}\r\n\r\n{body}",
                                body.len()
                            )
                        } else {
                            "HTTP/1.1 200 OK\r\netag: \"applied\"\r\ncontent-length: 0\r\n\r\n"
                                .to_string()
                        };
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    let bucket = Bucket::open(
        "s3://conflict-test",
        Some(&format!("http://127.0.0.1:{port}")),
        "us-east-1",
        Some(StaticCredentials {
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            session_token: None,
        }),
        Some("conflict-test"),
    )
    .expect("open");
    (bucket, requests, server)
}

const OPERATION_ABORTED: &str = "<Error><Code>OperationAborted</Code><Message>A conflicting \
    conditional operation is currently in progress against this resource. Please try \
    again.</Message></Error>";

/// A 409 `OperationAborted` is the store's per-key lock aborting a racing
/// writer, not a winner: the conditional write retries, then applies.
#[tokio::test]
async fn a_conditional_write_retries_an_aborted_operation() {
    let (bucket, requests, server) = serve_puts(2, "409 Conflict", OPERATION_ABORTED).await;
    let outcome = bucket
        .put_cas("record", b"body".to_vec(), None)
        .await
        .expect("a transient conflict is not an error once it clears");
    assert!(outcome.is_some(), "the retry applied");
    assert_eq!(requests.load(Ordering::SeqCst), 3);
    server.abort();
}

/// A key that stays locked is not a lost race either: the caller gets an
/// ambiguous error to reconcile, after a bounded number of attempts.
#[tokio::test]
async fn an_endlessly_aborted_conditional_write_is_ambiguous() {
    let (bucket, requests, server) =
        serve_puts(usize::MAX, "409 Conflict", OPERATION_ABORTED).await;
    let outcome = bucket.put_cas("record", b"body".to_vec(), None).await;
    assert!(
        outcome.is_err(),
        "a loss that never happened must not be reported: {outcome:?}"
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        5,
        "one try and four retries"
    );
    server.abort();
}

/// A plain write sat outside the retry: the abort failed the caller.
#[tokio::test]
async fn a_plain_write_retries_an_aborted_operation() {
    let (bucket, requests, server) = serve_puts(2, "409 Conflict", OPERATION_ABORTED).await;
    bucket
        .put("wake/entry", b"body".to_vec())
        .await
        .expect("the abort clears on retry");
    assert_eq!(requests.load(Ordering::SeqCst), 3);
    server.abort();
}

/// A conflict that is not the lock abort stays a clean lost race answered
/// at once.
#[tokio::test]
async fn a_lost_race_is_not_retried() {
    let (bucket, requests, server) = serve_puts(
        usize::MAX,
        "409 Conflict",
        "<Error><Code>ConditionalRequestConflict</Code></Error>",
    )
    .await;
    let outcome = bucket
        .put_cas("record", b"body".to_vec(), None)
        .await
        .expect("a 409 is a clean rejection");
    assert_eq!(outcome, None);
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    server.abort();
}

/// The verdict says which kind of rejection it was: a 409 is a conflict a
/// same-guard retry may clear, a 412 is a lost race.
#[tokio::test]
async fn the_verdict_names_the_rejection_kind() {
    let (bucket, _, server) = serve_puts(
        usize::MAX,
        "409 Conflict",
        "<Error><Code>ConditionalRequestConflict</Code></Error>",
    )
    .await;
    let verdict = bucket
        .put_cas_verdict("record", b"body".to_vec(), Some("etag"))
        .await
        .expect("a 409 is a clean rejection");
    assert_eq!(verdict, CasPut::Rejected { conflict: true });
    // A create has no guard to retry: whatever the status, it is a lost race.
    let verdict = bucket
        .put_cas_verdict("record", b"body".to_vec(), None)
        .await
        .expect("a lost create is a clean rejection");
    assert_eq!(verdict, CasPut::Rejected { conflict: false });
    server.abort();

    let (bucket, requests, server) = serve_puts(
        usize::MAX,
        "412 Precondition Failed",
        "<Error><Code>PreconditionFailed</Code></Error>",
    )
    .await;
    let verdict = bucket
        .put_cas_verdict("record", b"body".to_vec(), Some("etag"))
        .await
        .expect("a 412 is a clean rejection");
    assert_eq!(verdict, CasPut::Rejected { conflict: false });
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    server.abort();
}

/// Neither `Display` text of the error may decide the retry: a key that
/// contains the code is still a clean lost race.
#[test]
fn the_object_path_does_not_read_as_a_service_code() {
    let lookalike = Error::AlreadyExists {
        path: "<Code>OperationAborted</Code>".to_string(),
        source: "the key already exists".to_string().into(),
    };
    assert!(!is_transient_write_conflict(&lookalike));
    assert!(is_clean_cas_rejection(&lookalike));
}

fn bucket_with_parts(
    fail_part: Option<usize>,
    delay: Duration,
) -> (Arc<CheckThenWrite>, Arc<PartLog>, Bucket) {
    let log = Arc::new(PartLog::default());
    let store = Arc::new(CheckThenWrite {
        parts: Some(PartScript {
            log: log.clone(),
            fail_part,
            delay,
            ..Default::default()
        }),
        ..Default::default()
    });
    let bucket = bucket_on(&store);
    (store, log, bucket)
}

#[tokio::test]
async fn a_link_that_fails_parts_beside_each_other_gets_the_upload_again_one_part_at_a_time() {
    crate::asyncrt::install_test_host_runtime();
    let log = Arc::new(PartLog::default());
    let store = Arc::new(CheckThenWrite {
        parts: Some(PartScript {
            log: log.clone(),
            fail_when_shared: true,
            ..Default::default()
        }),
        ..Default::default()
    });
    let bucket = bucket_on(&store);
    let body: Vec<u8> = (0..32).collect();
    bucket
        .put_multipart_in_parts("image", &body, 4, std::future::pending())
        .await
        .unwrap();
    assert_eq!(log.completed.load(Ordering::SeqCst), 1);
    assert!(
        log.aborted.lock().unwrap().is_some(),
        "the first run was aborted"
    );
    let stored = store.inner.get(&Path::from("image")).await.unwrap();
    assert_eq!(stored.bytes().await.unwrap().to_vec(), body);
}

#[tokio::test]
async fn a_body_over_one_part_goes_up_in_parts_and_reads_back() {
    crate::asyncrt::install_test_host_runtime();
    let (store, log, bucket) = bucket_with_parts(None, Duration::ZERO);
    let body: Vec<u8> = (0..18).collect();
    bucket
        .put_multipart_in_parts("image", &body, 4, std::future::pending())
        .await
        .unwrap();
    assert_eq!(
        log.started.load(Ordering::SeqCst),
        5,
        "18 bytes in parts of 4"
    );
    assert_eq!(log.completed.load(Ordering::SeqCst), 1);
    assert_eq!(store.puts.load(Ordering::SeqCst), 0, "no single PUT");
    let stored = store.inner.get(&Path::from("image")).await.unwrap();
    assert_eq!(stored.bytes().await.unwrap().to_vec(), body);
}

#[tokio::test]
async fn an_empty_body_is_one_put() {
    crate::asyncrt::install_test_host_runtime();
    let (store, log, bucket) = bucket_with_parts(None, Duration::ZERO);
    bucket
        .put_multipart_bytes("empty", &[], std::future::pending())
        .await
        .unwrap();
    assert_eq!(log.started.load(Ordering::SeqCst), 0);
    assert_eq!(store.puts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_failed_part_waits_for_the_parts_in_flight_before_the_abort() {
    crate::asyncrt::install_test_host_runtime();
    let (store, log, bucket) = bucket_with_parts(Some(1), Duration::from_millis(100));
    let body = vec![7_u8; 8];
    let error = bucket
        .put_multipart_in_parts("image", &body, 1, std::future::pending())
        .await
        .expect_err("the second part fails");
    assert!(format!("{error:#}").contains("a part failed"), "{error:#}");
    let (started, finished) = log.aborted.lock().unwrap().expect("the upload was aborted");
    assert!(started >= 2, "parts were in flight: {started}");
    assert_eq!(
        started,
        finished,
        "the abort arrived with {} parts still on the wire",
        started - finished
    );
    assert_eq!(log.completed.load(Ordering::SeqCst), 0);
    assert!(store.inner.get(&Path::from("image")).await.is_err());
}

#[tokio::test]
async fn a_caller_that_stops_waiting_still_has_its_parts_drained_before_the_abort() {
    crate::asyncrt::install_test_host_runtime();
    let (_store, log, bucket) = bucket_with_parts(None, Duration::from_millis(200));
    let body = vec![7_u8; 8];
    let waited = crate::asyncrt::timeout(
        Duration::from_millis(300),
        bucket.put_multipart_in_parts("image", &body, 1, std::future::pending()),
    )
    .await;
    assert!(waited.is_err(), "the caller gave up");
    for _ in 0..100 {
        if log.aborted.lock().unwrap().is_some() {
            break;
        }
        crate::asyncrt::sleep(Duration::from_millis(50)).await;
    }
    let (started, finished) = log.aborted.lock().unwrap().expect("the upload was aborted");
    assert!(started >= 2, "parts were in flight: {started}");
    assert_eq!(
        started, finished,
        "the abort arrived with parts on the wire"
    );
    assert_eq!(log.completed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_interrupted_upload_is_drained_and_aborted_before_the_error() {
    crate::asyncrt::install_test_host_runtime();
    let (_store, log, bucket) = bucket_with_parts(None, Duration::from_millis(200));
    let body = vec![7_u8; 8];
    let error = bucket
        .put_multipart_in_parts(
            "image",
            &body,
            1,
            crate::asyncrt::sleep(Duration::from_millis(300)),
        )
        .await
        .expect_err("the upload was interrupted");
    assert!(format!("{error:#}").contains("interrupted"), "{error:#}");
    let (started, finished) = log.aborted.lock().unwrap().expect("aborted by now");
    assert!(started >= 2, "parts were in flight: {started}");
    assert_eq!(started, finished, "the abort waited for the parts");
    assert_eq!(log.completed.load(Ordering::SeqCst), 0);
}

#[test]
fn a_link_that_carries_more_gets_more_parts_and_a_slow_one_gets_one() {
    let secs = Duration::from_secs;
    // 0.5 s a part: every step adds one, up to the most.
    let mut limit = 1;
    for _ in 0..10 {
        limit = parts_in_flight_after(limit, Duration::from_millis(500));
    }
    assert_eq!(limit, MULTIPART_MAX_PARTS_IN_FLIGHT);
    // 4 s alone would be 8 s for two, over a third of the timeout each: stay.
    assert_eq!(parts_in_flight_after(1, secs(4)), 1);
    // 2 s alone is 4 s for two.
    assert_eq!(parts_in_flight_after(1, secs(2)), 2);
    // More than half of the timeout: one fewer, and never fewer than one.
    assert_eq!(parts_in_flight_after(3, secs(8)), 2);
    assert_eq!(parts_in_flight_after(1, secs(14)), 1);
}

#[test]
fn a_body_over_ten_thousand_parts_gets_bigger_parts_or_is_refused() {
    const MIB: usize = 1024 * 1024;
    assert_eq!(part_bytes_for(100 * MIB, 5 * MIB).unwrap(), 5 * MIB);
    // 10,000 parts of 5 MiB hold 50,000 MiB.
    assert_eq!(part_bytes_for(50_000 * MIB, 5 * MIB).unwrap(), 5 * MIB);
    assert_eq!(part_bytes_for(50_001 * MIB, 5 * MIB).unwrap(), 6 * MIB);
    assert_eq!(part_bytes_for(100_000 * MIB, 5 * MIB).unwrap(), 10 * MIB);
    let too_big = part_bytes_for(MULTIPART_MAX_PARTS * MULTIPART_MAX_PART_BYTES + 1, 5 * MIB);
    assert!(too_big.is_err());
}

#[tokio::test]
async fn an_object_is_read_in_ranges_that_add_up_to_it() {
    crate::asyncrt::install_test_host_runtime();
    let store = Arc::new(CheckThenWrite::default());
    let bucket = bucket_on(&store);
    let body: Vec<u8> = (0..(12 * 1024 * 1024)).map(|n| (n % 251) as u8).collect();
    bucket.put("image", body.clone()).await.unwrap();
    let (size, mut ranges) = bucket.get_in_ranges("image").await.unwrap().unwrap();
    assert_eq!(size, body.len() as u64);
    let mut read = Vec::new();
    let mut lengths = Vec::new();
    while let Some(range) = ranges.next().await {
        let range = range.unwrap();
        lengths.push(range.len());
        read.extend_from_slice(&range);
    }
    assert_eq!(
        lengths,
        vec![MULTIPART_PART_BYTES, MULTIPART_PART_BYTES, 2 * 1024 * 1024]
    );
    assert!(read == body, "the ranges are not the object");
    assert!(bucket.get_in_ranges("absent").await.unwrap().is_none());
}

#[tokio::test]
async fn an_object_replaced_between_two_ranges_is_not_read_as_a_mixture() {
    use futures_util::StreamExt as _;
    crate::asyncrt::install_test_host_runtime();
    let (_store, _log, bucket) = bucket_with_parts(None, Duration::ZERO);
    let size = MULTIPART_PART_BYTES + 1;
    bucket.put("image", vec![1_u8; size]).await.unwrap();
    let (length, mut ranges) = bucket.get_in_ranges("image").await.unwrap().unwrap();
    assert_eq!(length, size as u64);
    assert_eq!(ranges.next().await.unwrap().unwrap()[0], 1);
    bucket.put("image", vec![2_u8; size]).await.unwrap();
    let second = ranges.next().await.unwrap();
    assert!(second.is_err(), "the second range came from another object");
}

/// Two parts share the link, the first ends slowly, and the second fails: it
/// shared the link too, though it was alone on it at the end.
#[tokio::test]
async fn a_part_that_shared_the_link_and_fails_alone_restarts_the_upload() {
    crate::asyncrt::install_test_host_runtime();
    let log = Arc::new(PartLog::default());
    let store = Arc::new(CheckThenWrite {
        parts: Some(PartScript {
            log: log.clone(),
            ends: vec![
                (1, Duration::from_millis(7_700), true),
                (2, Duration::from_millis(7_900), false),
            ],
            ..Default::default()
        }),
        ..Default::default()
    });
    let bucket = bucket_on(&store);
    let body: Vec<u8> = (0..32).collect();
    bucket
        .put_multipart_in_parts("image", &body, 4, std::future::pending())
        .await
        .unwrap();
    assert_eq!(log.completed.load(Ordering::SeqCst), 1);
}
