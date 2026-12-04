// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Fleet initialization and resumable wake-index migration during startup.
use crate::bucket::Bucket;
use anyhow::{ensure, Context as _};

const KEY: &str = "wake/format.json";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FormatRecord {
    format: u8,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    migrating: bool,
    /// The birth registry's seed has started in this fleet. A binary from
    /// before the registry does not know the field, and this record refuses
    /// unknown fields, so it cannot read the marker and does not start.
    #[serde(default, skip_serializing_if = "is_zero")]
    registry: u8,
}

fn is_zero(value: &u8) -> bool {
    *value == 0
}

/// Write the registry's format marker into the format record, once. It is a
/// conditional write of the record that every starting node reads, so an older
/// binary that restarts after it fails to decode the record and refuses to
/// start. Returns `false` when the record is absent (the fleet is not
/// initialised) and an error for any record this binary cannot read.
pub(crate) async fn mark_registry(
    store: &dyn object_store::ObjectStore,
    prefix: &str,
) -> anyhow::Result<bool> {
    use object_store::{ObjectStoreExt as _, PutMode, PutOptions, PutPayload, UpdateVersion};
    let path = object_store::path::Path::from(format!("{prefix}{KEY}"));
    // A conditional write that another node won is read back: the record is
    // marked only when what is there says so.
    for _ in 0..8 {
        let read = match store.get(&path).await {
            Ok(read) => read,
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let version = UpdateVersion {
            e_tag: read.meta.e_tag.clone(),
            version: read.meta.version.clone(),
        };
        let mut record = decode(&read.bytes().await?)?;
        if record.registry != 0 {
            return Ok(true);
        }
        record.registry = 1;
        match crate::bucket::put_opts_retrying(
            store,
            &path,
            PutPayload::from_bytes(serde_json::to_vec(&record)?.into()),
            PutOptions::from(PutMode::Update(version)),
        )
        .await
        {
            Ok(_) => return Ok(true),
            Err(error) if crate::bucket::is_clean_cas_rejection(&error) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("the format record keeps changing: the registry marker is not confirmed")
}

fn decode(bytes: &[u8]) -> anyhow::Result<FormatRecord> {
    let record: FormatRecord = serde_json::from_slice(bytes)?;
    ensure!(
        record.format == 2,
        "unsupported wake format; this binary requires format 2"
    );
    Ok(record)
}

/// Complete initialization before a deployment or node can write fleet data.
/// Every concurrent starter can finish an interrupted inventory. The first
/// complete inventory permits serving; lagging starters can only add obsolete
/// discovery seeds, whose retirement order is below every writer identity.
pub async fn ensure_ready(bucket: &Bucket) -> anyhow::Result<()> {
    let result = initialize(bucket).await;
    if result.is_err() {
        // Another starter can finish and acquire its node lease while this
        // starter is checking leases or publishing readiness. Its complete
        // inventory is sufficient; rejecting that new lease strands an
        // otherwise successful concurrent restart.
        if let Some((bytes, _)) = bucket.get(KEY).await? {
            if !decode(&bytes)?.migrating {
                return Ok(());
            }
        }
    }
    result
}

const PAGE_SIZE: usize = 128;

/// Expired leases are a useful refusal check, not proof that an old process
/// cannot restart. The upgrade requires a coordinated stop of old writers;
/// v0.4.1 does not read the format marker and cannot honor a migration lock.
async fn ensure_stopped(bucket: &Bucket) -> anyhow::Result<()> {
    #[derive(serde::Deserialize)]
    struct Lease {
        expires_ms: u64,
    }
    let mut cursor = None;
    loop {
        let page = bucket.objects_page("nodes/", cursor, PAGE_SIZE).await?;
        for object in page.objects {
            let key = object.location.as_ref();
            if let Some((bytes, _)) = bucket.get(key).await? {
                let lease: Lease = serde_json::from_slice(&bytes)
                    .with_context(|| format!("cannot verify stopped node {key}"))?;
                ensure!(lease.expires_ms <= crate::asyncrt::wall_ms().max(0) as u64,
                    "node lease {key} is still live; stop every old node and wait for its lease to expire");
            }
        }
        cursor = page.page_token;
        if cursor.is_none() {
            return Ok(());
        }
    }
}

/// Seed the cell inventory in place. No SQLite image, log, ownership record,
/// deployment, or application object is rewritten. Repeating a seed PUT after
/// a lost response is harmless, even after serving starts: a positive-epoch
/// retirement proof can only classify it as obsolete, never as a new alarm.
async fn initialize(bucket: &Bucket) -> anyhow::Result<()> {
    if let Some((bytes, _)) = bucket.get(KEY).await? {
        if !decode(&bytes)?.migrating {
            return Ok(());
        }
    }
    ensure_stopped(bucket).await?;
    if bucket.get(KEY).await?.is_none() {
        let supported = ensure_legacy_layout(bucket).await;
        // A concurrent initializer can publish its marker and seeds during
        // the compatibility scan. Recheck the marker before rejecting those
        // seeds as unmarked data or attempting to create a new marker.
        if bucket.get(KEY).await?.is_none() {
            supported?;
            bucket
                .put_cas(
                    KEY,
                    serde_json::to_vec(&FormatRecord {
                        format: 2,
                        migrating: true,
                        registry: 0,
                    })?,
                    None,
                )
                .await?;
        }
    }
    let (bytes, token) = bucket
        .get(KEY)
        .await?
        .context("migration marker was not confirmed")?;
    if !decode(&bytes)?.migrating {
        return Ok(());
    }
    // Inventory cells, not legacy wake entries: the old delayed-DELETE bug
    // can have removed the only hint for a still-armed SQLite alarm. A cell
    // owner exists before its first write, including writes still in logs.
    let mut cursor = None;
    let mut seeds = 0;
    loop {
        let page = bucket
            .common_prefixes_page("cells/", None, cursor, PAGE_SIZE)
            .await?;
        for prefix in page.prefixes {
            let cell = prefix
                .strip_prefix("cells/")
                .context("invalid cell inventory prefix")?
                .trim_end_matches('/');
            ensure!(
                celld_logic::cell::valid_cell_scope(cell),
                "invalid cell identity: {cell}"
            );
            bucket
                .put(
                    &celld_logic::wake::migration_seed_key(cell),
                    serde_json::to_vec(
                        &serde_json::json!({"format": 2, "cell": cell, "migration_seed": true}),
                    )?,
                )
                .await?;
            seeds += 1;
        }
        cursor = page.page_token;
        if cursor.is_none() {
            break;
        }
    }
    ensure_stopped(bucket).await?;
    bucket
        .put_cas(
            KEY,
            serde_json::to_vec(&FormatRecord {
                format: 2,
                migrating: false,
                registry: 0,
            })?,
            Some(&token),
        )
        .await?;
    let (bytes, _) = bucket
        .get(KEY)
        .await?
        .context("completed migration marker is missing")?;
    ensure!(
        !decode(&bytes)?.migrating,
        "wake migration readiness was not confirmed; restart the node to resume"
    );
    if seeds > 0 {
        tracing::info!(seeds, "existing fleet wake index upgraded during startup");
    }
    Ok(())
}

// Only the released legacy layout is an import source. An unmarked immutable
// index can contain retired identities and cannot be reinterpreted as a fleet
// with no installation history.
async fn ensure_legacy_layout(bucket: &Bucket) -> anyhow::Result<()> {
    ensure!(
        bucket.get("wake-format.json").await?.is_none(),
        "unsupported experimental wake format"
    );
    for prefix in [
        "wake-v2/",
        "wake-retired-v2/",
        "wake/entries/",
        "wake/retired/",
    ] {
        ensure!(
            bucket
                .objects_page(prefix, None, 1)
                .await?
                .objects
                .is_empty(),
            "unmarked immutable wake data under {prefix}"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::ObjectStoreExt as _;
    use object_store::{PutMode, PutOptions, PutPayload};

    #[tokio::test]
    async fn the_registry_marker_is_written_once_and_this_binary_still_reads_the_record() {
        let store = InMemory::new();
        assert!(
            !mark_registry(&store, "fleet/").await.unwrap(),
            "no record yet"
        );
        store
            .put(
                &Path::from("fleet/wake/format.json"),
                br#"{"format":2}"#.to_vec().into(),
            )
            .await
            .unwrap();
        assert!(mark_registry(&store, "fleet/").await.unwrap());
        let body = store
            .get(&Path::from("fleet/wake/format.json"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let record = decode(&body).unwrap();
        assert_eq!(record.registry, 1);
        assert!(!record.migrating);
        assert!(
            mark_registry(&store, "fleet/").await.unwrap(),
            "a second call changes nothing"
        );
        let again = store
            .get(&Path::from("fleet/wake/format.json"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(body, again);
    }

    /// A store that aborts the first conditional write it sees the way a
    /// store with a per-key lock answers a same-key race, then behaves like
    /// memory.
    #[derive(Debug)]
    struct AbortsFirstConditionalWrite {
        inner: InMemory,
        aborted: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for AbortsFirstConditionalWrite {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("aborts-first-conditional-write")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for AbortsFirstConditionalWrite {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let conditional = !matches!(opts.mode, PutMode::Overwrite);
            if conditional && !self.aborted.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::AlreadyExists {
                    path: location.to_string(),
                    source: "Server returned non-2xx status code: 409 Conflict: \
                             <Error><Code>OperationAborted</Code></Error>"
                        .to_string()
                        .into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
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
            self.inner.list(prefix)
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
    }

    /// Two nodes starting at once race to mark the registry. A conditional
    /// write the store aborts did not apply and is not a lost race: it is
    /// retried, so neither starter fails.
    #[tokio::test]
    async fn two_starters_marking_the_registry_survive_an_aborted_write() {
        crate::asyncrt::install_test_host_runtime();
        let store = AbortsFirstConditionalWrite {
            inner: InMemory::new(),
            aborted: std::sync::atomic::AtomicBool::new(false),
        };
        store
            .put(
                &Path::from("fleet/wake/format.json"),
                br#"{"format":2}"#.to_vec().into(),
            )
            .await
            .unwrap();
        let (first, second) = tokio::join!(
            mark_registry(&store, "fleet/"),
            mark_registry(&store, "fleet/")
        );
        assert!(first.expect("the first starter is not failed"));
        assert!(second.expect("the second starter is not failed"));
    }
}
