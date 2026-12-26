// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Fleet CLI and peer-diagnostic work executes outside the Actor execution
// domain.
#![allow(clippy::disallowed_methods)]
// Diagnose used to split by verdict rather than by kind, so a redirect kept
// the passes and lost the failures. Every check now goes through `Output`.

//! Production bucket deployment adapters reused by the clean-sheet host.

use crate::bucket::{Bucket, StorageProbeVerdict};
use crate::deploy;
use crate::js::{ModuleSource, WorkerConfigOptions};
use crate::ownership_store::NodeLeaseWire;
use crate::protocol::{DeployPointer, Manifest, ModuleKind, Rollout};
use anyhow::{bail, Context};
use std::borrow::Cow;

use crate::cli_output::Format;
use crate::cli_output::Output;
use crate::cli_output::Record;
use crate::note;

/// What a deployment produced.
///
/// Deploy is a narrative, so its progress belongs on stderr — but the
/// version is the datum a release script reads back, so it stays a row on
/// stdout rather than a line to grep out of the prose.
pub(crate) struct Deployed {
    worker: String,
    version: String,
    location: String,
    dry_run: bool,
    /// The version is uploaded and selected by nothing.
    staged: bool,
}

impl Record for Deployed {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "worker": self.worker,
            "version": self.version,
            "location": self.location,
            "dry_run": self.dry_run,
            "staged": self.staged,
        })
    }

    fn text(&self) -> Cow<'_, str> {
        Cow::Owned(if self.dry_run {
            format!(
                "Current Version ID: {} (dry run; nothing written)",
                self.version
            )
        } else if self.staged {
            format!("Staged Version ID: {} (not serving)", self.version)
        } else {
            format!("Current Version ID: {}", self.version)
        })
    }
}

/// One diagnostic verdict.
///
/// Every check is a row, whatever its verdict. The old shape sent `ok` and
/// `skip` to stdout and `fail` to stderr, so `celld diagnose > report.txt`
/// saved the passes and lost the failures. The exit code still carries the
/// summary, so a redirect and `$?` together say everything.
pub struct Check {
    verdict: &'static str,
    subject: String,
    detail: String,
}

impl Check {
    fn new(verdict: &'static str, subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            verdict,
            subject: subject.into(),
            detail: detail.into(),
        }
    }

    pub fn ok(subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new("ok", subject, detail)
    }

    pub fn fail(subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new("fail", subject, detail)
    }

    pub fn skip(subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new("skip", subject, detail)
    }
}

impl Record for Check {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "verdict": self.verdict,
            "check": self.subject,
            "detail": self.detail,
        })
    }

    fn text(&self) -> Cow<'_, str> {
        // The long-standing shape: `ok bucket ...`, `fail peer X: ...`.
        Cow::Owned(if self.detail.is_empty() {
            format!("{} {}", self.verdict, self.subject)
        } else {
            format!("{} {}: {}", self.verdict, self.subject, self.detail)
        })
    }
}
use std::time::Duration;
use tracing::info;

pub fn bucket_client(bucket: &str, endpoint: Option<&str>, region: &str) -> anyhow::Result<Bucket> {
    bucket_client_with_credentials(bucket, endpoint, region, None)
}

/// Build the authority-heartbeat client on its own HTTP connection pool.
///
/// Node lease traffic must not queue behind ordinary ownership, deployment,
/// or replica requests. Every `Bucket::open` builds its own transport, so a
/// dedicated instance keeps the safety lane isolated, and the `celld-lease`
/// app tag labels it in black-box storage traces.
pub fn lease_bucket_client_with_credentials(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    managed: Option<&crate::control_plane::ManagedStorageConfig>,
) -> anyhow::Result<Bucket> {
    open(bucket, endpoint, region, managed, Some("celld-lease"))
}

pub fn bucket_client_with_credentials(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    managed: Option<&crate::control_plane::ManagedStorageConfig>,
) -> anyhow::Result<Bucket> {
    open(bucket, endpoint, region, managed, None)
}

fn open(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    managed: Option<&crate::control_plane::ManagedStorageConfig>,
    app: Option<&str>,
) -> anyhow::Result<Bucket> {
    let credentials = managed.map(|managed| crate::bucket::StaticCredentials {
        access_key_id: managed.access_key_id.clone(),
        secret_access_key: managed.secret_access_key.clone(),
        session_token: managed.session_token.clone(),
    });
    Bucket::open(bucket, endpoint, region, credentials, app)
}

pub async fn validate_bucket(bucket: &Bucket) -> anyhow::Result<()> {
    bucket.validate().await.with_context(|| {
        format!(
            "bucket unavailable or inaccessible: {}://{}",
            bucket.scheme(),
            bucket.name
        )
    })
}

/// Validate storage issued by the Managed Control Plane and preserve the
/// operator-visible failure vocabulary. Newly issued provider credentials can
/// take a moment to propagate, so only the final rejection is authoritative.
pub async fn validate_managed_bucket(bucket: &Bucket) -> anyhow::Result<()> {
    const RETRIES: u32 = 5;
    for attempt in 1..=RETRIES {
        match validate_managed_bucket_once(bucket, attempt == RETRIES).await {
            Ok(()) => return Ok(()),
            Err(error) if attempt == RETRIES => return Err(error),
            Err(_) => {
                info!(
                    bucket = %bucket.name,
                    attempt,
                    "storage credential not accepted yet; retrying"
                );
                tokio::time::sleep(Duration::from_millis(500 * u64::from(attempt))).await;
            }
        }
    }
    unreachable!("loop returns on the final attempt")
}

async fn validate_managed_bucket_once(bucket: &Bucket, report: bool) -> anyhow::Result<()> {
    match bucket.validate().await {
        Ok(()) => Ok(()),
        Err(error) if crate::bucket::is_unauthorized(&error) => {
            if report {
                crate::control_plane::report_managed_runtime_state(
                    crate::control_plane::ManagedRuntimeState::CredentialRevoked,
                );
                bail!(
                    "managed storage credential was rejected or revoked for {}://{}",
                    bucket.scheme(),
                    bucket.name
                );
            }
            bail!(
                "managed storage credential was not accepted yet for {}://{}",
                bucket.scheme(),
                bucket.name
            );
        }
        Err(error) => {
            if report {
                crate::control_plane::report_managed_runtime_state(
                    crate::control_plane::ManagedRuntimeState::BucketUnavailable,
                );
            }
            Err(error).with_context(|| {
                format!(
                    "bucket unavailable or inaccessible: {}://{}",
                    bucket.scheme(),
                    bucket.name
                )
            })
        }
    }
}

/// Test the one bucket capability a fleet cannot run without.
///
/// A list proves the bucket answers a request. It does not prove the
/// store keeps the conditional write, and some stores accept the
/// precondition header and then ignore it. A fleet on such a store loses
/// a cell to two owners, or dies in a self-fence loop, minutes after an
/// operator read `ok bucket`. So diagnose provokes the rejections a
/// conforming store must produce.
///
/// The probe writes and deletes one small object, which a read-only
/// credential cannot do; `--read-only` skips it for that operator.
async fn probe_storage(out: &mut Output, bucket: &Bucket, read_only: bool) -> anyhow::Result<()> {
    if read_only {
        out.row(&Check::skip("bucket write probe", "--read-only"))?;
        return Ok(());
    }
    match bucket.probe_cas().await {
        Ok(()) => {
            out.row(&Check::ok(
                "bucket conditional write",
                "create, reject-create, update, reject-stale, one racing create, one racing update",
            ))?;
            Ok(())
        }
        Err(error) => {
            let detail = if crate::bucket::is_unauthorized(&error) {
                "the credential cannot write to the bucket, and a celld node requires write \
                 access; pass --read-only to diagnose with a read-only credential"
                    .to_string()
            } else {
                format!("{error:#}")
            };
            out.row(&Check::fail("bucket conditional write", detail))?;
            bail!("bucket failed the storage conformance probe")
        }
    }
}

/// Test the required conditional writes and ranged reads before a node serves,
/// and refuse to start when the store proves it cannot support celld.
///
/// The two probe outcomes get different answers on purpose. A violation
/// is a property of the store: it never clears. A node that serves anyway can
/// share a cell with another owner or fail when it reads stored cell data.
/// Refusing to start reports the permanent problem before either failure.
///
/// An ambiguous error is not that. `put_cas` runs with transport retries off,
/// so a slow or dropped connection answers `Err`. The complete probe retries
/// with a fresh key twice, then preserves the existing warn-and-serve result.
///
/// `managed` reports the refusal to the Managed Control Plane, the way
/// [`validate_managed_bucket`] reports its own failures. Without it an
/// enrolled installation that refuses to serve leaves only local stderr
/// behind, so the operator who most needs the reason cannot read it.
pub async fn probe_storage_before_serving(bucket: &Bucket, managed: bool) -> anyhow::Result<()> {
    const ATTEMPTS: usize = 3;
    for attempt in 1..=ATTEMPTS {
        match bucket.probe_startup_storage_steps().await {
            Ok(StorageProbeVerdict::Conformant) => return Ok(()),
            Ok(StorageProbeVerdict::Violation(reason)) => {
                if managed {
                    crate::control_plane::report_managed_runtime_state(
                        crate::control_plane::ManagedRuntimeState::StorageContractViolated,
                    );
                }
                bail!(
                    "the bucket does not keep the storage contract, so celld cannot serve cells \
                     safely on it: {reason}. Use a store that supports the required operations"
                )
            }
            Err(error) if attempt < ATTEMPTS => {
                tracing::warn!(
                    attempt,
                    attempts = ATTEMPTS,
                    error = format!("{error:#}"),
                    "could not verify the bucket storage contract; retrying"
                );
            }
            Err(error) => {
                tracing::warn!(
                    attempts = ATTEMPTS,
                    error = format!("{error:#}"),
                    "could not verify the bucket storage contract; starting anyway"
                );
                return Ok(());
            }
        }
    }
    unreachable!("the storage probe loop always returns on its last attempt")
}

pub async fn diagnose(
    bucket: &Bucket,
    peers: Vec<String>,
    unsafe_public_advertise: bool,
    read_only: bool,
    json: bool,
    // Checks the caller already made, printed through this command's one
    // `Output`. The listener binds happen before a bucket is even opened,
    // and printing them from there put three text lines in front of the
    // JSON, which broke `celld diagnose --json | jq` at its first line.
    preamble: Vec<Check>,
) -> anyhow::Result<()> {
    let mut out = Output::new(if json { Format::Json } else { Format::Text });
    for check in &preamble {
        out.row(check)?;
    }
    // Every verdict is flushed before the exit status is decided, so a
    // failing diagnosis still leaves the operator the checks that passed.
    let verdict =
        diagnose_checks(&mut out, bucket, peers, unsafe_public_advertise, read_only).await;
    out.finish()?;
    verdict
}

async fn diagnose_checks(
    out: &mut Output,
    bucket: &Bucket,
    peers: Vec<String>,
    unsafe_public_advertise: bool,
    read_only: bool,
) -> anyhow::Result<()> {
    validate_bucket(bucket).await?;
    out.row(&Check::ok(
        format!("bucket {}://{}", bucket.scheme(), bucket.name),
        "",
    ))?;
    // A store that cannot fence makes every peer result moot, so the
    // storage verdict comes before the fleet walk.
    probe_storage(out, bucket, read_only).await?;
    if !read_only {
        out.row(&match bucket.probe_token_repeats().await {
            Ok(repeats) => Check::ok(
                "cas token repeats for equal bytes",
                if repeats { "yes" } else { "no" },
            ),
            Err(error) => Check::skip("cas token repeats for equal bytes", format!("{error:#}")),
        })?;
    }

    let enumerated = peers.is_empty();
    let peers = if enumerated {
        let peers = node_lease_ids(bucket).await?;
        out.row(&Check::ok(
            "fleet",
            format!("{} node lease(s) enumerated", peers.len()),
        ))?;
        peers
    } else {
        peers
    };
    if peers.is_empty() {
        return Ok(());
    }
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build peer diagnostic client")?;
    let auth = crate::peer_auth::PeerAuth::for_client(
        crate::peer_auth::load_existing(bucket).await?,
        "diagnostic",
    )?;
    let mut failures = 0_usize;
    let mut expired = 0_usize;
    for peer in peers {
        let node = match live_node_lease(bucket, &peer).await {
            Ok(Some(node)) => node,
            Ok(None) if enumerated => {
                expired += 1;
                out.row(&Check::skip(format!("peer {peer}"), "lease is expired"))?;
                continue;
            }
            Ok(None) => {
                failures += 1;
                out.row(&Check::fail(
                    format!("peer {peer}"),
                    format!("node {peer} lease is expired"),
                ))?;
                continue;
            }
            Err(error) => {
                failures += 1;
                out.row(&Check::fail(format!("peer {peer}"), format!("{error}")))?;
                continue;
            }
        };
        let advertise = match crate::startup::parse_advertise(&node.addr) {
            Ok(advertise) => advertise,
            Err(error) => {
                failures += 1;
                out.row(&Check::fail(
                    format!("peer {peer}"),
                    format!("malformed advertise address {:?}: {error}", node.addr),
                ))?;
                continue;
            }
        };
        if advertise.is_public_ip() && !unsafe_public_advertise {
            failures += 1;
            out.row(&Check::fail(
                format!("peer {peer}"),
                format!(
                    "unsafe public advertise address {}; use a private overlay or \
                     --unsafe-public-advertise",
                    node.addr
                ),
            ))?;
            continue;
        }
        if let Err(error) = crate::peer_probe::probe(&http, &node, &auth).await {
            failures += 1;
            out.row(&Check::fail(
                format!("peer {peer} at {}", node.addr),
                format!("{error}"),
            ))?;
            continue;
        }
        let load_age_ms = if node.load.sampled_ms == 0 {
            "unknown".to_string()
        } else {
            crate::ownership_store::now_ms()
                .saturating_sub(node.load.sampled_ms)
                .to_string()
        };
        // A 1-byte RSS is the sentinel a platform without /proc leaves behind,
        // not a measurement. Report it the way the load age already reports a
        // missing sample, so no operator reads it as a real number.
        let rss_bytes = if node.load.rss_bytes <= 1 {
            "unknown".to_string()
        } else {
            node.load.rss_bytes.to_string()
        };
        // The shedding decision reads the in-use figure, not the resident set
        // size, so a diagnosis that prints only the latter cannot explain why
        // a node sheds. A node from before this field reports nothing, which
        // is not the same as zero.
        let in_use_bytes = node
            .load
            .in_use_bytes
            .map_or_else(|| "unknown".to_string(), |bytes| bytes.to_string());
        let owned_cells = node
            .load
            .owned_cells
            .map_or_else(|| "unknown".to_string(), |cells| cells.to_string());
        out.row(&Check::ok(
            format!("peer {} at {}", node.node, node.addr),
            format!(
                "(signed direct probe) protocol={} owned_cells={} resident_cells={} \
                 websockets={} rss_bytes={} in_use_bytes={} cpu_percent={:.2} fds={}/{} \
                 pressured={} shed_cells={} restoring={} load_age_ms={}",
                node.peer_protocol,
                owned_cells,
                node.load.resident_cells,
                node.load.host_websockets,
                rss_bytes,
                in_use_bytes,
                node.load.cpu_percent_x100 as f64 / 100.0,
                node.load.open_fds,
                node.load.fd_limit,
                node.load.pressured,
                node.load.shed_cells,
                node.load.restoring,
                load_age_ms,
            ),
        ))?;
    }
    if expired > 0 {
        out.row(&Check::ok(
            "fleet",
            format!("skipped {expired} expired node lease(s)"),
        ))?;
    }
    if failures > 0 {
        bail!("fleet diagnostics failed for {failures} peer(s)");
    }
    Ok(())
}

pub(crate) async fn live_node_lease(
    bucket: &Bucket,
    peer: &str,
) -> anyhow::Result<Option<NodeLeaseWire>> {
    let key = format!("nodes/{peer}.json");
    let node: NodeLeaseWire = serde_json::from_str(&get_string(bucket, &key).await?)
        .with_context(|| format!("decode {}://{}/{key}", bucket.scheme(), bucket.name))?;
    if node.node != peer {
        bail!(
            "node lease {key} identifies unexpected node {:?}",
            node.node
        );
    }
    if node.expires_ms <= crate::ownership_store::now_ms() {
        return Ok(None);
    }
    if node.addr.is_empty() {
        bail!("node {peer} lease has no advertised address");
    }
    Ok(Some(node))
}

pub(crate) async fn node_lease_ids(bucket: &Bucket) -> anyhow::Result<Vec<String>> {
    let mut nodes = Vec::new();
    for object in bucket
        .list("nodes/")
        .await
        .context("enumerate node leases")?
    {
        let Some(node) = object
            .location
            .as_ref()
            .strip_prefix("nodes/")
            .and_then(|key| key.strip_suffix(".json"))
        else {
            continue;
        };
        if !node.is_empty() {
            nodes.push(node.to_string());
        }
    }
    nodes.sort();
    nodes.dedup();
    Ok(nodes)
}

pub(crate) fn resolve_storage_location(
    bucket: &mut Option<String>,
    endpoint: &mut Option<String>,
    region: Option<&str>,
) -> String {
    let env = |name: &str| {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
    };
    if bucket.is_none() {
        *bucket = crate::cli_options::bucket_from_environment();
    }
    if endpoint.is_none() {
        *endpoint = env("S3_ENDPOINT");
    }
    region
        .map(str::to_string)
        .or_else(|| env("AWS_REGION"))
        .or_else(|| env("AWS_DEFAULT_REGION"))
        .unwrap_or_else(|| "us-east-1".to_string())
}

pub async fn run_deploy(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(mut options) = deploy::options_from_arguments(arguments)? else {
        deploy::print_help();
        return Ok(());
    };
    let region = resolve_storage_location(
        &mut options.bucket,
        &mut options.endpoint,
        options.region.as_deref(),
    );
    if !options.dry_run && options.bucket.is_none() {
        bail!(
            "celld deploy requires --bucket s3://NAME, gs://NAME or az://CONTAINER \
             (or CELLD_BUCKET)"
        );
    }
    let built = deploy::build(&options)?;
    built.report();
    if let (Some(path), Some(map)) = (&options.sourcemap, &built.sourcemap) {
        std::fs::write(path, map)
            .with_context(|| format!("write the source map to {}", path.display()))?;
        note!("Wrote the source map to {}", path.display());
    }
    let mut out = Output::new(if options.json {
        Format::Json
    } else {
        Format::Text
    });
    if options.dry_run {
        out.row(&Deployed {
            worker: built.script_name.clone(),
            version: built.version.clone(),
            location: String::new(),
            dry_run: true,
            staged: options.no_activate,
        })?;
        return out.finish();
    }

    let selection = options.selection();
    let bucket = options.bucket.expect("validated deployment bucket");
    let store = bucket_client(&bucket, options.endpoint.as_deref(), &region)?;
    validate_bucket(&store).await?;
    crate::wake_format::ensure_ready(&store).await?;
    let started = std::time::Instant::now();
    let manifest_write = deploy::write(&store, &built, selection).await?;
    let location = format!(
        "{}://{}/{}{}",
        store.scheme(),
        store.name,
        store.prefix,
        built.prefix
    );
    note!(
        "Uploaded {} ({:.2} sec)",
        built.script_name,
        started.elapsed().as_secs_f64()
    );
    note!("  {location}");
    match manifest_write {
        deploy::ManifestWrite::Created => {}
        deploy::ManifestWrite::Updated => note!(
            "This version was already deployed; its manifest is updated and keeps its first tag and timestamp. A node that already serves the version keeps its old cron schedule until it reloads the version or restarts."
        ),
        deploy::ManifestWrite::Unchanged => {
            note!("This version was already deployed; it keeps its first tag and timestamp.")
        }
    }
    out.row(&Deployed {
        worker: built.script_name.clone(),
        version: built.version.clone(),
        location,
        dry_run: false,
        staged: options.no_activate,
    })?;
    if options.no_activate {
        note!(
            "Nothing serves this version yet. Select it with `celld activate {}={}`.",
            built.script_name,
            built.version
        );
    } else {
        note!("Nodes adopt this version at their next pointer poll, without a restart.");
        // Only a hint: the deploy has committed, so a failed read must not fail it.
        let serving = deploy::read_fleet_pointer(&store)
            .await
            .inspect_err(|error| tracing::warn!(%error, "could not read the fleet pointer"))
            .ok()
            .flatten()
            .and_then(|(pointer, _)| pointer.script_name)
            .filter(|serving| *serving != built.script_name);
        if let Some(serving) = serving {
            note!(
                "{} serves requests, not {}. Deploy with --primary, or run `celld activate {}={} --primary {}`, to serve {}.",
                serving,
                built.script_name,
                built.script_name,
                built.version,
                built.script_name,
                built.script_name
            );
            if !built.manifest.crons.is_empty() {
                note!(
                    "Warning: cron triggers run only for the primary script, so the schedule of {} does not fire while {} serves. Deploy with --primary to run it.",
                    built.script_name,
                    serving
                );
            }
        }
    }
    out.finish()
}

async fn get_string(bucket: &Bucket, key: &str) -> anyhow::Result<String> {
    String::from_utf8(get_bytes(bucket, key).await?.into())
        .context("deployment module is not UTF-8")
}

async fn get_bytes(bucket: &Bucket, key: &str) -> anyhow::Result<bytes::Bytes> {
    let (bytes, _) = bucket.get(key).await?.with_context(|| {
        format!(
            "read {}://{}/{key}: no such key",
            bucket.scheme(),
            bucket.name
        )
    })?;
    Ok(bytes)
}

/// The fleet-wide pointer: the bucket's only application commit point.
pub const CURRENT_POINTER_KEY: &str = "deploy/current.json";

/// Load the primary script of the fleet pointer the caller already read.
/// The graph resolves every service from this same pointer, so one adoption
/// never mixes two reads of it.
pub async fn load_primary_worker(
    bucket: &Bucket,
    pointer: DeployPointer,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    load_worker_at_pointer(bucket, pointer, CURRENT_POINTER_KEY, node).await
}

/// Block until the fleet-wide pointer exists, so a self-hosted node that
/// starts before its first `celld deploy` idles instead of exiting.
///
/// The boot path reads `deploy/current.json` and treats "no such key" as
/// fatal, so a node started against an empty bucket exits and systemd
/// restarts it in a loop until a deployment appears. The pointer is the
/// authority, so the node waits for it and then serves it, with no
/// operator restart. A bucket or transport error still returns `Err`, so
/// a misconfigured bucket fails the boot rather than waiting forever.
pub async fn wait_for_deployment_pointer(bucket: &Bucket) -> anyhow::Result<()> {
    let mut waited = false;
    loop {
        if bucket.get(CURRENT_POINTER_KEY).await?.is_some() {
            if waited {
                tracing::info!(event = "initial_deployment_found");
            }
            return Ok(());
        }
        if !waited {
            waited = true;
            tracing::info!(
                event = "awaiting_initial_deployment",
                "no deployment yet; run `celld deploy` and the node serves it \
                 without a restart"
            );
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// Read the fleet-wide pointer without loading what it names. The watcher
/// compares it with the serving generation before it loads anything.
pub async fn read_current_pointer(bucket: &Bucket) -> anyhow::Result<DeployPointer> {
    serde_json::from_str(&get_string(bucket, CURRENT_POINTER_KEY).await?)
        .with_context(|| format!("decode {CURRENT_POINTER_KEY}"))
}

/// The reserved cron cell of the deployment the bucket serves now, or `None`
/// when that deployment declares no `triggers.crons`. A node can serve an older
/// deployment, or an older manifest of the same version, so its own generation
/// does not answer this for the fleet.
pub async fn current_cron_cell(bucket: &Bucket) -> anyhow::Result<Option<String>> {
    let pointer = read_current_pointer(bucket).await?;
    let manifest: Manifest = serde_json::from_str(
        &get_string(bucket, &format!("{}/manifest.json", pointer.prefix)).await?,
    )
    .with_context(|| format!("decode the manifest of {}", pointer.prefix))?;
    Ok((!manifest.crons.is_empty())
        .then(|| celld_logic::cron::reserved_cell(&manifest.script_name)))
}

/// The reserved cron cells that are not `own` and still have an alarm, with the
/// number of LIST calls that took.
///
/// The cells that the bucket holds come first, in one call for any fleet that
/// has few of them. A fleet in which no script but the node's own ever had a
/// schedule has nothing to sweep and reads no wake entry. Only when another cell
/// is listed are the wake entries walked, since the entries are keyed by the
/// minute and not by the cell: a cell that names no entry has no alarm.
pub async fn cron_cells_to_sweep(
    bucket: &Bucket,
    own: &str,
) -> anyhow::Result<(Vec<String>, usize)> {
    const PAGE_SIZE: usize = 256;
    let prefix = format!("cells/{}:", celld_logic::cron::RESERVED_CLASS);
    let mut others = Vec::new();
    let mut token = None;
    let mut lists = 0;
    loop {
        let page = bucket
            .common_prefixes_page(&prefix, None, token, PAGE_SIZE)
            .await
            .context("list the reserved cron cells")?;
        lists += 1;
        others.extend(
            crate::cell_cli::cell_scopes_from_prefixes(
                page.prefixes,
                Some(celld_logic::cron::RESERVED_CLASS),
                None,
            )
            .into_iter()
            .filter(|cell| cell != own),
        );
        match page.page_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    if others.is_empty() {
        return Ok((others, lists));
    }
    let (armed, walked) =
        crate::wake::cells_with_entries(bucket, celld_logic::cron::RESERVED_CLASS).await?;
    others.retain(|cell| armed.contains(cell));
    Ok((others, lists + walked))
}

/// Load a service-binding target. The fleet pointer's component map names
/// its deployment when it lists the script; otherwise the script's own
/// pointer does, which is how every deployment resolved before the map.
pub async fn load_service_worker(
    bucket: &Bucket,
    fleet: &DeployPointer,
    script: &str,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    if let Some(selected) = fleet.components.get(script) {
        let pointer = DeployPointer {
            script_name: Some(script.to_string()),
            version: selected.version.clone(),
            prefix: selected.prefix.clone(),
            rollout: Rollout { percent: 100 },
            components: Default::default(),
            secrets_revisions: Default::default(),
        };
        return load_worker_at_pointer(bucket, pointer, CURRENT_POINTER_KEY, node).await;
    }
    let pointer_key = format!("deploy/{script}/current.json");
    let pointer: DeployPointer = serde_json::from_str(&get_string(bucket, &pointer_key).await?)
        .with_context(|| format!("decode {pointer_key}"))?;
    load_worker_at_pointer(bucket, pointer, &pointer_key, node).await
}

pub async fn load_queue_consumer_attachment(
    bucket: &Bucket,
    queue: &str,
) -> anyhow::Result<Option<crate::protocol::QueueConsumerDeployment>> {
    let key = crate::protocol::queue_consumer_attachment_key(queue)
        .with_context(|| format!("invalid queue name {queue:?} in deployment manifest"))?;
    let Some((body, _)) = bucket.get(&key).await? else {
        return Ok(None);
    };
    let attachment: crate::protocol::QueueConsumerAttachment = serde_json::from_slice(&body)
        .with_context(|| format!("decode queue consumer attachment {key}"))?;
    crate::protocol::validate_queue_consumer_attachment(queue, &attachment)?;
    Ok(attachment.consumer)
}

pub async fn load_queue_consumer_worker(
    bucket: &Bucket,
    queue: &str,
    consumer: &crate::protocol::QueueConsumerDeployment,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    let pointer = DeployPointer {
        script_name: Some(consumer.script_name.clone()),
        version: consumer.version.clone(),
        prefix: consumer.prefix.clone(),
        rollout: Rollout { percent: 100 },
        components: Default::default(),
        secrets_revisions: Default::default(),
    };
    let pointer_key = format!("deploy/{}/current.json", consumer.script_name);
    let loaded = load_worker_at_pointer(bucket, pointer, &pointer_key, node).await?;
    anyhow::ensure!(
        loaded
            .options
            .queue_consumers
            .iter()
            .any(|config| config.queue == queue),
        "queue {queue:?} attachment resolved deployment {} of script {:?}, which does not consume that queue",
        consumer.version,
        consumer.script_name
    );
    Ok(loaded)
}

async fn load_worker_at_pointer(
    bucket: &Bucket,
    pointer: DeployPointer,
    pointer_key: &str,
    node: String,
) -> anyhow::Result<LoadedDeployment> {
    let manifest: Manifest = serde_json::from_str(
        &get_string(bucket, &format!("{}/manifest.json", pointer.prefix)).await?,
    )
    .context("decode deployment manifest")?;
    anyhow::ensure!(
        manifest.version == pointer.version,
        "deployment pointer for version {:?} resolved manifest version {:?}",
        pointer.version,
        manifest.version
    );
    if let Some(script_name) = &pointer.script_name {
        anyhow::ensure!(
            manifest.script_name == *script_name,
            "deployment pointer for script {script_name:?} resolved script {:?}",
            manifest.script_name
        );
    }
    crate::protocol::validate_required_features(&manifest.required_features)?;
    crate::protocol::validate_queue_manifest(&manifest)?;
    let prefix = &pointer.prefix;
    let mut fetched =
        futures_util::future::try_join_all(manifest.modules.iter().map(|module| async move {
            let key = format!("{prefix}/{}", module.name);
            let bytes = get_bytes(bucket, &key).await?;
            module.verify(&bytes)?;
            anyhow::Ok((module, bytes))
        }))
        .await?;
    let src = match manifest.main_module.as_deref() {
        Some(main) => {
            let position = fetched
                .iter()
                .position(|(module, _)| module.name == main)
                .with_context(|| {
                    format!("main module {main:?} is absent from the manifest module list")
                })?;
            let (_, bytes) = fetched.remove(position);
            String::from_utf8(bytes.into()).context("deployment main module is not UTF-8")?
        }
        None if manifest.assets.is_some() => {
            // Ingress is handled by the immutable asset resolver. Keeping a
            // synthetic Worker makes the runtime construction path uniform
            // and is a fail-closed guard if an asset-only request escapes it.
            "export default { fetch() { return new Response('Not found', { status: 404 }); } };"
                .to_string()
        }
        None => bail!("deployment has neither a main module nor assets"),
    };
    let mut modules = Vec::new();
    for (module, bytes) in fetched {
        let entry = match module.kind {
            Some(ModuleKind::Wasm) => (module.name.clone(), ModuleSource::Wasm(bytes)),
            None => (
                format!("./{}", module.name),
                ModuleSource::Text(
                    String::from_utf8(bytes.into()).context("deployment module is not UTF-8")?,
                ),
            ),
        };
        modules.push(entry);
    }
    let do_bindings = bindings(&manifest, "durable_object_namespace")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("class_name")?.as_str()?.to_string(),
            ))
        })
        .collect();
    // (env name, bucket name). The bucket name is the key space the
    // binding owns inside the fleet bucket; see [[r2]].
    let r2_bindings = bindings(&manifest, "r2_bucket")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("bucket_name")?.as_str()?.to_string(),
            ))
        })
        .collect();
    // (env name, stable database identity). A Cloudflare database_id survives
    // Worker renames and lets several Workers share the resource. A celld-only
    // config without one falls back to the database name.
    let d1_bindings = bindings(&manifest, "d1")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding
                    .get("database_id")
                    .or_else(|| binding.get("database_name"))?
                    .as_str()?
                    .to_string(),
            ))
        })
        .collect();
    // (env name, namespace identity). The identity is the config's `id`
    // verbatim: upstream's `kv_namespaces` has no human-readable name field, so
    // there is no second key to fall back to and none is invented.
    let kv_bindings = bindings(&manifest, "kv")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("id")?.as_str()?.to_string(),
            ))
        })
        .collect();
    let queue_bindings = bindings(&manifest, "queue")
        .filter_map(|binding| {
            Some(crate::js::QueueBinding {
                environment: binding.get("name")?.as_str()?.to_string(),
                queue: binding.get("queue")?.as_str()?.to_string(),
                delivery_delay: binding
                    .get("delivery_delay")
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|value| u32::try_from(value).ok())
                    .unwrap_or(0),
            })
        })
        .collect();
    let ratelimit_bindings = crate::protocol::validate_ratelimit_manifest(&manifest)?;
    let send_email_bindings = crate::protocol::validate_send_email_manifest(&manifest)?;
    let workflow_bindings = bindings(&manifest, "workflow")
        .filter_map(|binding| {
            Some(crate::js::WorkflowBinding {
                environment: binding.get("name")?.as_str()?.to_string(),
                workflow: binding.get("workflow_name")?.as_str()?.to_string(),
                class: binding.get("class_name")?.as_str()?.to_string(),
            })
        })
        .collect();
    // The `worker_loaders` key of the deployed config. Every entry becomes a
    // binding of its own, because each loader caches the Workers it loaded.
    let loader_bindings = bindings(&manifest, "worker_loader")
        .filter_map(|binding| binding.get("name")?.as_str().map(str::to_string))
        .collect();
    let version_metadata = bindings(&manifest, "version_metadata")
        .find_map(|binding| binding.get("name")?.as_str())
        .map(|binding| manifest.version_metadata(binding));
    let ai_binding = crate::protocol::ai_binding(&manifest)?;
    let services = service_bindings(&manifest);
    let tail_consumers: Vec<String> = crate::protocol::tail_consumers(&manifest)
        .map(str::to_string)
        .collect();
    let mut vars = worker_vars(&manifest);
    // Secrets are decrypted here, once per deployment load, and join the vars
    // as string bindings: one bucket read, nothing per request.
    let script_secrets =
        crate::secrets::load(bucket, &manifest, crate::secrets::Keys::from_environment).await?;
    vars.extend(script_secrets.env);
    // Store secrets are bindings of their own, not vars, so `process.env`
    // never holds them. One more bucket read per distinct store.
    // `.dev.vars` is read only for a binding that `celld dev` marked, so an
    // unreadable file cannot stop a Worker that has none.
    let dev_values = crate::secrets::dev_values_for(&manifest, crate::dev::store_values)?;
    let secret_scopes = crate::secrets::revision_scopes(&manifest)?;
    let secret_stores = crate::secrets::load_stores(
        bucket,
        &manifest,
        &dev_values,
        crate::secrets::Keys::from_environment,
    )
    .await?;
    // Hyperdrive connection strings are script secrets, or `celld dev` values.
    let hyperdrive = crate::hyperdrive::load(
        &manifest,
        script_secrets.consumed,
        crate::dev::is_dev_node().then_some(&dev_values),
    )?;
    let compat = crate::worker_compat(&manifest.raw_metadata);
    let assets = match &manifest.assets {
        Some(reference) => Some(
            crate::assets::AssetResolver::load(
                bucket,
                &pointer.prefix,
                reference,
                manifest.main_module.is_none(),
                // The resolver can consult this pointer again later: a
                // rolling restart serves new HTML from upgraded nodes while
                // this process still holds the boot index, and the fallback
                // is what keeps the new content-hashed assets servable
                // everywhere (denoland/celld#161).
                Some(crate::assets::FallbackSource {
                    pointer_key: pointer_key.to_string(),
                    boot_prefix: pointer.prefix.clone(),
                    script: manifest.script_name.clone(),
                }),
            )
            .await?,
        ),
        None => None,
    };
    let asset_binding = assets
        .as_ref()
        .and_then(crate::assets::AssetResolver::binding_name)
        .map(str::to_string);
    let script_name = manifest.script_name.clone();
    let version = manifest.version.clone();
    let prefix = pointer.prefix.clone();
    let crons = manifest.crons.clone();
    let containers = manifest.containers.clone();
    let fence_image = manifest.fence_image.clone();
    Ok(LoadedDeployment {
        options: WorkerConfigOptions {
            src,
            script_name: script_name.clone(),
            do_classes: manifest.do_classes,
            bindings: do_bindings,
            r2_bindings,
            d1_bindings,
            kv_bindings,
            queue_bindings,
            ratelimit_bindings,
            send_email_bindings,
            queue_consumers: manifest.queue_consumers,
            workflow_bindings,
            vars,
            node,
            modules,
            compat,
        },
        script_name,
        version,
        prefix,
        asset_binding,
        loader_bindings,
        version_metadata,
        secret_stores,
        secret_scopes,
        hyperdrive,
        ai_binding,
        assets,
        services,
        tail_consumers,
        crons,
        containers,
        fence_image,
    })
}

pub struct LoadedDeployment {
    pub options: WorkerConfigOptions,
    pub script_name: String,
    pub version: String,
    pub prefix: String,
    pub asset_binding: Option<String>,
    /// `env` names of this script's Worker Loaders, from its
    /// `worker_loaders` config. A script reaches no loader that it does not
    /// declare, and each loader keeps a cache of its own loaded Workers.
    pub loader_bindings: Vec<String>,
    /// The deployment's `version_metadata` binding, if it declares one.
    pub version_metadata: Option<crate::engine_api::VersionMetadata>,
    /// The deployment's Secrets Store bindings, decrypted at load.
    pub secret_stores: Vec<crate::secrets::StoreSecret>,
    /// The secrets scopes this load read (`secrets::revision_scopes`), whose
    /// revisions a generation records.
    pub secret_scopes: Vec<String>,
    /// The deployment's Hyperdrive bindings, with their connection strings.
    pub hyperdrive: Vec<crate::hyperdrive::HyperdriveBinding>,
    /// The `env` name of the deployment's `ai` binding, if it declares one.
    pub ai_binding: Option<String>,
    pub assets: Option<crate::assets::AssetResolver>,
    pub services: Vec<(String, String, Option<String>)>,
    /// The scripts that receive this Worker's trace items: its manifest's
    /// `tail_consumers`.
    pub tail_consumers: Vec<String>,
    /// `triggers.crons` from the manifest, driving the reserved cron cell.
    pub crons: Vec<String>,
    /// `containers` from the manifest: the classes whose cells supervise a
    /// container.
    pub containers: Vec<crate::container::ContainerSpec>,
    /// See `Manifest::fence_image`.
    pub fence_image: Option<String>,
}

fn bindings<'a>(
    manifest: &'a Manifest,
    kind: &'a str,
) -> impl Iterator<Item = &'a serde_json::Value> {
    manifest
        .raw_metadata
        .get("bindings")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter(move |binding| {
            binding.get("type").and_then(serde_json::Value::as_str) == Some(kind)
        })
}

fn service_bindings(manifest: &Manifest) -> Vec<(String, String, Option<String>)> {
    bindings(manifest, "service")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("service")?.as_str()?.to_string(),
                binding
                    .get("entrypoint")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
            ))
        })
        .collect()
}

fn worker_vars(manifest: &Manifest) -> Vec<(String, String)> {
    bindings(manifest, "plain_text")
        .filter_map(|binding| {
            Some((
                binding.get("name")?.as_str()?.to_string(),
                binding.get("text")?.as_str()?.to_string(),
            ))
        })
        .collect()
}
