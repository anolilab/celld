// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Immutable alarm discovery publications and restart-safe reclamation.
//!
//! SQLite assigns each installation a writer epoch and sequence. A foreground
//! PUT proves discovery before acknowledgment. Background work proves SQLite
//! replication and ownership before it advances a monotone retirement record.
//! Paginated, repeated LIST passes reclaim older objects, including mutations
//! whose caller stopped waiting before their remote effect.
use crate::bucket::Bucket;
use crate::ownership_store::BucketOwnership;
use crate::ownership_store::RecordReader;
use celld_logic::wake::elected_hint_needed;
use celld_logic::wake::parse_entry_key;
use celld_logic::wake::WakeCore;
use celld_logic::wake::{AlarmSnapshot, PublicationId, Retirement, ENTRY_PREFIX};
use futures_util::stream::{self, StreamExt as _};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;
use tracing::warn;

/// Stay-resident threshold: alarms due sooner than this keep their cell
/// resident when residency is cheaper than a wake cycle. Alarms further out
/// are evicted behind an entry.
pub fn resident_ms() -> i64 {
    static MS: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *MS.get_or_init(|| {
        crate::env_vars::with_default("CELLD_ALARM_RESIDENT_MS", 3_600_000)
            .expect("validated CELLD_ALARM_RESIDENT_MS")
    })
}

/// Split armed minutes into the due set and the next not-yet-due minute.
/// The periodic scan opens only due minutes but must wake for the next
/// upcoming one, or a restarted node's persisted alarm fires only at the
/// next tick.
fn partition_minutes(minutes: Vec<String>, now_ms: i64) -> (Vec<String>, Option<i64>) {
    let mut upcoming_ms: Option<i64> = None;
    let mut due = Vec::new();
    for minute in minutes {
        match celld_logic::wake::parse_minute_prefix(&minute) {
            Some(ms) if ms <= now_ms => due.push(minute),
            Some(ms) => upcoming_ms = Some(upcoming_ms.map_or(ms, |known| known.min(ms))),
            None => {}
        }
    }
    (due, upcoming_ms)
}

/// How long the scanner sleeps after a pass that has run for `elapsed_ms`: the
/// rest of the tick, or less when the next not-yet-due alarm minute lands
/// sooner. The tick is counted on the monotonic clock, so a wall-clock step
/// cannot stretch it; only the alarm minute is a wall-clock target, and the
/// result never exceeds one tick. A pass that overran its tick is followed at
/// once instead of by another full tick.
fn scan_wait_ms(tick_ms: u64, upcoming_ms: Option<i64>, elapsed_ms: u64, now_ms: i64) -> u64 {
    let tick_left = tick_ms.saturating_sub(elapsed_ms);
    match upcoming_ms {
        Some(upcoming_ms) => {
            tick_left.min(u64::try_from(upcoming_ms.saturating_sub(now_ms)).unwrap_or(0))
        }
        None => tick_left,
    }
}

/// Scan the due wake buckets: used by the boot-time orphan scan and the
/// periodic waker tick.
///
/// A delimiter listing enumerates armed minutes, then opens only due minutes.
/// Cleanup separately pages through all publications, including future ones.
/// Parsing every prefix avoids relying on provider ordering for discovery.
///
/// The returned minute bounds an Actor wake hint; SQLite supplies the actual
/// deadline and delivery authority. Malformed entries cannot reach ownership
/// or cleanup, because deleting an unclassified name could destroy live work.
///
/// The second return is the next not-yet-due minute, if any: the periodic
/// scanner sleeps until it instead of the next tick, so a persisted alarm of
/// a cell that is not resident fires on time.
pub async fn due_scan(bucket: &Bucket, now_ms: i64) -> (Vec<(String, i64)>, Option<i64>) {
    /// Bounded like every other fan-out against the store: a long outage can
    /// leave one due bucket per minute of backlog, and opening them all at
    /// once is the thundering herd the eviction bound exists to prevent.
    const BUCKET_READ_CONCURRENCY: usize = 16;

    let mut due = Vec::new();
    let minutes = match bucket.common_prefixes(ENTRY_PREFIX).await {
        Ok(minutes) => minutes,
        Err(e) => {
            warn!(error = %e, "wake due scan bucket listing failed");
            return (due, None);
        }
    };
    let (overdue, upcoming_ms) = partition_minutes(minutes, now_ms);

    let mut listings = futures_util::stream::iter(
        overdue
            .into_iter()
            .map(|minute| async move { (bucket.list(&minute).await, minute) }),
    )
    .buffer_unordered(BUCKET_READ_CONCURRENCY);
    while let Some((objects, minute)) = listings.next().await {
        let objects = match objects {
            Ok(objects) => objects,
            Err(e) => {
                warn!(error = %e, %minute, "wake due scan entry listing failed");
                continue;
            }
        };
        for object in objects {
            if let Some(entry) = parse_entry_key(object.location.as_ref()) {
                if entry.minute_ms <= now_ms {
                    due.push((entry.cell, entry.minute_ms));
                }
            }
        }
    }
    due.sort();
    due.dedup_by(|a, b| a.0 == b.0);
    (due, upcoming_ms)
}

/// Owner records the elected waker reads at once while it sorts the fleet's
/// due entries. These reads are deliberately outside the activation queue:
/// they hold no permit, so the node's own alarm wakes and cold requests never
/// queue behind the fleet's due set, and 32 in flight clears a thousand
/// entries in about a second of store latency.
const ELECTED_PROBE_CONCURRENCY: usize = 32;

/// The elected waker's pass over the due entries: the ones this node must
/// hint with `WakeHintScope::Fleet`.
///
/// One owner read per entry, without an activation permit, decides through
/// `elected_hint_needed` against the node leases the same tick's dead-node
/// scan read. Before this pass existed, every due entry in the fleet went
/// through the core's route on every node: an owner read under a permit,
/// then `Remote`, for cells whose live owners were about to fire the alarm
/// themselves. A read that fails keeps its entry, because the core's own
/// resolution is the authority and an entry dropped here on a transient
/// error would wait a whole tick.
pub async fn elected_due(
    ownership: &BucketOwnership,
    node: &str,
    live: &BTreeSet<String>,
    due: Vec<(String, i64)>,
) -> Vec<(String, i64)> {
    probe_entries(ownership, node, live, true, due).await
}

/// Keep a persisted local owner even when this process has lost its in-memory
/// cell. Only the elected scanner resolves dead or unknown foreign owners.
/// An Owned hint alone cannot recover an unknown cell after a same-name restart.
pub(crate) async fn probe_entries(
    ownership: &BucketOwnership,
    node: &str,
    live: &BTreeSet<String>,
    elected: bool,
    entries: Vec<(String, i64)>,
) -> Vec<(String, i64)> {
    let probed: Vec<(
        String,
        i64,
        anyhow::Result<Option<celld_logic::OwnerRecord>>,
    )> = stream::iter(entries)
        .map(|(cell, entry_ms)| async move {
            let owner = ownership
                .resolve_owner(&cell, RecordReader::WakeDiscovery)
                .await;
            (cell, entry_ms, owner)
        })
        .buffer_unordered(ELECTED_PROBE_CONCURRENCY)
        .collect()
        .await;
    let mut failed = 0usize;
    let mut hinted: Vec<(String, i64)> = probed
        .into_iter()
        .filter_map(|(cell, entry_ms, owner)| match owner {
            Err(_) => {
                failed += 1;
                elected.then_some((cell, entry_ms))
            }
            Ok(record) => {
                let owner = record.as_ref().and_then(|record| record.node.as_deref());
                let owner_live = owner.is_some_and(|owner| live.contains(owner));
                (owner == Some(node) || (elected && elected_hint_needed(owner, node, owner_live)))
                    .then_some((cell, entry_ms))
            }
        })
        .collect();
    if failed > 0 {
        warn!(
            failed,
            elected, "wake probe owner reads failed; only the elected scanner hints those entries"
        );
    }
    hinted.sort();
    hinted
}

/// Run the periodic wake scan after node authority and the boot scan complete.
/// The interval, election, store reads, and Actor hints stay in one path so a
/// caller cannot run a scan without delivering the entries it discovers.
pub async fn run_periodic(
    bucket: Bucket,
    ownership: std::sync::Arc<BucketOwnership>,
    node: String,
    actor: tokio::sync::mpsc::UnboundedSender<crate::actor::Message>,
    tick_ms: u64,
    hosts_cells: bool,
) {
    if !hosts_cells {
        // An earlier run of this node may have held the role while it
        // still hosted cells; hand it on now, not at its expiry.
        release_waker(&bucket, &node).await;
    }
    tokio::join!(
        run_due_scans(
            bucket.clone(),
            ownership.clone(),
            node.clone(),
            actor.clone(),
            tick_ms,
            hosts_cells
        ),
        run_cleanup(bucket, ownership, node, actor, tick_ms, hosts_cells),
    );
}

async fn run_cleanup(
    bucket: Bucket,
    ownership: std::sync::Arc<BucketOwnership>,
    node: String,
    actor: tokio::sync::mpsc::UnboundedSender<crate::actor::Message>,
    tick_ms: u64,
    hosts_cells: bool,
) {
    let mut tick = crate::asyncrt::interval(Duration::from_millis(tick_ms));
    tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
    let mut collector = Collector::default();
    tick.tick().await;
    loop {
        tick.tick().await;
        let refresh = match collector.pass(&bucket).await {
            Ok(refresh) => refresh,
            Err(error) => {
                warn!(%error, "wake cleanup page failed");
                continue;
            }
        };
        let now_ms = crate::asyncrt::wall_ms();
        let elected = try_hold_waker(
            &bucket,
            &node,
            hosts_cells,
            now_ms,
            tick_ms.saturating_mul(3).min(i64::MAX as u64) as i64,
        )
        .await;
        let live = if elected {
            crate::dead_node_gc::live_nodes(&bucket, now_ms.max(0) as u64).await
        } else {
            BTreeSet::new()
        };
        let refresh = probe_entries(&ownership, &node, &live, elected, refresh).await;
        for (cell, entry_ms) in refresh {
            if actor
                .send(crate::actor::Message::MaintainWake { cell: cell.clone() })
                .is_err()
            {
                return;
            }
            if actor
                .send(crate::actor::Message::WakeHint {
                    cell,
                    entry_ms,
                    // The probe excludes live foreign owners before admission.
                    // Fleet also admits a persisted local owner absent from RAM.
                    scope: celld_logic::WakeHintScope::Fleet,
                })
                .is_err()
            {
                return;
            }
        }
        if actor.is_closed() {
            return;
        }
    }
}

async fn run_due_scans(
    bucket: Bucket,
    ownership: std::sync::Arc<BucketOwnership>,
    node: String,
    actor: tokio::sync::mpsc::UnboundedSender<crate::actor::Message>,
    tick_ms: u64,
    hosts_cells: bool,
) {
    let mut dead_node_gc = crate::dead_node_gc::DeadNodeGc::default();
    loop {
        let started_mono_ms = crate::asyncrt::mono_ms();
        let elected = dead_node_gc
            .run_elected_pass(&bucket, &node, hosts_cells, tick_ms)
            .await;
        let (due, upcoming_ms) = due_scan(&bucket, crate::asyncrt::wall_ms()).await;
        let (scope, due) = match elected {
            Some(live) => (
                celld_logic::WakeHintScope::Fleet,
                elected_due(&ownership, &node, &live, due).await,
            ),
            None => (celld_logic::WakeHintScope::Owned, due),
        };
        for (cell, entry_ms) in due {
            if actor
                .send(crate::actor::Message::WakeHint {
                    cell,
                    entry_ms,
                    scope,
                })
                .is_err()
            {
                return;
            }
        }
        // Sleep until the next tick after this pass began, or the next
        // not-yet-due alarm minute if it lands sooner. An early scan is the
        // same idempotent pass as a tick scan, and an overrun pass is followed
        // at once, as the old interval did, never by a full extra tick.
        let elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(started_mono_ms);
        let wait_ms = scan_wait_ms(tick_ms, upcoming_ms, elapsed_ms, crate::asyncrt::wall_ms());
        if wait_ms > 0 {
            crate::asyncrt::sleep(Duration::from_millis(wait_ms)).await;
        }
    }
}

#[derive(serde::Deserialize)]
struct WakerRoleLease {
    node: String,
    expires_ms: i64,
}

async fn same_node_still_holds(bucket: &Bucket, key: &str, node: &str) -> bool {
    let Ok(Some((bytes, _))) = bucket.get(key).await else {
        return false;
    };
    let Ok(lease) = serde_json::from_slice::<WakerRoleLease>(&bytes) else {
        return false;
    };
    lease.node == node && lease.expires_ms > crate::asyncrt::wall_ms()
}

/// Advisory waker-role lease: one holder per fleet to avoid N nodes polling.
/// Correctness never depends on it — concurrent wakers race activation CAS
/// harmlessly — so a caller skips the tick when another node holds the role.
/// A node that hosts no cells (`hosts_cells` false) never takes it: the
/// elected node's hints are what start a dead owner's alarms, and a node that
/// can admit no cell would keep renewing a role it cannot serve.
pub async fn try_hold_waker(
    bucket: &Bucket,
    node: &str,
    hosts_cells: bool,
    now_ms: i64,
    ttl_ms: i64,
) -> bool {
    hosts_cells && try_hold_lease(bucket, WAKER_KEY, node, now_ms, ttl_ms).await
}

/// Give up the waker role if this node holds it, by expiring the lease in
/// place so another node may take it on its next tick.
pub(crate) async fn release_waker(bucket: &Bucket, node: &str) {
    let Ok(Some((bytes, etag))) = bucket.get(WAKER_KEY).await else {
        return;
    };
    let Ok(lease) = serde_json::from_slice::<WakerRoleLease>(&bytes) else {
        return;
    };
    if lease.node != node {
        return;
    }
    let body = format!("{{\"node\":{node:?},\"expires_ms\":0}}").into_bytes();
    if let Err(error) = bucket.put_cas(WAKER_KEY, body, Some(&etag)).await {
        warn!(%error, "could not release the waker role");
    }
}

const WAKER_KEY: &str = "wake/waker.json";

/// The advisory lease at `key`, with the same holder-and-expiry body as the
/// waker role, so that work only some nodes do can elect its own holder.
pub(crate) async fn try_hold_lease(
    bucket: &Bucket,
    key: &str,
    node: &str,
    now_ms: i64,
    ttl_ms: i64,
) -> bool {
    let body =
        |expires: i64| format!("{{\"node\":{node:?},\"expires_ms\":{expires}}}").into_bytes();
    let token = match bucket.get(key).await {
        // absent (or unreadable): claim if absent
        Ok(None) | Err(_) => None,
        Ok(Some((bytes, etag))) => {
            let lease = serde_json::from_slice::<WakerRoleLease>(&bytes).ok();
            let held_by_us = lease.as_ref().is_some_and(|lease| lease.node == node);
            let expires = lease.map_or(0, |lease| lease.expires_ms);
            if !celld_logic::wake::waker_may_claim(held_by_us, expires, now_ms) {
                return false;
            }
            Some(etag)
        }
    };
    match bucket
        .put_cas(key, body(now_ms + ttl_ms), token.as_deref())
        .await
    {
        Ok(Some(_)) => true,
        // The cleanup loop and the due-scan loop renew the same node's role.
        // A clean CAS conflict can be their overlap, so check the winner
        // before cancelling a GC pass and repeating its fleet-wide LIST.
        Ok(None) => same_node_still_holds(bucket, key, node).await,
        Err(_) => false,
    }
}

/// Run `work` while this node holds the advisory waker role, renewing it every
/// third of its lifetime, which is three ticks. `None` means the role is
/// another node's, or was lost mid-pass; the dropped `work` cancels its
/// remaining I/O. `pass` names the work in the log of a lost renewal.
pub(crate) async fn while_holding_waker<F: std::future::Future>(
    bucket: &Bucket,
    node: &str,
    hosts_cells: bool,
    tick_ms: u64,
    pass: &str,
    work: F,
) -> Option<F::Output> {
    if !hosts_cells {
        return None;
    }
    while_holding_lease(bucket, WAKER_KEY, node, tick_ms, pass, work).await
}

/// [`while_holding_waker`] for the lease at `key`.
pub(crate) async fn while_holding_lease<F: std::future::Future>(
    bucket: &Bucket,
    key: &str,
    node: &str,
    tick_ms: u64,
    pass: &str,
    work: F,
) -> Option<F::Output> {
    let ttl_ms = tick_ms.saturating_mul(3).min(i64::MAX as u64);
    let hold = || async {
        try_hold_lease(
            bucket,
            key,
            node,
            crate::ownership_store::now_ms() as i64,
            ttl_ms as i64,
        )
        .await
    };
    if !hold().await {
        return None;
    }
    let mut renewal = crate::asyncrt::interval(Duration::from_millis((ttl_ms / 3).max(1)));
    renewal.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
    renewal.tick().await;
    tokio::pin!(work);
    loop {
        crate::asyncrt::select_biased! {
            "a due waker-lease renewal wins a tie with completion of the pass";
            _ = renewal.tick() => {
                if !hold().await {
                    warn!(key, "lease renewal failed; cancelling {pass}");
                    return None;
                }
            },
            output = &mut work => return Some(output),
        }
    }
}

/// Per-node publication and retirement caches. Durable inventory belongs to
/// LIST; an error or cancellation leaves no reservation for a later task.
#[derive(Default)]
pub struct WakeFlusher {
    pub core: Mutex<WakeCore>,
    settled: Mutex<BTreeMap<String, PublicationId>>,
}

/// The alarm source and its replication proof belong to the same host.
/// Keeping this boundary together prevents cleanup from proving a position
/// through a replacement runtime that did not produce the snapshot.
pub(crate) trait AlarmHost: Sync {
    fn alarm_snapshot(&self, cell: &str) -> anyhow::Result<AlarmSnapshot>;
    fn prove_alarm<'a>(
        &'a self,
        cell: &'a str,
        epoch: u64,
        position: u64,
    ) -> impl std::future::Future<Output = anyhow::Result<(u64, celld_logic::ProofSource)>> + Send + 'a;
}

impl AlarmHost for crate::cell_host::CellHost {
    fn alarm_snapshot(&self, cell: &str) -> anyhow::Result<AlarmSnapshot> {
        Ok(self.with_alarm(cell, |alarm, _| alarm))
    }

    fn prove_alarm<'a>(
        &'a self,
        cell: &'a str,
        epoch: u64,
        position: u64,
    ) -> impl std::future::Future<Output = anyhow::Result<(u64, celld_logic::ProofSource)>> + Send + 'a
    {
        self.await_durable(cell, epoch, position)
    }
}

impl WakeFlusher {
    pub fn new() -> Self {
        Self::default()
    }

    /// Publish exactly the identity captured at the committed source. An old
    /// PUT can finish after retirement, but can only recreate an obsolete key.
    pub(crate) async fn publish(
        &self,
        bucket: &Bucket,
        cell: &str,
        alarm: AlarmSnapshot,
    ) -> anyhow::Result<()> {
        if alarm.at_ms().is_none() {
            return Ok(());
        }
        anyhow::ensure!(
            alarm.source().is_some_and(|source| source.id.epoch > 0)
                && alarm.at_ms().is_some_and(|at| at >= 0),
            "armed alarm has no committed wake identity"
        );
        let publication = self.core.lock().unwrap().publication(cell, alarm);
        let Some(publication) = publication else {
            return Ok(());
        };
        let body = serde_json::to_vec(&serde_json::json!({
            "format": 2, "cell": cell, "due_ms": alarm.at_ms(),
            "identity": alarm.source().unwrap().id.to_string(),
        }))?;
        bucket.put(&publication.key, body).await?;
        self.core.lock().unwrap().confirm(cell, alarm);
        Ok(())
    }

    /// Bind the durability wait to the original writer and source snapshot.
    /// The equality check rejects queued observations from a replaced runtime.
    /// A subsequent arm is safe: this certificate cannot retire its larger ID.
    pub(crate) async fn maintain(
        &self,
        bucket: &Bucket,
        cell: &str,
        alarm: AlarmSnapshot,
        host: &impl AlarmHost,
        ownership: &crate::actor::Ownership,
        node: &str,
    ) -> anyhow::Result<()> {
        let Some(source) = alarm.source() else {
            tracing::debug!(%cell, "wake maintenance has no resident source; awaiting discovery");
            return Ok(());
        };
        if self
            .settled
            .lock()
            .unwrap()
            .get(cell)
            .is_some_and(|id| *id >= source.id)
        {
            return Ok(());
        }
        if !host.alarm_snapshot(cell)?.same_installation(alarm) {
            return Ok(());
        }
        self.publish(bucket, cell, alarm).await?;
        let (durable, _) = host
            .prove_alarm(cell, source.id.epoch, source.position)
            .await?;
        anyhow::ensure!(durable >= source.position, "wake retirement proof is short");
        let owner = ownership
            .read_owner(
                cell,
                RecordReader::WakeRetirement {
                    epoch: source.id.epoch,
                },
            )
            .await
            .map_err(|_| anyhow::anyhow!("wake retirement ownership read failed"))?;
        anyhow::ensure!(
            owner.is_some_and(|owner| {
                owner.epoch == source.id.epoch
                    && crate::session::names_this_process(node, cell, &owner)
            }),
            "wake retirement lost writer authority"
        );
        let proof = RetirementProof(Retirement {
            id: source.id,
            at_ms: alarm.at_ms(),
        });
        let previous = publish_retirement(bucket, cell, &proof).await?;
        // Normal churn must not wait behind the fleet's bounded LIST cursor.
        // The same durable proof authorizes these exact immutable names. This
        // advisory batch can be lost or cancelled without blocking later arms.
        let mut obsolete: BTreeSet<_> = self
            .core
            .lock()
            .unwrap()
            .take_retired(cell, proof.0)
            .into_iter()
            .collect();
        if let Some(previous) = previous {
            if let Some(at_ms) = previous.at_ms.filter(|_| proof.0.retires(previous.id)) {
                obsolete.insert(celld_logic::wake::entry_key(at_ms, cell, previous.id));
            }
        }
        for key in obsolete {
            if let Err(error) = bucket.delete(&key).await {
                warn!(%cell, %key, %error, "wake eager entry delete failed; collector will retry");
            }
        }
        let mut settled = self.settled.lock().unwrap();
        let id = settled.entry(cell.to_string()).or_insert(source.id);
        *id = (*id).max(source.id);
        Ok(())
    }

    pub fn covered(&self, cell: &str, alarm: AlarmSnapshot) -> bool {
        self.core.lock().unwrap().covered(cell, alarm)
    }

    pub fn forget(&self, cell: &str) {
        self.core.lock().unwrap().forget(cell);
        self.settled.lock().unwrap().remove(cell);
    }

    // Reuse a retired name at the actual PUT boundary, so the independent
    // store observer must catch a later DELETE destroying acknowledged work.
}

// Only `maintain` constructs this after all three remote proofs. A bare
// boolean from an alarm notification cannot authorize destructive cleanup.
struct RetirementProof(Retirement);

fn retirement_key(cell: &str) -> String {
    format!("wake/retired/{cell}.json")
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RetirementRecord {
    format: u8,
    identity: String,
    at_ms: Option<i64>,
}

impl RetirementRecord {
    fn decode(bytes: &[u8]) -> anyhow::Result<Retirement> {
        let record: Self = serde_json::from_slice(bytes)?;
        anyhow::ensure!(record.format == 2, "unsupported wake retirement format");
        let id = PublicationId::parse(&record.identity)
            .ok_or_else(|| anyhow::anyhow!("invalid wake retirement identity"))?;
        anyhow::ensure!(
            id.epoch > 0 && record.at_ms.is_none_or(|at| at >= 0),
            "invalid wake retirement record"
        );
        Ok(Retirement {
            id,
            at_ms: record.at_ms,
        })
    }
}

async fn publish_retirement(
    bucket: &Bucket,
    cell: &str,
    proof: &RetirementProof,
) -> anyhow::Result<Option<Retirement>> {
    let retirement = proof.0;
    let key = retirement_key(cell);
    let body = serde_json::to_vec(&RetirementRecord {
        format: 2,
        identity: retirement.id.to_string(),
        at_ms: retirement.at_ms,
    })?;
    // Each retry retains the same source identity. An ambiguous CAS can have
    // applied; reading it back is sufficient, without reassigning its token
    // to current intent or falling back to an unconditional overwrite.
    for _ in 0..3 {
        let observed = bucket.get(&key).await?;
        let previous = observed
            .as_ref()
            .map(|(bytes, _)| RetirementRecord::decode(bytes))
            .transpose()?;
        if let Some(old) = previous {
            if old.id == retirement.id {
                anyhow::ensure!(
                    old == retirement,
                    "wake identity reused for a different alarm"
                );
                return Ok(previous);
            }
            if old.id > retirement.id {
                return Ok(previous);
            }
        }
        let token = observed.as_ref().map(|(_, token)| token.as_str());
        if bucket.put_cas(&key, body.clone(), token).await?.is_some() {
            return Ok(previous);
        }
    }
    anyhow::bail!("wake retirement CAS remained contended")
}

/// Delete every wake entry naming `cell`.
///
/// Only for a reserved cell whose class the serving generation no longer
/// exports: no node can restore or start it, so the alarm it names can never
/// fire, and every entry left behind wakes a class that cannot run on every
/// scan. One walk of the entry space.
pub async fn retire_cell(bucket: &Bucket, cell: &str) -> anyhow::Result<usize> {
    const PAGE_SIZE: usize = 256;
    let mut cursor = None;
    let mut deleted = 0;
    loop {
        let page = bucket
            .objects_page(ENTRY_PREFIX, cursor.clone(), PAGE_SIZE)
            .await?;
        for object in &page.objects {
            let key = object.location.to_string();
            if parse_entry_key(&key).is_some_and(|entry| entry.cell == cell) {
                bucket.delete(&key).await?;
                deleted += 1;
            }
        }
        match page.page_token {
            Some(token) => cursor = Some(token),
            None => return Ok(deleted),
        }
    }
}

/// The cells of `class` that a wake entry names: the ones that have an alarm,
/// and the LIST calls it took. One walk of the entry space, like
/// [`retire_cell`].
pub async fn cells_with_entries(
    bucket: &Bucket,
    class: &str,
) -> anyhow::Result<(BTreeSet<String>, usize)> {
    const PAGE_SIZE: usize = 256;
    let prefix = format!("{class}:");
    let mut cells = BTreeSet::new();
    let mut cursor = None;
    let mut lists = 0;
    loop {
        let page = bucket
            .objects_page(ENTRY_PREFIX, cursor.clone(), PAGE_SIZE)
            .await?;
        lists += 1;
        for object in &page.objects {
            if let Some(entry) = parse_entry_key(object.location.as_ref()) {
                if entry.cell.starts_with(&prefix) {
                    cells.insert(entry.cell);
                }
            }
        }
        match page.page_token {
            Some(token) => cursor = Some(token),
            None => return Ok((cells, lists)),
        }
    }
}

/// One bounded pass through the provider's opaque LIST continuation token.
/// Keep the next token only on success, and wrap after the last page: a late
/// PUT can appear behind any cursor, even after a successful DELETE.
#[derive(Default)]
pub(crate) struct Collector {
    cursor: Option<String>,
}

impl Collector {
    pub(crate) async fn pass(&mut self, bucket: &Bucket) -> anyhow::Result<Vec<(String, i64)>> {
        const PAGE_SIZE: usize = 128;
        const CONCURRENCY: usize = 8;
        let now_ms = crate::asyncrt::wall_ms();
        let page = match bucket
            .objects_page(ENTRY_PREFIX, self.cursor.clone(), PAGE_SIZE)
            .await
        {
            Ok(page) => page,
            Err(error) => {
                // Provider tokens can expire. Retrying the same invalid token
                // forever would make a finite interruption strand all cleanup.
                self.cursor = None;
                return Err(error);
            }
        };
        let mut cells: BTreeMap<String, Vec<(String, celld_logic::wake::ListedEntry)>> =
            BTreeMap::new();
        for object in page.objects {
            let key = object.location.to_string();
            if let Some(entry) = parse_entry_key(&key) {
                cells
                    .entry(entry.cell.clone())
                    .or_default()
                    .push((key, entry));
            }
        }
        let mut pending = stream::iter(cells)
            .map(|(cell, entries)| async move {
                let record = match bucket.get(&retirement_key(&cell)).await {
                    Ok(Some((bytes, _))) => match RetirementRecord::decode(&bytes) {
                        Ok(record) => Some(record),
                        Err(error) => {
                            warn!(%cell, %error, "wake retirement record rejected");
                            return None;
                        }
                    },
                    Ok(None) => None,
                    Err(error) => {
                        warn!(%cell, %error, "wake retirement read failed");
                        return None;
                    }
                };
                let mut refresh = None;
                for (key, entry) in entries {
                    if record.is_some_and(|record| record.retires(entry.id)) {
                        // No mutation completion changes eligibility. Failure,
                        // timeout, or task cancellation is retried by another LIST.
                        if let Err(error) = bucket.delete(&key).await {
                            warn!(%cell, %key, %error, "wake obsolete entry delete failed");
                        }
                    } else if entry.minute_ms <= now_ms {
                        // Even a matching certificate can trail an unreported
                        // consume. A bounded truth refresh also repairs that cut
                        // after the former owner and its callback inventory vanish.
                        // Future entries wait until their minute: refreshing them
                        // now would reactivate every sleeping cell on each sweep.
                        refresh = Some(refresh.unwrap_or(entry.minute_ms).min(entry.minute_ms));
                    }
                }
                refresh.map(|minute| (cell, minute))
            })
            .buffer_unordered(CONCURRENCY);
        let mut refresh = Vec::new();
        while let Some(cell) = pending.next().await {
            if let Some(cell) = cell {
                refresh.push(cell);
            }
        }
        self.cursor = page.page_token;
        Ok(refresh)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leases_at_different_keys_have_separate_holders() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = Bucket::open_dev(&dir.path().join("bucket.db")).unwrap();
            let now = crate::ownership_store::now_ms() as i64;
            assert!(try_hold_waker(&bucket, "node-a", true, now, 60_000).await);
            assert!(!try_hold_waker(&bucket, "node-b", true, now, 60_000).await);
            // The compactor's lease is another object: node-b holds it while
            // node-a holds the waker role, and node-a cannot take it from node-b.
            let key = crate::cell_directory_compactor::LEASE_KEY;
            assert!(try_hold_lease(&bucket, key, "node-b", now, 60_000).await);
            assert!(!try_hold_lease(&bucket, key, "node-a", now, 60_000).await);
            assert!(try_hold_lease(&bucket, key, "node-b", now + 1, 60_000).await);
            assert!(try_hold_waker(&bucket, "node-a", true, now + 1, 60_000).await);
        });
    }

    #[test]
    fn an_ingress_only_node_never_takes_the_waker_role() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = Bucket::open_dev(&dir.path().join("bucket.db")).unwrap();
            let now = crate::ownership_store::now_ms() as i64;
            // Free role: the ingress-only node is refused, the hosting node wins.
            assert!(!try_hold_waker(&bucket, "ingress", false, now, 60_000).await);
            assert!(try_hold_waker(&bucket, "host", true, now, 60_000).await);
            assert!(!try_hold_waker(&bucket, "ingress", false, now + 1, 60_000).await);
            assert!(try_hold_waker(&bucket, "host", true, now + 2, 60_000).await);
            // An expired role is still not its to take.
            assert!(!try_hold_waker(&bucket, "ingress", false, now + 120_000, 60_000).await);
            let held = while_holding_waker(&bucket, "ingress", false, 1_000, "test", async { 1 });
            assert_eq!(held.await, None);
        });
    }

    #[test]
    fn a_holder_that_became_ingress_only_releases_the_role() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = Bucket::open_dev(&dir.path().join("bucket.db")).unwrap();
            let now = crate::ownership_store::now_ms() as i64;
            assert!(try_hold_waker(&bucket, "node-a", true, now, 60_000).await);
            // Another node's role is left alone.
            release_waker(&bucket, "node-b").await;
            assert!(!try_hold_waker(&bucket, "node-b", true, now + 1, 60_000).await);
            release_waker(&bucket, "node-a").await;
            assert!(try_hold_waker(&bucket, "node-b", true, now + 2, 60_000).await);
        });
    }

    const MINUTE: i64 = 60_000;

    fn id(sequence: u64) -> celld_logic::wake::PublicationId {
        celld_logic::wake::PublicationId { epoch: 1, sequence }
    }

    /// A restarted node's persisted alarm sits in a future minute bucket. The
    /// scan must report that minute so the scanner wakes for it; before, it
    /// returned only the due set and the alarm waited out the 60 s tick.
    #[test]
    fn the_due_scan_reports_the_earliest_upcoming_minute() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = Bucket::open_dev(&dir.path().join("bucket.db")).unwrap();
            let now = 1_800_000_000_000 / MINUTE * MINUTE + 5_000;
            let past = now - 3 * MINUTE;
            let soon = now / MINUTE * MINUTE + 2 * MINUTE;
            let later = soon + 7 * MINUTE;
            for (due_ms, cell, seq) in [(past, "old", 1), (later, "far", 2), (soon, "near", 3)] {
                let key = celld_logic::wake::entry_key(due_ms, cell, id(seq));
                bucket.put(&key, bytes::Bytes::new()).await.unwrap();
            }
            let (due, upcoming) = due_scan(&bucket, now).await;
            assert_eq!(due, vec![("old".to_string(), past / MINUTE * MINUTE)]);
            assert_eq!(upcoming, Some(soon));

            let (due, upcoming) = due_scan(&bucket, later + 1).await;
            assert_eq!(due.len(), 3);
            assert_eq!(upcoming, None);
        });
    }

    #[test]
    fn the_scanner_sleeps_until_the_upcoming_minute_when_it_is_sooner_than_a_tick() {
        let now = 1_000_000;
        assert_eq!(scan_wait_ms(60_000, None, 0, now), 60_000);
        assert_eq!(scan_wait_ms(60_000, Some(now + 25_000), 0, now), 25_000);
        assert_eq!(scan_wait_ms(60_000, Some(now + 600_000), 0, now), 60_000);
        // A minute that already passed is due now, and never underflows.
        assert_eq!(scan_wait_ms(60_000, Some(now - 5), 0, now), 0);
        assert_eq!(scan_wait_ms(60_000, Some(i64::MIN), 0, now), 0);
    }

    /// A pass that took 70 s of a 60 s tick is followed at once, and one that
    /// took 20 s waits the other 40 s, not a whole tick after its end.
    #[test]
    fn a_slow_pass_does_not_wait_an_extra_tick() {
        let now = 1_000_000;
        assert_eq!(scan_wait_ms(60_000, None, 70_000, now), 0);
        assert_eq!(scan_wait_ms(60_000, None, 20_000, now), 40_000);
        assert_eq!(
            scan_wait_ms(60_000, Some(now + 30_000), 10_000, now),
            30_000
        );
        assert_eq!(
            scan_wait_ms(60_000, Some(now + 50_000), 20_000, now),
            40_000
        );
    }

    /// The wall clock stepping back (an NTP correction, a resumed VM) makes
    /// the upcoming minute look far away, but the wait stays within one tick.
    #[test]
    fn a_backward_clock_step_cannot_stretch_the_wait_past_a_tick() {
        let now = 1_000_000;
        let stepped_back = now - 3_600_000;
        assert_eq!(
            scan_wait_ms(60_000, Some(now + 30_000), 0, stepped_back),
            60_000
        );
        assert_eq!(scan_wait_ms(60_000, None, 15_000, stepped_back), 45_000);
        assert_eq!(scan_wait_ms(60_000, Some(now), 61_000, stepped_back), 0);
    }
}
