// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Compatibility garbage collection for dead celld process generations.
//!
//! Wake entries and lazy ownership takeover provide serving correctness.
//! This adapter retires the historical `node-cells/` index debris and expired
//! node-session records left in fleet buckets shared with celld.

use crate::bucket::Bucket;
use anyhow::Context as _;
use futures_util::stream::{self, StreamExt as _};
use serde::Deserialize;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use tracing::{info, warn};

const MARKER_GC_CONCURRENCY: usize = 64;

#[derive(Deserialize, Serialize)]
struct NodeWire {
    node: String,
    expires_ms: u64,
    #[serde(default, rename = "ownership_index_generation")]
    generation: String,
    #[serde(default)]
    probe_public_key: String,
    /// The folded node log: this record IS
    /// the fleet log's root of truth, so retirement must respect its
    /// state and the tombstone must carry it through unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log: Option<serde_json::Value>,
    /// Every other lease field, preserved verbatim: a crash between the
    /// tombstone and the delete must never publish a record poorer than
    /// the one it fences.
    #[serde(flatten)]
    rest: serde_json::Map<String, serde_json::Value>,
}

impl NodeWire {
    /// The process generation, which a record written after part 2 of
    /// the `ownership_index_generation` retirement (see
    /// `ownership_store::NodeLeaseWire`) carries only as the probe key.
    fn generation(&self) -> &str {
        if self.generation.is_empty() {
            &self.probe_public_key
        } else {
            &self.generation
        }
    }
}

#[derive(Clone, Debug)]
struct DeadNode {
    node: String,
    generation: String,
}

#[derive(Default)]
struct IndexedOwnership {
    markers: Vec<String>,
}

#[derive(Default)]
struct MarkerGcSummary {
    markers: usize,
    retired: usize,
    failures: usize,
}

/// Process-local retry state for compatibility GC.
///
/// Durable marker deletions survive cancellation. `swept`, keyed by node AND
/// generation (a successor generation that expired between two passes is a
/// different dead node), avoids repeating a fleet-wide marker scan when only
/// conditional retirement of the node record remains, while `retries` bounds a persistently failing marker store.
#[derive(Default)]
pub struct DeadNodeGc {
    swept: BTreeSet<(String, String)>,
    retries: BTreeMap<String, (String, u32, u64)>,
}

impl DeadNodeGc {
    /// Run one pass while renewing the advisory fleet-waker role. No task is
    /// spawned: the caller's existing wake-loop future polls both work and
    /// renewal, and dropping a lost-role pass cancels remaining I/O.
    ///
    /// Returns the node sessions whose leases were live when the pass began,
    /// and only when this node held the role for the whole pass. The caller
    /// uses that as its election result: the fleet-wide wake probe that
    /// follows runs on the same tick, against the same leases, and only on
    /// the node that holds the role. `None` means either that another node
    /// holds the role or that this node lost it mid-pass; both mean "do not
    /// probe this tick".
    pub async fn run_elected_pass(
        &mut self,
        bucket: &Bucket,
        node: &str,
        hosts_cells: bool,
        tick_ms: u64,
    ) -> Option<BTreeSet<String>> {
        crate::wake::while_holding_waker(
            bucket,
            node,
            hosts_cells,
            tick_ms,
            "dead-node GC",
            self.run_pass(bucket, tick_ms),
        )
        .await
    }

    /// One GC pass. Returns the live node sessions the pass observed.
    async fn run_pass(&mut self, bucket: &Bucket, tick_ms: u64) -> BTreeSet<String> {
        let observed_ms = crate::ownership_store::now_ms();
        let NodeScan { dead, live } = scan_nodes(bucket, observed_ms).await;
        let dead_names: BTreeSet<&str> = dead.iter().map(|record| record.node.as_str()).collect();
        let dead_generations: BTreeSet<(&str, &str)> = dead
            .iter()
            .map(|record| (record.node.as_str(), record.generation.as_str()))
            .collect();
        self.swept.retain(|(node, generation)| {
            dead_generations.contains(&(node.as_str(), generation.as_str()))
        });
        self.retries
            .retain(|node, _| dead_names.contains(node.as_str()));

        let retry_now = crate::asyncrt::mono_ms();
        let indexed: BTreeMap<String, String> = dead
            .iter()
            .filter(|record| {
                !self
                    .swept
                    .contains(&(record.node.clone(), record.generation.clone()))
                    && self
                        .retries
                        .get(&record.node)
                        .is_none_or(|(generation, _, retry_at)| {
                            generation != &record.generation || *retry_at <= retry_now
                        })
                    && !record.generation.is_empty()
            })
            .map(|record| (record.node.clone(), record.generation.clone()))
            .collect();

        let indexed = if indexed.is_empty() {
            Some(BTreeMap::new())
        } else {
            match cells_indexed_by_nodes(bucket, &indexed).await {
                Ok(indexed) => Some(indexed),
                Err(error) => {
                    warn!(%error, nodes = indexed.len(), "dead-node marker scan failed");
                    None
                }
            }
        };
        let mut summaries = match indexed {
            Some(indexed) => gc_markers(bucket, indexed).await,
            None => BTreeMap::new(),
        };

        for record in dead {
            let node = record.node;
            let generation = record.generation;
            if !self.swept.contains(&(node.clone(), generation.clone())) {
                let (markers, retired, failures, complete) = if generation.is_empty() {
                    (0, 0, 0, true)
                } else {
                    let Some(summary) = summaries.remove(&node) else {
                        continue;
                    };
                    (
                        summary.markers,
                        summary.retired,
                        summary.failures,
                        summary.failures == 0,
                    )
                };
                info!(
                    event = "dead_node_reconciliation",
                    %node,
                    markers,
                    retired,
                    failures,
                    complete,
                    "dead-node marker GC complete"
                );
                if !complete {
                    let failure_count = self
                        .retries
                        .get(&node)
                        .filter(|(retry_generation, _, _)| retry_generation == &generation)
                        .map_or(1, |(_, count, _)| count.saturating_add(1));
                    let retry_ms = celld_logic::dead_node_reconciliation::retry_delay_ms(
                        tick_ms,
                        failure_count,
                    );
                    self.retries.insert(
                        node,
                        (
                            generation,
                            failure_count,
                            crate::asyncrt::mono_ms().saturating_add(retry_ms),
                        ),
                    );
                    continue;
                }
                self.retries.remove(&node);
                self.swept.insert((node.clone(), generation.clone()));
            }
            match retire_dead_node(bucket, &node, observed_ms).await {
                Ok(true) => {
                    self.swept.remove(&(node.clone(), generation.clone()));
                }
                Ok(false) => {}
                Err(error) => warn!(%node, %error, "dead-node lease retirement failed"),
            }
        }
        live
    }
}

/// The node sessions with a live lease, for a caller that has no GC pass to
/// take them from (the boot-time wake scan).
pub async fn live_nodes(bucket: &Bucket, now_ms: u64) -> BTreeSet<String> {
    scan_nodes(bucket, now_ms).await.live
}

/// The fleet's node records, split by lease state at one instant.
struct NodeScan {
    dead: Vec<DeadNode>,
    /// Sessions whose record matches its key and whose lease has not
    /// expired. A record that fails to read is in neither set, so an owner
    /// named by such a record counts as not live and the wake probe hints
    /// its cells; the core's own lease read then decides.
    live: BTreeSet<String>,
}

async fn scan_nodes(bucket: &Bucket, now_ms: u64) -> NodeScan {
    let mut dead = Vec::new();
    let mut live = BTreeSet::new();
    let objects = match bucket.list("nodes/").await {
        Ok(objects) => objects,
        Err(error) => {
            warn!(%error, "dead-node scan list failed");
            return NodeScan { dead, live };
        }
    };
    for object in objects {
        let key = object.location.as_ref();
        let Some(node) = key
            .strip_prefix("nodes/")
            .and_then(|value| value.strip_suffix(".json"))
        else {
            continue;
        };
        match read_node(bucket, key).await {
            Ok(Some((record, _)))
                if celld_logic::dead_node_reconciliation::node_record_is_dead(
                    node,
                    &record.node,
                    record.expires_ms,
                    now_ms,
                ) =>
            {
                dead.push(DeadNode {
                    node: node.to_string(),
                    generation: record.generation().to_string(),
                });
            }
            Ok(Some((record, _))) if record.node == node => {
                live.insert(node.to_string());
            }
            Ok(_) => {}
            Err(error) => warn!(%node, %error, "dead-node scan read failed"),
        }
    }
    NodeScan { dead, live }
}

async fn cells_indexed_by_nodes(
    bucket: &Bucket,
    nodes: &BTreeMap<String, String>,
) -> anyhow::Result<BTreeMap<String, IndexedOwnership>> {
    let mut indexed: BTreeMap<String, IndexedOwnership> = nodes
        .keys()
        .cloned()
        .map(|node| (node, IndexedOwnership::default()))
        .collect();
    for object in bucket.list("node-cells/").await? {
        let key = object.location.as_ref();
        let Some((node, _)) = celld_logic::dead_node_reconciliation::parse_marker_key(key) else {
            continue;
        };
        if let Some(entry) = indexed.get_mut(node) {
            entry.markers.push(key.to_string());
        }
    }
    Ok(indexed)
}

async fn gc_markers(
    bucket: &Bucket,
    indexed: BTreeMap<String, IndexedOwnership>,
) -> BTreeMap<String, MarkerGcSummary> {
    let mut summaries = BTreeMap::new();
    let mut work = Vec::new();
    for (node, indexed) in indexed {
        summaries
            .entry(node.clone())
            .or_insert_with(|| MarkerGcSummary {
                markers: indexed.markers.len(),
                ..MarkerGcSummary::default()
            });
        for marker in indexed.markers {
            work.push((node.clone(), marker));
        }
    }
    let mut results = stream::iter(work)
        .map(|(node, marker)| async move {
            let result = bucket.delete(&marker).await;
            (node, result)
        })
        .buffer_unordered(MARKER_GC_CONCURRENCY);
    while let Some((node, result)) = results.next().await {
        let summary = summaries.get_mut(&node).expect("work has a summary");
        match result {
            Ok(_) => summary.retired += 1,
            Err(error) => {
                if summary.failures == 0 {
                    warn!(%node, %error, "dead-node marker delete failed");
                }
                summary.failures += 1;
            }
        }
    }
    summaries
}

async fn retire_dead_node(bucket: &Bucket, node: &str, now_ms: u64) -> anyhow::Result<bool> {
    let key = format!("nodes/{node}.json");
    let Some((record, etag)) = read_node(bucket, &key).await? else {
        return Ok(true);
    };
    if !celld_logic::dead_node_reconciliation::node_record_is_dead(
        node,
        &record.node,
        record.expires_ms,
        now_ms,
    ) {
        return Ok(false);
    }
    // A lease that lapsed for a moment is not a retired node: the published
    // address stays, and so does the record, until the lease has been dead
    // past the grace recovery itself gives a member.
    let ttl_ms = crate::env_vars::positive_or("CELLD_TTL_MS", 10_000).unwrap_or(10_000);
    if now_ms
        <= record
            .expires_ms
            .saturating_add(crate::node_log::member_loss_grace_ms(ttl_ms))
    {
        return Ok(false);
    }
    // A folded record is never deleted. Two reasons compose. An unsealed log
    // is the fleet's only pointer to an unrecovered tail, so the record must outlive
    // recovery — the dead-leader sweep seals it, and a later pass
    // retires it here. And object_store has no conditional delete, so
    // an unconditional delete can land arbitrarily late — after the
    // node's successor generation reinstalled the key and activated its
    // log — and erase an acked tail. So a dead folded record's terminal
    // state is the tombstone: still dead, still sealed, expiry zero.
    // Node keys are stable across restarts, so retained tombstones
    // number the decommissioned nodes, not the restarts, and the
    // dead-leader sweep can always find a sealed session to GC its
    // bundles. `Ok(false)` keeps the marker latch held: the record
    // remains listed, and only true deletion clears the latch.
    if let Some(log) = record.log.as_ref() {
        if log.get("state").and_then(|state| state.as_str()) != Some("sealed") {
            return Ok(false);
        }
        if record.expires_ms == 0 {
            return Ok(false);
        }
        // The address goes first: once the lease is tombstoned no later pass
        // looks at this node again, so a failure here is retried by leaving
        // the lease as it is.
        retire_boot_address(bucket, node, &format!("{node}/{}", record.generation())).await?;
        let tombstone = serde_json::to_vec(&NodeWire {
            expires_ms: 0,
            ..record
        })?;
        bucket.put_cas(&key, tombstone, Some(&etag)).await?;
        return Ok(false);
    }
    // A record with no log is deleted outright, and a session whose lease is
    // missing is judged by what it left under `log/<node>/`. Leftovers of
    // earlier generations are declared (never deleted: nothing here proves
    // they were recovered) so the retired lease does not turn them into a
    // silent seal; the record parks while its own generation holds objects.
    if !crate::node_log::settle_leftover_generations(bucket, node, record.generation(), &etag)
        .await?
    {
        return Ok(false);
    }
    // No conditional delete in object_store: fence with a CAS tombstone
    // (`expires_ms: 0`, still a dead record), then delete. A crash between
    // the two leaves a record that still reads as dead and retires on the
    // next pass.
    retire_boot_address(bucket, node, &format!("{node}/{}", record.generation())).await?;
    let tombstone = serde_json::to_vec(&NodeWire {
        expires_ms: 0,
        ..record
    })?;
    match bucket.put_cas(&key, tombstone, Some(&etag)).await? {
        Some(_) => {
            bucket.delete(&key).await?;
            Ok(true)
        }
        None => Ok(false),
    }
}

/// A retired node's published boot address goes with its lease, before it. An
/// error keeps the lease, so the next pass retries both.
async fn retire_boot_address(bucket: &Bucket, node: &str, session: &str) -> anyhow::Result<()> {
    crate::node_log::retire_boot_addr(bucket, node, session)
        .await
        .map(|_| ())
        .with_context(|| format!("retire the boot address of {node}"))
}

async fn read_node(bucket: &Bucket, key: &str) -> anyhow::Result<Option<(NodeWire, String)>> {
    let Some((bytes, etag)) = bucket.get(key).await? else {
        return Ok(None);
    };
    let record = serde_json::from_slice(&bytes)
        .with_context(|| format!("decode {}://{}/{key}", bucket.scheme(), bucket.name))?;
    Ok(Some((record, etag)))
}

#[cfg(test)]
mod boot_address_retirement_tests {
    use super::*;

    fn lease(expires_ms: u64, generation: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "node": "dead",
            "expires_ms": expires_ms,
            "ownership_index_generation": generation,
        }))
        .unwrap()
    }

    fn published(session: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "node": "dead",
            "session": session,
            "boot_at_ms": 1,
            "addr": "127.0.0.1:1",
        }))
        .unwrap()
    }

    async fn address_is_live(bucket: &Bucket) -> bool {
        let (bytes, _) = bucket.get("log/dead.addr.json").await.unwrap().unwrap();
        !String::from_utf8_lossy(&bytes).contains("\"retired\":true")
    }

    // The address of the retired lease's own boot is retired with the lease,
    // before the lease record goes; a successor's address stays.
    #[test]
    fn a_dead_nodes_own_address_is_retired_with_its_lease() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let bucket = crate::dev::open_local_bucket(&dir.path().join("store.db")).unwrap();
            bucket.put("nodes/dead.json", lease(1, "g1")).await.unwrap();
            bucket
                .put("log/dead.addr.json", published("dead/g1"))
                .await
                .unwrap();
            // A lease that lapsed a moment ago is not retired.
            assert!(!retire_dead_node(&bucket, "dead", 10_000).await.unwrap());
            assert!(address_is_live(&bucket).await);
            assert!(bucket.get("nodes/dead.json").await.unwrap().is_some());
            assert!(retire_dead_node(&bucket, "dead", 1_000_000).await.unwrap());
            assert!(!address_is_live(&bucket).await);
            assert!(bucket.get("nodes/dead.json").await.unwrap().is_none());

            // A successor that published inside the old lease term keeps its
            // address.
            bucket.put("nodes/dead.json", lease(1, "g1")).await.unwrap();
            bucket
                .put("log/dead.addr.json", published("dead/g2"))
                .await
                .unwrap();
            assert!(retire_dead_node(&bucket, "dead", 1_000_000).await.unwrap());
            assert!(address_is_live(&bucket).await);
        });
    }

    // A record with no log parks while its own generation holds objects, but
    // an earlier generation's leftovers do not pin it: they are declared and
    // kept, and the record retires, so a dead node does not stay listed.
    #[test]
    fn leftovers_of_an_earlier_generation_do_not_pin_a_logless_lease() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let bucket = crate::dev::open_local_bucket(&dir.path().join("store.db")).unwrap();
            bucket.put("nodes/dead.json", lease(1, "g3")).await.unwrap();
            bucket
                .put("log/dead/g3/bundle/e1-1.ltxb", vec![7u8; 8])
                .await
                .unwrap();
            assert!(!retire_dead_node(&bucket, "dead", 1_000_000).await.unwrap());
            assert!(bucket.get("nodes/dead.json").await.unwrap().is_some());
            bucket.delete("log/dead/g3/bundle/e1-1.ltxb").await.unwrap();

            bucket
                .put("log/dead/g2/bundle/e1-1.ltxb", vec![7u8; 8])
                .await
                .unwrap();
            let mut gc = DeadNodeGc::default();
            gc.run_pass(&bucket, 1_000_000).await;
            gc.run_pass(&bucket, 1_000_000).await;
            assert!(bucket.get("nodes/dead.json").await.unwrap().is_none());
            // Never deleted without proof, and the loss is on record.
            assert!(bucket
                .get("log/dead/g2/bundle/e1-1.ltxb")
                .await
                .unwrap()
                .is_some());
            assert!(bucket.get("log/dead/g2.loss.json").await.unwrap().is_some());
        });
    }

    // The marker sweep a pass remembers belongs to one generation of a node:
    // a successor generation that expired before the next pass is swept again.
    #[test]
    fn a_successor_generation_that_expired_between_passes_is_swept_again() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::TempDir::new().unwrap();
            let bucket = crate::dev::open_local_bucket(&dir.path().join("store.db")).unwrap();
            let now = crate::ownership_store::now_ms();
            // Expired a moment ago: inside the grace, so the record stays.
            bucket
                .put("nodes/dead.json", lease(now - 1_000, "g1"))
                .await
                .unwrap();
            let mut gc = DeadNodeGc::default();
            gc.run_pass(&bucket, 1_000).await;
            let g1 = ("dead".to_string(), "g1".to_string());
            let g2 = ("dead".to_string(), "g2".to_string());
            assert!(gc.swept.contains(&g1));
            // The node restarted and its next generation expired before the
            // following pass saw it live.
            bucket
                .put("nodes/dead.json", lease(now - 500, "g2"))
                .await
                .unwrap();
            gc.run_pass(&bucket, 1_000).await;
            assert!(
                !gc.swept.contains(&g1),
                "the old generation's sweep is gone"
            );
            assert!(gc.swept.contains(&g2), "the new generation was swept");
        });
    }
}
