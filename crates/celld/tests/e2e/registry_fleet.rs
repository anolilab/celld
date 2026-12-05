//! `CELLD_BIRTH_REGISTRY=on` on a three-node fleet over one bucket.
//!
//! Needs a real S3-compatible bucket, like `lazy_birth_fleet`: without
//! `CELLD_STORE_CONTRACT_BUCKET` each test passes after saying it was skipped.

// The test supervises real node processes, outside the execution boundary the
// disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use serde_json::Value;

use super::harness::wait_until;
use super::lazy_birth_fleet::Fleet;

const TOKEN: &str = "lazy-birth-fleet-token";

const ON: &[(&str, &str)] = &[("CELLD_BIRTH_REGISTRY", "on")];
const SHADOW: &[(&str, &str)] = &[("CELLD_BIRTH_REGISTRY", "shadow")];

/// One counter of the registry's guard in node `node`'s `/state`, read through
/// the internal address the node's lease publishes.
async fn counter(fleet: &Fleet, node: usize, name: &str) -> Option<u64> {
    let lease = fleet.object(&format!("nodes/lazy-{node}.json")).await?;
    let addr = lease["addr"].as_str()?;
    let state: Value = fleet
        .client
        .get(format!("http://{addr}/state"))
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .send()
        .await
        .ok()?
        .json()
        .await
        .ok()?;
    state["registry"]["counters"][name].as_u64()
}

async fn spawn(fleet: &Fleet, node: usize, count: usize) -> Vec<String> {
    let spawned = fleet
        .get_json(node, &format!("/spawn?n={count}"))
        .await
        .expect("spawn agents");
    spawned["ids"]
        .as_array()
        .expect("ids")
        .iter()
        .map(|id| id.as_str().expect("an id").to_owned())
        .collect()
}

/// A shadow node advertises that it follows the writer rule but does not
/// enforce it, so an `on` node must not trust `New` while one is live: its
/// claims run the listing, and decide again once the shadow node is gone.
#[tokio::test]
async fn a_shadow_node_in_the_fleet_keeps_on_nodes_on_the_listing() {
    let Some(mut fleet) = Fleet::start_each("do-ids", &[ON, ON, SHADOW]).await else {
        return;
    };
    let body = async {
        for (node, enforced) in [(0, true), (1, true), (2, false)] {
            let lease = fleet
                .object(&format!("nodes/lazy-{node}.json"))
                .await
                .expect("a node lease");
            // The key is written only by a node that enforces.
            assert_eq!(
                lease["load"]["registry_enforced"]
                    .as_bool()
                    .unwrap_or(false),
                enforced,
                "node {node}: {lease}"
            );
        }
        // The fleet view that decides is sampled every few seconds.
        tokio::time::sleep(Duration::from_secs(12)).await;
        let decided = counter(&fleet, 0, "guard_decided").await.expect("counter");
        spawn(&fleet, 0, 40).await;
        assert_eq!(
            counter(&fleet, 0, "guard_decided").await,
            Some(decided),
            "an `on` node decided a claim beside a shadow node"
        );
        assert!(
            counter(&fleet, 0, "guard_fallbacks").await.unwrap() >= 40,
            "the claims did not run the listing"
        );
        for node in &fleet.nodes {
            let log = node.log();
            assert!(!log.contains("registry_mismatch"), "{log}");
            assert!(!log.contains("celld ownership record lost"), "{log}");
        }
        // Without the shadow node the gate opens and the registry decides.
        fleet.nodes[2].kill();
        wait_until(
            "the registry to decide claims again",
            Duration::from_secs(180),
            || async {
                spawn(&fleet, 0, 5).await;
                (counter(&fleet, 0, "guard_decided").await? > decided).then_some(())
            },
        )
        .await;
    };
    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body)).await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// Every node is killed at once with cells the registry may not cover yet, and
/// restarted. A recovery of a dead log uploads its rows without waiting for a
/// compactor, which is gone with the nodes: no upload is refused as uncovered,
/// and every agent answers with its last write.
#[tokio::test]
async fn a_whole_fleet_kill_under_on_recovers_without_waiting_for_the_registry() {
    let Some(mut fleet) = Fleet::start("do-ids", 3, ON).await else {
        return;
    };
    let body = async {
        // Agents claimed a moment before the kill: their registrations are
        // queued, not yet folded into a root.
        let ids = spawn(&fleet, 0, 30).await;
        fleet.restart_all(ON).await;
        for id in &ids {
            let n = wait_until("an agent to answer", Duration::from_secs(240), || async {
                fleet.get_json(0, &format!("/bump?id={id}")).await
            })
            .await;
            assert_eq!(n["n"], 2, "a write was lost");
        }
        for node in &fleet.nodes {
            let refused: Vec<String> = node
                .log()
                .lines()
                .filter(|line| line.contains("is not covered by the registry yet"))
                .take(3)
                .map(|line| line.chars().take(300).collect())
                .collect();
            assert!(
                refused.is_empty(),
                "a recovery upload waited for the registry: {refused:#?}"
            );
        }
    };
    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body)).await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
