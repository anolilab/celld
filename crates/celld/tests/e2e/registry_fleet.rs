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
use super::lazy_birth_fleet::{support, Fleet};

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

/// New cells with names. A minted id skips the registry and the listing whenever
/// every live lease writes the claim marker (a shadow node does), so the claims
/// whose answer depends on the registry's gate are the ones of named cells.
async fn named(fleet: &Fleet, node: usize, count: usize) {
    for _ in 0..count {
        let name = format!("named-{}", rand_name());
        fleet
            .get_json(node, &format!("/inside?name={name}"))
            .await
            .expect("a new named cell");
    }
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
        named(&fleet, 0, 40).await;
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
                named(&fleet, 0, 5).await;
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

// ---- the requests of a new cell, by mode and by kind of id ----

/// One counter of the registry's guard summed over the nodes of the fleet.
async fn guard_total(fleet: &Fleet, name: &str) -> u64 {
    let mut total = 0;
    for node in 0..fleet.nodes.len() {
        total += counter(fleet, node, name).await.unwrap_or(0);
    }
    total
}

/// The requests of the claims on the keys of the cells in a window, by kind:
/// `(GET, LIST of the cell's prefix, PUT of the record, PUT of the marker, class A,
/// class B)`.
fn cell_requests(load: &support::Tally) -> (u64, u64, u64, u64, u64, u64) {
    let on = |kind: &str, needle: &str| -> u64 {
        load.iter()
            .filter(|((k, shape, part), _)| {
                *part == support::Part::Agent && k == kind && shape.contains(needle)
            })
            .map(|(_, n)| n)
            .sum()
    };
    // The registry's seed lists `cells/` by delimiter once, which is not a claim's.
    let class = |wanted: support::Class| -> u64 {
        load.iter()
            .filter(|((kind, shape, part), _)| {
                *part == support::Part::Agent
                    && support::class_of(kind) == wanted
                    && (kind != "LIST" || shape.contains("/ltx/"))
            })
            .map(|(_, n)| n)
            .sum()
    };
    (
        on("GET", "/own.json"),
        on("LIST", "/ltx/"),
        on("PUT", "/own.json"),
        on("PUT", "/claim.json"),
        class(support::Class::A),
        class(support::Class::B),
    )
}

/// What a new cell costs on the keys of the cell, for a named id and for a minted
/// one, with the registry in `mode`, after the registry's gate is open (an `on`
/// node asks it only while every live node enforces). The table is printed for the
/// report; the figures that decide are asserted.
///
/// | mode | id | GET | LIST | PUT record | PUT marker | A | B |
/// | --- | --- | --: | --: | --: | --: | --: | --: |
/// | off, shadow | named | 1 | 1 | 1 | 1 | 3 | 1 |
/// | off, shadow | minted | 0 | 0 | 1 | 1 | 2 | 0 |
/// | on | named | 1 | 0 (1 in 256) | 1 | 1 | 2 | 1 |
/// | on | minted | 0 | 0 | 1 | 1 | 2 | 0 |
async fn new_cell_cost(mode: &'static str) {
    let env: &[(&str, &str)] = match mode {
        "on" => ON,
        "shadow" => SHADOW,
        _ => &[("CELLD_BIRTH_REGISTRY", "off")],
    };
    let Some(mut fleet) = Fleet::start_counted("do-ids", 2, env).await else {
        return;
    };
    let body = async {
        // Wait for an ensemble and for the fleet sample that opens the gates: the
        // claim marker's (a minted id skips its reads) and, in `on`, the registry's.
        wait_until("a decided claim", Duration::from_secs(180), || async {
            let name = format!("warm-{}", rand_name());
            fleet.get_json(0, &format!("/inside?name={name}")).await?;
            fleet.get_json(0, "/spawn?n=1").await?;
            let skipped = {
                let mut total = 0;
                for node in &fleet.nodes {
                    let state = node.state(&fleet.client).await;
                    total += state["storage_counters"]["claim_marker"]["skipped_reads"]
                        .as_u64()
                        .unwrap_or(0);
                }
                total
            };
            let decided = guard_total(&fleet, "guard_decided").await;
            (skipped > 0 && (mode != "on" || decided > 0)).then_some(())
        })
        .await;
        wait_until("an ensemble", Duration::from_secs(90), || async {
            let lease = fleet.object("nodes/lazy-0.json").await?;
            (lease["log"]["state"] == "open" && !lease["log"]["ensemble"].as_array()?.is_empty())
                .then_some(())
        })
        .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let proxy = fleet.proxy.as_ref().expect("a counted fleet");
        let n = 20u64;
        for kind in ["named", "minted"] {
            let decided = guard_total(&fleet, "guard_decided").await;
            let before = proxy.take();
            if kind == "named" {
                for index in 0..n {
                    let name = format!("cost-{}-{index}", rand_name());
                    fleet
                        .get_json(0, &format!("/inside?name={name}"))
                        .await
                        .expect("a new named cell");
                }
            } else {
                fleet
                    .get_json(0, &format!("/spawn?n={n}"))
                    .await
                    .expect("minted");
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
            let load = support::diff(&proxy.take(), &before).expect("diff");
            let (get, list, record, marker, a, b) = cell_requests(&load);
            let decided = guard_total(&fleet, "guard_decided").await - decided;
            // Everything the window held, the shared keys included (leases, the
            // registry's own objects and listings): reported, not asserted.
            let all = |wanted: support::Class| -> u64 {
                load.iter()
                    .filter(|((kind, _, _), _)| support::class_of(kind) == wanted)
                    .map(|(_, count)| count)
                    .sum()
            };
            let (all_a, all_b) = (all(support::Class::A), all(support::Class::B));
            eprintln!(
                "TABLE mode={mode} id={kind} cells={n}: GET {get} LIST {list} PUT record {record} \
                 PUT marker {marker} | class A {a} B {b} on the keys of the cells | \
                 per cell A {:.2} B {:.2} | claims decided by the registry {decided} | \
                 all-in in the window A {all_a} B {all_b}",
                a as f64 / n as f64,
                b as f64 / n as f64,
            );
            assert_eq!(record, n, "{mode} {kind}: one record for each cell");
            assert_eq!(marker, n, "{mode} {kind}: one marker for each cell");
            // A read of `own.json` outside a claim exists (the ownership read after a
            // bucket proof, while the ensemble is degraded under load), so "no read"
            // is "no read for each cell": at most a few, where a read for each claim
            // would be `n`. The listing of a cell's prefix is the claim's alone.
            let few = n / 5;
            match (mode, kind) {
                ("on", "named") => {
                    assert!(
                        (n..=n + few).contains(&get),
                        "on, named: the read of the record stays: {get}"
                    );
                    assert!(
                        list <= 1,
                        "on, named: the registry decides, one in 256 lists"
                    );
                    assert!(decided >= n - 1, "on, named: decided by the registry");
                }
                (_, "named") => {
                    assert!(
                        (n..=n + few).contains(&get),
                        "{mode}, named: the read of the record: {get}"
                    );
                    assert_eq!(list, n, "{mode}, named: the listing");
                }
                ("on", _) => {
                    assert!(get <= few, "on, minted: no read for each cell: {get}");
                    assert_eq!(list, 0, "on, minted: no listing");
                    assert_eq!(decided, 0, "on, minted: the registry is not asked");
                }
                _ => {
                    assert!(get <= few, "{mode}, minted: no read for each cell: {get}");
                    assert_eq!(list, 0, "{mode}, minted: no listing");
                }
            }
        }
    };
    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body)).await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A name that no other run of the test used.
fn rand_name() -> String {
    format!(
        "{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    )
}

#[tokio::test]
async fn a_new_cell_costs_the_same_with_the_registry_off() {
    new_cell_cost("off").await;
}

#[tokio::test]
async fn a_new_cell_costs_the_same_with_the_registry_in_shadow() {
    new_cell_cost("shadow").await;
}

#[tokio::test]
async fn a_new_cell_skips_the_listing_with_the_registry_on() {
    new_cell_cost("on").await;
}

// ---- `on` and the claim marker ----

/// The registry has not seen the cell, so it says new, and the claim writes its
/// record; the marker of another claim is there already, so the marker write
/// refuses the cell, as the listing would have. The cell is held and does not
/// serve; it counts as decided by the registry, with no listing.
#[tokio::test]
async fn a_cell_the_registry_calls_new_is_refused_by_a_marker_of_another_claim() {
    let Some(mut fleet) = Fleet::start("do-ids", 2, ON).await else {
        return;
    };
    let body = async {
        wait_until("a decided claim", Duration::from_secs(180), || async {
            fleet.get_json(0, "/inside?name=warm").await?;
            fleet
                .get_json(1, &format!("/inside?name=warm-{}", rand_name()))
                .await?;
            (guard_total(&fleet, "guard_decided").await > 0).then_some(())
        })
        .await;
        // An id that nobody claimed, whose marker is another claim's: minted on node
        // 0, claimed on node 1, which did not draw it.
        let minted = fleet.get_json(0, "/mint").await.expect("mint");
        let id = minted["ids"][0].as_str().expect("an id").to_owned();
        fleet
            .bucket
            .put(
                &format!("cells/Cell:{id}/ltx/claim.json"),
                br#"{"v":1,"nonce":"another","node":"x","epoch":1}"#.to_vec(),
            )
            .await
            .unwrap();
        let decided = guard_total(&fleet, "guard_decided").await;
        let lists = guard_total(&fleet, "guard_audits").await;
        let answer = fleet.get_json(1, &format!("/bump?id={id}")).await;
        assert!(answer.is_none(), "the cell served: {answer:?}");
        assert!(
            guard_total(&fleet, "guard_decided").await > decided,
            "the registry did not decide the claim"
        );
        assert_eq!(
            guard_total(&fleet, "guard_audits").await,
            lists,
            "an audit ran"
        );
        let log = fleet.nodes[1].log();
        assert!(
            log.contains("the claim marker of") && log.contains("holds another claim"),
            "the marker did not refuse the cell: {log}"
        );
        // It stays refused after the hold, by the same marker.
        tokio::time::sleep(Duration::from_secs(12)).await;
        assert!(fleet.get_json(1, &format!("/bump?id={id}")).await.is_none());
    };
    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body)).await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// With `on`, an id that this node drew moments ago does not ask the registry, and
/// does not list: its create-only writes are the check.
#[tokio::test]
async fn a_minted_id_asks_neither_the_registry_nor_the_listing_under_on() {
    let Some(mut fleet) = Fleet::start("do-ids", 2, ON).await else {
        return;
    };
    let body = async {
        wait_until(
            "the claim gate to open",
            Duration::from_secs(180),
            || async {
                // A minted id never asks the registry once the gate is open; a named
                // one shows that the registry decides.
                fleet.get_json(0, "/spawn?n=1").await?;
                fleet
                    .get_json(0, &format!("/inside?name=gate-{}", rand_name()))
                    .await?;
                let state = fleet.nodes[0].state(&fleet.client).await;
                (state["storage_counters"]["claim_marker"]["skipped_reads"]
                    .as_u64()
                    .unwrap_or(0)
                    > 0
                    && guard_total(&fleet, "guard_decided").await > 0)
                    .then_some(())
            },
        )
        .await;
        let decided = guard_total(&fleet, "guard_decided").await;
        let fallbacks = guard_total(&fleet, "guard_fallbacks").await;
        let audits = guard_total(&fleet, "guard_audits").await;
        spawn(&fleet, 0, 30).await;
        assert_eq!(guard_total(&fleet, "guard_decided").await, decided);
        assert_eq!(guard_total(&fleet, "guard_fallbacks").await, fallbacks);
        assert_eq!(guard_total(&fleet, "guard_audits").await, audits);
    };
    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body)).await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
