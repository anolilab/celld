//! Runs of the ownership model, which holds the claim marker: the design must
//! hold every invariant, with no expected violation, and each mutant that
//! removes one rule of it must break the invariant the rule is for.
//!
//! The pass runs use a small configuration that fits a debug-build CI job.
//! `CELLD_EXPLORE=large cargo test -p celld-logic --lib explore_large -- --ignored
//! --nocapture` runs larger ones, and each of them prints its state count, its
//! depth, the bound it hit and its run time.

use crate::explorer::{explore, Limits, Report};
use crate::ownership_model::*;

fn limits(stop_at_first: bool) -> Limits {
    Limits {
        max_states: 400_000,
        max_depth: 400,
        stop_at_first,
        expected: &[],
    }
}

fn config(requests: u8, writes: u8) -> ModelConfig {
    ModelConfig {
        requests,
        writes,
        ..ModelConfig::small()
    }
}

fn run(name: &str, cfg: ModelConfig, stop_at_first: bool) -> Report {
    let nodes = cfg.nodes;
    let line = format!(
        "{name} [{nodes} nodes, 1 cell, {} requests, {} writes, {} crashes, {} ambiguous, {} losses, {} drains, {} evicts, {:?}, {:?}]",
        cfg.requests, cfg.writes, cfg.crashes, cfg.ambiguous, cfg.losses, cfg.drains, cfg.evicts, cfg.durability, cfg.token
    );
    let report = explore(&Ownership::new(cfg), limits(stop_at_first));
    eprintln!("{line}\n  {}", report.summary("result"));
    report
}

/// The pass runs: the design must hold every invariant.
fn pass_configs() -> Vec<(&'static str, ModelConfig)> {
    vec![
        (
            "mixed proofs, one crash, one lease expiry",
            ModelConfig {
                ambiguous: 0,
                evicts: 1,
                ..config(2, 1)
            },
        ),
        (
            "fleet proofs, ambiguous claims",
            ModelConfig {
                durability: Durability::Fleet,
                crashes: 0,
                evicts: 0,
                ..config(2, 1)
            },
        ),
        (
            "drain of the owner, mixed proofs",
            ModelConfig {
                drains: 1,
                crashes: 0,
                evicts: 0,
                ambiguous: 0,
                ..config(2, 1)
            },
        ),
        (
            "preserved restart of the owner, mixed proofs",
            ModelConfig {
                preserved: 1,
                crashes: 0,
                evicts: 0,
                ambiguous: 0,
                ..config(2, 1)
            },
        ),
        (
            "body-hash tokens, ambiguous claims",
            ModelConfig {
                token: TokenKind::BodyHash,
                crashes: 0,
                evicts: 0,
                durability: Durability::Fleet,
                ..config(2, 1)
            },
        ),
        (
            "bucket proofs, ambiguous claims",
            ModelConfig {
                durability: Durability::Bucket,
                crashes: 0,
                evicts: 0,
                ..config(2, 1)
            },
        ),
        (
            "a runtime start fails, mixed proofs",
            ModelConfig {
                start_failures: 1,
                crashes: 0,
                ambiguous: 0,
                ..config(2, 1)
            },
        ),
        (
            "a lost record, bucket proofs",
            ModelConfig {
                durability: Durability::Bucket,
                losses: 1,
                crashes: 0,
                ambiguous: 0,
                evicts: 0,
                ..config(2, 1)
            },
        ),
        (
            "a lost record, an eviction, a preserved restart",
            ModelConfig {
                durability: Durability::Bucket,
                losses: 1,
                crashes: 0,
                ambiguous: 0,
                evicts: 1,
                preserved: 1,
                ..config(2, 1)
            },
        ),
        (
            "a node of an older binary, a preserved restart, a drain, a lost record",
            ModelConfig {
                legacy: Some(0),
                durability: Durability::Bucket,
                losses: 1,
                crashes: 0,
                ambiguous: 0,
                evicts: 0,
                drains: 1,
                preserved: 1,
                ..config(2, 0)
            },
        ),
        (
            "a capture is refused, bucket proofs",
            ModelConfig {
                refusals: 1,
                durability: Durability::Bucket,
                crashes: 0,
                ambiguous: 0,
                evicts: 1,
                ..config(2, 2)
            },
        ),
        (
            "a capture is refused inside an eviction's stop, bucket proofs",
            ModelConfig {
                refusals: 1,
                refuse_in_stop: true,
                durability: Durability::Bucket,
                crashes: 0,
                ambiguous: 0,
                evicts: 1,
                ..config(2, 2)
            },
        ),
        (
            "a capture is refused inside an eviction's stop and reported late, bucket proofs",
            ModelConfig {
                refusals: 1,
                refuse_in_stop: true,
                report_late: true,
                durability: Durability::Bucket,
                crashes: 0,
                ambiguous: 0,
                evicts: 1,
                ..config(2, 2)
            },
        ),
        (
            "the frame of a row is damaged, mixed proofs",
            ModelConfig {
                damages: 1,
                durability: Durability::Mixed,
                crashes: 0,
                ambiguous: 0,
                evicts: 1,
                ..config(2, 2)
            },
        ),
        (
            "the drain reaches its deadline, fleet proofs, the stop uploads",
            ModelConfig {
                deadline: true,
                upload_at_stop: true,
                durability: Durability::Fleet,
                drains: 1,
                crashes: 1,
                ambiguous: 0,
                evicts: 0,
                ..config(2, 2)
            },
        ),
        (
            "a runtime start fails, a lost record, bucket proofs",
            ModelConfig {
                start_failures: 1,
                durability: Durability::Bucket,
                losses: 1,
                crashes: 0,
                ambiguous: 0,
                ..config(2, 1)
            },
        ),
    ]
}

/// Events the adversary must reach across the pass runs. A pass over a model
/// that never reaches them proves nothing.
const REQUIRED_LABELS: &[&str] = &[
    "acknowledged",
    "ambiguous_after_apply",
    "bucket_proof",
    "fleet_proof",
    "late_landing",
    "log_recovered",
    "marker_backfilled",
    "marker_finished",
    "marker_refused",
    "marker_written",
    "preserved_restart",
    "record_loss_refused",
    "record_lost",
    "refused",
    "released",
    "restart",
    "resumed",
    "capture_refused",
    "capture_refused_in_stop",
    "row_damaged",
    "proof_unread",
    "drain_deadline",
    "stop_after_deadline",
    "proof_refused",
    "start_failed",
    "takeover_applied",
    "verify_refused",
];

#[test]
fn baseline_holds_every_invariant() {
    let mut reached = std::collections::BTreeSet::new();
    for (name, cfg) in pass_configs() {
        let report = run(name, cfg, false);
        report.print_labels();
        report.print_violations();
        assert!(report.passed(), "{name}");
        assert!(report.complete(), "{name} hit a bound");
        reached.extend(report.labels.keys().copied());
    }
    let missing: Vec<_> = REQUIRED_LABELS
        .iter()
        .filter(|label| !reached.contains(*label))
        .collect();
    assert!(
        missing.is_empty(),
        "the pass runs never reached {missing:?}"
    );
}

/// The larger runs: `CELLD_EXPLORE=large cargo test -p celld-logic --lib
/// explore_large -- --ignored --nocapture`.
#[test]
#[ignore = "large configuration; set CELLD_EXPLORE=large and run with --ignored"]
fn explore_large() {
    if std::env::var("CELLD_EXPLORE").as_deref() != Ok("large") {
        return;
    }
    let bigger = [
        (
            "a lost record, ambiguous claims, fleet proofs",
            ModelConfig {
                durability: Durability::Fleet,
                losses: 1,
                crashes: 0,
                ambiguous: 1,
                evicts: 0,
                ..config(2, 1)
            },
        ),
        (
            "a lost record, a crash, a lease expiry",
            ModelConfig {
                durability: Durability::Bucket,
                losses: 1,
                crashes: 1,
                ambiguous: 0,
                evicts: 0,
                ..config(3, 0)
            },
        ),
        (
            "three requests, ambiguous claims, one crash",
            ModelConfig {
                ambiguous: 1,
                ..config(3, 1)
            },
        ),
        (
            "two writes, an eviction, a drain",
            ModelConfig {
                writes: 2,
                drains: 1,
                crashes: 0,
                ..config(2, 2)
            },
        ),
        (
            "three nodes",
            ModelConfig {
                nodes: 3,
                crashes: 0,
                ambiguous: 0,
                evicts: 0,
                ..config(3, 1)
            },
        ),
        (
            "three nodes, a lost record",
            ModelConfig {
                nodes: 3,
                crashes: 0,
                ambiguous: 0,
                evicts: 0,
                losses: 1,
                durability: Durability::Bucket,
                ..config(3, 0)
            },
        ),
    ];
    for (name, cfg) in bigger {
        let report = explore(
            &Ownership::new(cfg.clone()),
            Limits {
                max_states: 3_000_000,
                max_depth: 400,
                stop_at_first: false,
                expected: &[],
            },
        );
        eprintln!(
            "{name} [{} nodes, 1 cell, {} requests, {} writes, {} crashes, {} ambiguous, {} drains, {} evicts]\n  {}",
            cfg.nodes, cfg.requests, cfg.writes, cfg.crashes, cfg.ambiguous, cfg.drains, cfg.evicts,
            report.summary("result")
        );
        report.print_violations();
        assert!(report.passed(), "{name}");
    }
}

fn mutant_config(mutant: ShellMutant) -> ModelConfig {
    let base = ModelConfig {
        mutant,
        crashes: 0,
        ambiguous: 0,
        evicts: 0,
        ..config(2, 1)
    };
    match mutant {
        ShellMutant::SkipVerifyOwnership => ModelConfig {
            durability: Durability::Bucket,
            ..base
        },
        ShellMutant::SkipLogRecovery | ShellMutant::SealedLogStillProves => ModelConfig {
            durability: Durability::Fleet,
            ..base
        },
        // The marker refuses a second claim by itself, so the rule that an
        // absent record next to rows is refused is the only one left for a cell
        // that an older binary claimed, which has no marker.
        ShellMutant::AbsentIsNew => ModelConfig {
            durability: Durability::Bucket,
            legacy: Some(0),
            losses: 1,
            ..base
        },
        ShellMutant::ReleaseWithoutFlush => ModelConfig {
            durability: Durability::Fleet,
            evicts: 1,
            ..base
        },
        // A crash between the two writes of a claim, and nothing lost.
        ShellMutant::MarkerFirst => ModelConfig {
            durability: Durability::Bucket,
            crashes: 1,
            writes: 0,
            ..base
        },
        // Two claimers racing, and nothing lost.
        ShellMutant::MarkerWithRecord => ModelConfig {
            durability: Durability::Bucket,
            writes: 0,
            ..base
        },
        // The first claimer acts at once, the record is lost, and a second
        // claim lands before the first marker does.
        ShellMutant::ActivateBeforeMarker => ModelConfig {
            durability: Durability::Bucket,
            losses: 1,
            writes: 0,
            ..base
        },
        // The first claimer stops between its writes and its lease expires.
        ShellMutant::SkipCheckAtTakeover => ModelConfig {
            durability: Durability::Bucket,
            crashes: 1,
            writes: 0,
            ..base
        },
        // A claim whose answer was an error lands late, over a lost record.
        ShellMutant::SkipCheckAtSettle => ModelConfig {
            durability: Durability::Bucket,
            ambiguous: 1,
            losses: 1,
            writes: 0,
            ..base
        },
        // An older binary claims, a preserved restart brings this build, it
        // releases, and the record is lost.
        ShellMutant::ReleasePromotes => ModelConfig {
            durability: Durability::Bucket,
            legacy: Some(0),
            drains: 1,
            preserved: 1,
            writes: 0,
            ..base
        },
        ShellMutant::NoMarker => ModelConfig {
            durability: Durability::Bucket,
            losses: 1,
            writes: 0,
            ..base
        },
        // The refused claimer restarts and claims over its own record.
        ShellMutant::MarkerNotCompared => ModelConfig {
            durability: Durability::Bucket,
            losses: 1,
            crashes: 1,
            advances: 0,
            requests: 3,
            writes: 0,
            ..base
        },
        // An older binary claims, and this build takes its record over.
        ShellMutant::SkipBackfill => ModelConfig {
            durability: Durability::Bucket,
            legacy: Some(0),
            crashes: 1,
            writes: 0,
            ..base
        },
        // This build claims, the record is lost, and an older binary claims.
        ShellMutant::LegacyIgnoresMarker => ModelConfig {
            durability: Durability::Bucket,
            legacy: Some(0),
            losses: 1,
            writes: 0,
            ..base
        },
        ShellMutant::FailedStartUploads | ShellMutant::FailedStartLeavesOpen => ModelConfig {
            start_failures: 1,
            ..base
        },
        ShellMutant::ProveAfterRefusal => ModelConfig {
            refusals: 1,
            durability: Durability::Bucket,
            ..base
        },
        ShellMutant::AckUnreadRow => ModelConfig {
            damages: 1,
            durability: Durability::Mixed,
            crashes: 0,
            ambiguous: 0,
            evicts: 1,
            ..base
        },
        ShellMutant::StopAfterDeadlineReleases => ModelConfig {
            deadline: true,
            upload_at_stop: true,
            durability: Durability::Fleet,
            drains: 1,
            crashes: 1,
            ambiguous: 0,
            evicts: 0,
            ..base
        },
        ShellMutant::StopRefusalNotReported => ModelConfig {
            refusals: 1,
            refuse_in_stop: true,
            durability: Durability::Bucket,
            evicts: 1,
            ..base
        },
        _ => base,
    }
}

#[test]
fn each_shell_mutant_breaks_an_invariant_its_control_keeps() {
    let cases = [
        (ShellMutant::SkipVerifyOwnership, "stale_ack"),
        (ShellMutant::SkipLogRecovery, "stale_ack"),
        (ShellMutant::AbsentIsNew, "new_over_data"),
        (ShellMutant::IgnoreGuard, "epoch_two_claims"),
        (ShellMutant::SealedLogStillProves, "stale_ack"),
        (ShellMutant::ReleaseWithoutFlush, "lost_ack"),
        (ShellMutant::MarkerFirst, "refused_without_loss"),
        (ShellMutant::MarkerWithRecord, "refused_without_loss"),
        (ShellMutant::ActivateBeforeMarker, STALLED_CREATE),
        (ShellMutant::SkipCheckAtTakeover, "marked_without_proof"),
        (ShellMutant::SkipCheckAtSettle, STALLED_CREATE),
        (ShellMutant::ReleasePromotes, "marked_without_proof"),
        (ShellMutant::NoMarker, STALLED_CREATE),
        (ShellMutant::MarkerNotCompared, STALLED_CREATE),
        (ShellMutant::SkipBackfill, "record_without_trace"),
        (ShellMutant::LegacyIgnoresMarker, STALLED_CREATE),
        (ShellMutant::ProveAfterRefusal, "uploaded_after_refusal"),
        (ShellMutant::AckUnreadRow, "lost_ack"),
        (
            ShellMutant::StopAfterDeadlineReleases,
            "released_without_proof",
        ),
        (
            ShellMutant::StopRefusalNotReported,
            "served_from_refused_database",
        ),
        (
            ShellMutant::FailedStartUploads,
            "uploaded_unopened_database",
        ),
        (
            ShellMutant::FailedStartLeavesOpen,
            "open_database_in_parked_cell",
        ),
    ];
    let mut survivors = Vec::new();
    for (mutant, expected) in cases {
        let control = run(
            &format!("control of {mutant:?}"),
            ModelConfig {
                mutant: ShellMutant::None,
                ..mutant_config(mutant)
            },
            false,
        );
        control.print_violations();
        assert!(control.passed(), "the control of {mutant:?} fails");
        assert!(control.complete(), "the control of {mutant:?} hit a bound");
        let report = run(&format!("{mutant:?}"), mutant_config(mutant), false);
        report.print_violations();
        if !report.violations.contains_key(expected) {
            survivors.push(mutant);
        }
    }
    assert!(survivors.is_empty(), "survivors: {survivors:?}");
}

/// The window that the marker closes: a first claim that read the record as
/// absent, stalls, and lands after the record was created and lost. Its record
/// applies, and its marker is refused, so it never activates.
#[test]
fn a_stalled_first_claim_lands_over_a_lost_record_and_does_not_activate() {
    let cfg = ModelConfig {
        durability: Durability::Bucket,
        losses: 1,
        crashes: 0,
        ambiguous: 0,
        evicts: 0,
        ..config(2, 1)
    };
    let report = run("record loss", cfg, false);
    report.print_violations();
    assert!(report.passed());
    assert!(!report.violations.contains_key(STALLED_CREATE));
    assert!(report.complete());
    // The loss is reached, and a refused claim after it is too.
    assert!(report.labels.contains_key("record_lost"));
    assert!(report.labels.contains_key("marker_refused"));
}

/// A record that says "marked" without a marker removes the protection that
/// the marker gives, and a second writer follows. The state invariant fires
/// first, and a world that breaks it is not expanded, so this run allows it and
/// looks at what comes after.
fn two_writers_follow_an_unproven_mark(cfg: ModelConfig) {
    let report = explore(
        &Ownership::new(cfg),
        Limits {
            max_states: 1_000_000,
            max_depth: 400,
            stop_at_first: false,
            expected: &["marked_without_proof"],
        },
    );
    report.print_violations();
    assert!(report.complete());
    assert!(report.violations.contains_key("marked_without_proof"));
    assert!(
        report.violations.contains_key(STALLED_CREATE),
        "no second writer followed: {}",
        report.summary("result")
    );
}

#[test]
fn a_release_that_promotes_lets_a_second_claim_in_after_a_loss() {
    two_writers_follow_an_unproven_mark(ModelConfig {
        losses: 1,
        ..mutant_config(ShellMutant::ReleasePromotes)
    });
}

#[test]
#[ignore = "large configuration; set CELLD_EXPLORE=large and run with --ignored"]
fn a_takeover_that_skips_the_check_lets_a_second_claim_in_after_a_loss() {
    if std::env::var("CELLD_EXPLORE").as_deref() != Ok("large") {
        return;
    }
    two_writers_follow_an_unproven_mark(ModelConfig {
        losses: 1,
        ..config_of(ShellMutant::SkipCheckAtTakeover, 3)
    });
}

fn config_of(mutant: ShellMutant, requests: u8) -> ModelConfig {
    ModelConfig {
        requests,
        ..mutant_config(mutant)
    }
}

/// What an older binary leaves open, as today's design left it: its claim has no
/// marker, so after the loss of its record a second claim can start over the
/// writes that only its node log holds, and the acknowledgements at the lower epoch
/// are stale. The model reports exactly these two and nothing else, and none of
/// them for a cell that this build claimed.
#[test]
fn an_older_binary_with_one_write_keeps_todays_exposure() {
    let cfg = ModelConfig {
        legacy: Some(0),
        durability: Durability::Fleet,
        losses: 1,
        crashes: 0,
        ambiguous: 1,
        evicts: 0,
        ..config(2, 1)
    };
    let report = run("an older binary, a write, a loss", cfg.clone(), false);
    assert!(report.complete());
    let found: Vec<_> = report.violations.keys().copied().collect();
    assert_eq!(found, ["lost_ack", "stale_ack"]);
    // The same run with this build on both nodes holds every invariant.
    let report = run(
        "the same, this build only",
        ModelConfig {
            legacy: None,
            ..cfg
        },
        false,
    );
    assert!(report.passed() && report.complete());
}
