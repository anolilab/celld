// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A stop that cannot release its cell retries, and a stop with a deadline
//! gives up at it instead of holding the cell's slot for ever.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn run(future: impl std::future::Future<Output = ()>) {
    crate::asyncrt::install_test_host_runtime().block_on(future)
}

#[test]
fn a_stop_whose_release_keeps_failing_is_reported_failed_at_its_deadline() {
    run(async {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = attempts.clone();
        let deadline = crate::asyncrt::mono_ms() + 200;

        let done = report_stopped_when_released(
            7,
            "a".into(),
            1,
            "stop_runtime_retry",
            Some(deadline),
            move || {
                counted.fetch_add(1, Ordering::SeqCst);
                async { Err(anyhow::anyhow!("the capture of the database fails")) }
            },
        )
        .await;

        assert!(
            matches!(done.event, Event::RuntimeStopFailed { op: 7 }),
            "{:?}",
            done.event
        );
        assert!(attempts.load(Ordering::SeqCst) > 1, "it tried only once");
    });
}

#[test]
fn a_stop_that_succeeds_after_a_failure_is_reported_stopped() {
    run(async {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = attempts.clone();
        let deadline = crate::asyncrt::mono_ms() + 60_000;

        let done = report_stopped_when_released(
            7,
            "a".into(),
            1,
            "stop_runtime_retry",
            Some(deadline),
            move || {
                let attempt = counted.fetch_add(1, Ordering::SeqCst);
                async move {
                    if attempt == 0 {
                        Err(anyhow::anyhow!("the first capture fails"))
                    } else {
                        Ok(())
                    }
                }
            },
        )
        .await;

        assert!(matches!(done.event, Event::RuntimeStopped { op: 7 }));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn a_proof_that_cannot_succeed_is_given_up_at_once() {
    run(async {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = attempts.clone();
        let far = crate::asyncrt::mono_ms() + 60_000;

        let done = report_stopped_when_released(
            7,
            "a".into(),
            1,
            "stop_runtime_retry",
            Some(far),
            move || {
                counted.fetch_add(1, Ordering::SeqCst);
                async {
                    Err(anyhow::Error::new(crate::replication::ProofRefused {
                        cell: "a".into(),
                        epoch: 1,
                    }))
                }
            },
        )
        .await;

        assert!(matches!(done.event, Event::RuntimeStopFailed { op: 7 }));
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "it retried");
    });
}

/// A stop without a deadline (a release, a drain) holds the cell for ever when
/// it retries a proof that cannot succeed. The core resets the cell instead.
#[test]
fn a_proof_that_cannot_succeed_is_given_up_at_once_without_a_deadline() {
    run(async {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = attempts.clone();

        let done =
            report_stopped_when_released(7, "a".into(), 1, "stop_runtime_retry", None, move || {
                counted.fetch_add(1, Ordering::SeqCst);
                async {
                    Err(anyhow::Error::new(crate::replication::ProofRefused {
                        cell: "a".into(),
                        epoch: 1,
                    }))
                }
            })
            .await;

        assert!(matches!(done.event, Event::RuntimeStopFailed { op: 7 }));
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "it retried");
    });
}
