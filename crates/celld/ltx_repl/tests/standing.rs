// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! The absence of a stream's handle never says it was proven. A stop that
//! ended the stream says how, and a stream that shutdown took says only that:
//! a retry of a stop must tell them apart, or it releases the record of a cell
//! whose acknowledged tail only the node log holds.

use super::*;
use crate::ltx_repl::{Ending, Standing};

#[test]
fn a_stream_that_is_there_is_resident() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;

        assert_eq!(rig.ltx.standing(CELL, 1), Standing::Resident);
    });
}

#[test]
fn a_stream_the_replicator_never_held_was_never_here() {
    run(async {
        let rig = rig();

        assert_eq!(rig.ltx.standing(CELL, 1), Standing::NeverHere);
    });
}

#[test]
fn an_eviction_that_proved_the_stream_ends_it_proven() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        synced(&rig).await;

        rig.ltx
            .evict(CELL, 1, Retained::Nothing, None)
            .await
            .expect("eviction");

        assert_eq!(rig.ltx.standing(CELL, 1), Standing::Ended(Ending::Proven));
    });
}

#[test]
fn a_release_that_proved_the_stream_ends_it_proven() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        synced(&rig).await;

        rig.ltx.release(CELL, 1).await.expect("release");

        assert_eq!(rig.ltx.standing(CELL, 1), Standing::Ended(Ending::Proven));
    });
}

#[test]
fn a_stream_that_was_discarded_on_purpose_ends_discarded() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;

        rig.ltx.discard(CELL, 1);

        assert_eq!(
            rig.ltx.standing(CELL, 1),
            Standing::Ended(Ending::Discarded)
        );
    });
}

#[test]
fn the_stop_of_a_failed_start_ends_the_stream_as_it_proved_it_or_not() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        synced(&rig).await;
        rig.ltx
            .stop_after_failed_start(CELL, 1, true)
            .await
            .expect("a proven stop");
        assert_eq!(rig.ltx.standing(CELL, 1), Standing::Ended(Ending::Proven));

        let rig = rig_with(None);
        first_lifetime(&rig).await;
        rig.ltx
            .stop_after_failed_start(CELL, 1, false)
            .await
            .expect("a stop that never ran");
        assert_eq!(
            rig.ltx.standing(CELL, 1),
            Standing::Ended(Ending::Discarded)
        );
    });
}

/// The case the standing exists for: shutdown took the handle, so its absence
/// says nothing, and a stop that took it for done would release the record.
#[test]
fn a_stream_that_shutdown_took_is_not_taken_for_stopped() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;

        rig.ltx.shutdown_local_fallback();

        assert!(!rig.ltx.is_resident(CELL, 1));
        assert_eq!(rig.ltx.standing(CELL, 1), Standing::TakenByShutdown);
    });
}

/// A stream that a stop ended before shutdown stays ended: shutdown took
/// nothing of it, and its retry must not fail for want of a handle.
#[test]
fn a_stream_that_was_stopped_before_shutdown_stays_stopped() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        synced(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Nothing, None)
            .await
            .expect("eviction");

        rig.ltx.shutdown_local_fallback();

        assert_eq!(rig.ltx.standing(CELL, 1), Standing::Ended(Ending::Proven));
    });
}

/// A facet's open that loses to a stop discards the stream. The stop is
/// abandoned because a request came, the facet opens again at the same epoch and
/// acknowledges rows, and shutdown takes its handle: the old ending must not
/// answer for the handle that was here last.
#[test]
fn a_stream_that_came_back_at_its_epoch_does_not_keep_its_old_ending() {
    run(async {
        let rig = rig();
        let facet = format!("{CELL}/facets/x");
        let open = || ActivationOptions {
            cell: &facet,
            ..options(1, true, false)
        };
        rig.ltx.activate(open()).await.expect("the open that lost");
        rig.ltx.discard(&facet, 1);
        let path = rig
            .ltx
            .activate(open())
            .await
            .expect("the open after the stop was abandoned")
            .path;
        write(
            &path,
            "CREATE TABLE t (v INTEGER); INSERT INTO t VALUES (1);",
        );
        assert_eq!(rig.ltx.standing(&facet, 1), Standing::Resident);

        rig.ltx.shutdown_local_fallback();

        assert_eq!(rig.ltx.standing(&facet, 1), Standing::TakenByShutdown);
    });
}

/// What ended a stream is kept for the retries of its stop, and no longer.
#[test]
fn what_ended_a_stream_is_forgotten_when_its_stop_is_over() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        synced(&rig).await;
        rig.ltx
            .evict(CELL, 1, Retained::Nothing, None)
            .await
            .expect("eviction");

        rig.ltx.forget_endings(CELL, 1);

        assert_eq!(rig.ltx.standing(CELL, 1), Standing::NeverHere);
    });
}

/// None of the replicator's own stops takes the absence of a handle that
/// shutdown took for a stream it may close: each fails, the preserved restart's
/// among them, so the record of the cell is not released and no certificate of
/// a clean reload is written for it.
#[test]
fn every_stop_of_a_stream_that_shutdown_took_fails() {
    run(async {
        let rig = rig();
        first_lifetime(&rig).await;
        synced(&rig).await;
        rig.ltx.shutdown_local_fallback();

        assert!(rig
            .ltx
            .evict(CELL, 1, Retained::Nothing, None)
            .await
            .is_err());
        assert!(rig.ltx.release(CELL, 1).await.is_err());
        assert!(rig.ltx.close_for_reload(CELL, 1).await.is_err());
        assert!(rig
            .ltx
            .stop_after_failed_start(CELL, 1, true)
            .await
            .is_err());
        assert_eq!(rig.ltx.standing(CELL, 1), Standing::TakenByShutdown);
    });
}
