// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A runtime start that fails leaves the database its restore opened, and
//! nothing but a stop closes it.

use crate::scripted::Shell;
use crate::*;

fn failing_start_of_a() -> Shell {
    let mut shell = Shell::new(crate::test_support::config());
    shell.failing_starts.insert("a".into());
    shell
}

fn cleanup_stop(shell: &mut Shell) -> Option<OpId> {
    shell.take(|effect| match effect {
        Effect::StopRuntime {
            op,
            cell,
            cause: StopCause::Cleanup,
            ..
        } if cell == "a" => Some(*op),
        _ => None,
    })
}

#[test]
fn a_failed_start_closes_the_database_its_restore_opened() {
    let mut shell = failing_start_of_a();

    shell.request("a");

    assert!(
        cleanup_stop(&mut shell).is_some(),
        "the cell parked with its database open: {:?}",
        shell.inbox
    );
}

#[test]
fn a_failed_start_parks_the_cell_only_once_the_stop_is_done() {
    let mut shell = failing_start_of_a();
    shell.request("a");
    let op = cleanup_stop(&mut shell).expect("a cleanup stop");
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Cleaning { .. })
    ));

    shell.send(Event::RuntimeStopped { op });

    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Dormant { .. })
    ));
}

#[test]
fn a_cell_that_failed_to_start_runs_again_once_the_application_loads() {
    let mut shell = failing_start_of_a();
    shell.request("a");
    let op = cleanup_stop(&mut shell).expect("a cleanup stop");
    shell.send(Event::RuntimeStopped { op });
    shell.failing_starts.clear();

    shell.request("a");

    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { .. })
    ));
}
