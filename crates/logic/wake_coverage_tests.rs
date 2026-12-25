// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Coverage of an armed alarm by a durable wake entry, and what a report of
//! it may and may not do to the cell it describes.

use crate::scripted::Shell;
use crate::*;

const DUE_MS: i64 = 1_000_000 + 7_200_000;

fn observe(shell: &mut Shell, at_ms: i64, covered: bool) {
    let (now_ms, now_mono_ms) = (shell.now, shell.now);
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: wake::AlarmSnapshot::without_wake(Some(at_ms)),
        covered,
        now_ms,
        now_mono_ms,
    });
}

/// An idle resident "a" whose alarm is due in two hours.
fn idle_with_alarm(covered: bool) -> Shell {
    let mut shell = Shell::new(crate::test_support::config());
    let request = shell.request("a");
    observe(&mut shell, DUE_MS, covered);
    shell.finish(request);
    shell
}

fn evicting(shell: &Shell) -> bool {
    matches!(
        shell.state.phase("a"),
        Some(Phase::EnsuringDurability { .. })
    )
}

#[test]
fn an_uncovered_alarm_pins_the_cell_until_a_confirmation_arrives() {
    let mut shell = idle_with_alarm(false);

    shell.send(Event::Evict { cell: "a".into() });
    assert!(!evicting(&shell), "an uncovered alarm must keep the cell");

    observe(&mut shell, DUE_MS, true);
    shell.send(Event::Evict { cell: "a".into() });
    assert!(evicting(&shell), "a covered alarm must let the cell go");
}

#[test]
fn a_confirmation_of_the_same_alarm_does_not_cancel_an_eviction() {
    let mut shell = idle_with_alarm(true);
    shell.send(Event::Evict { cell: "a".into() });
    assert!(evicting(&shell));

    // The flusher reports coverage again for the installation already
    // covered, as maintenance does after every pass.
    observe(&mut shell, DUE_MS, true);

    assert!(
        evicting(&shell),
        "a coverage-only report cancelled the eviction"
    );
}

#[test]
fn a_new_alarm_time_still_cancels_an_eviction() {
    let mut shell = idle_with_alarm(true);
    shell.send(Event::Evict { cell: "a".into() });

    observe(&mut shell, DUE_MS + 60_000, true);

    assert!(!evicting(&shell));
}

#[test]
fn lost_coverage_still_cancels_an_eviction() {
    let mut shell = idle_with_alarm(true);
    shell.send(Event::Evict { cell: "a".into() });

    observe(&mut shell, DUE_MS, false);

    assert!(!evicting(&shell));
}

/// A cell whose alarm is due, resident and idle, on a node with room for one.
fn firing_a_due_alarm() -> (Shell, OpId, Epoch) {
    let config = Config {
        max_resident: 1,
        ..crate::test_support::config()
    };
    let mut shell = Shell::new(config);
    let request = shell.request("a");
    let due = shell.now as i64 - 1;
    observe(&mut shell, due, true);
    shell.finish(request);
    let timer = shell
        .inbox
        .iter()
        .rev()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: timer @ Timer::CellAlarm { .. },
                ..
            } => Some(timer.clone()),
            _ => None,
        })
        .expect("the observed alarm arms its timer");
    let now = shell.now;
    shell.send(Event::TimerFired {
        timer,
        now_ms: now,
        now_mono_ms: now,
    });
    let (op, epoch) = shell.expect("the due alarm fires", |effect| match effect {
        Effect::FireAlarm { op, epoch, .. } => Some((*op, *epoch)),
        _ => None,
    });
    (shell, op, epoch)
}

fn failing_the_handler(shell: &mut Shell, op: OpId, epoch: Epoch) {
    let now = shell.now;
    shell.send(Event::AlarmFinished {
        op,
        cell: "a".into(),
        epoch,
        now_ms: now,
        now_mono_ms: now,
        result: Err(Failure::Definite),
    });
}

fn eviction_began(shell: &Shell) -> bool {
    shell.inbox.iter().any(|effect| {
        matches!(
            effect,
            Effect::EnsureDurable { cell, .. } | Effect::StopRuntime { cell, .. } if cell == "a"
        )
    })
}

#[test]
fn a_failed_handler_keeps_a_newer_uncovered_alarm_from_eviction() {
    let (mut shell, op, epoch) = firing_a_due_alarm();
    // A request arms a newer alarm while the handler runs. No wake entry
    // covers it yet.
    let now = shell.now;
    shell.send(Event::AlarmObserved {
        cell: "a".into(),
        alarm: wake::AlarmSnapshot::committed(
            Some(now as i64 + 7_200_000),
            wake::AlarmSource {
                id: wake::PublicationId { epoch, sequence: 2 },
                position: 2,
            },
        ),
        covered: false,
        now_ms: now,
        now_mono_ms: now,
    });
    failing_the_handler(&mut shell, op, epoch);

    // A cell waiting for the only slot makes the node shed.
    shell.request("b");

    assert!(
        !eviction_began(&shell),
        "a cell whose newest alarm no wake entry covers was evicted: {:?}",
        shell.inbox
    );
}

#[test]
fn a_failed_handler_leaves_a_covered_alarm_evictable() {
    let (mut shell, op, epoch) = firing_a_due_alarm();
    failing_the_handler(&mut shell, op, epoch);

    shell.request("b");

    assert!(
        eviction_began(&shell),
        "the re-armed alarm kept its coverage and must not pin the cell: {:?}",
        shell.inbox
    );
}
