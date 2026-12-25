// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A latched node walks down to its floor one cut at a time, and a cut whose
//! measurement a cell on its way in has since landed under is not a verdict on
//! what shedding can reach.

use crate::scripted::Shell;
use crate::*;

fn config() -> Config {
    Config {
        max_resident: 5,
        max_evictions: 1,
        ownership_on_evict: OwnershipOnEvict::Sticky,
        // A 1 MiB ceiling: the loads below sit above it, with no cgroup to say
        // otherwise.
        pressure: pressure::PressureConfig::from_limits(None, Some(1)),
        ..crate::test_support::config()
    }
}

fn load(resident_cells: usize) -> pressure::Load {
    pressure::Load {
        resident_cells,
        rss_bytes: 1_100_000,
        in_use_bytes: 1_100_000,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        container_reserved_bytes: 0,
    }
}

fn sample(shell: &mut Shell, resident_cells: usize) -> Vec<Effect> {
    let now_mono_ms = shell.tick(100);
    shell.send(Event::LoadSampled {
        load: load(resident_cells),
        now_mono_ms,
    })
}

fn evicted_cell(effects: &[Effect]) -> Option<&str> {
    effects.iter().find_map(|effect| match effect {
        Effect::EnsureDurable { cell, .. } => Some(cell.as_str()),
        _ => None,
    })
}

/// Two idle residents and a third cell whose restore is still in flight; the
/// restore's op is returned, held back from the shell's own answers.
fn two_idle_and_one_arriving() -> (Shell, OpId) {
    let mut shell = Shell::new(config());
    for cell in ["d", "e"] {
        let request = shell.request(cell);
        shell.finish(request);
    }
    let now_mono_ms = shell.tick(1);
    shell.send(Event::RequestAt {
        request: 99,
        cell: "c".into(),
        now_mono_ms,
    });
    let op = shell.expect("an owner read", |effect| match effect {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let now_ms = shell.now;
    shell.send(Event::OwnerRead {
        op,
        now_ms,
        result: Ok(None),
    });
    let op = shell.expect("an owner claim", |effect| match effect {
        Effect::CasOwner { op, .. } => Some(*op),
        _ => None,
    });
    shell.send(Event::OwnerCasCompleted {
        op,
        result: Ok(CasOutcome::Applied),
    });
    let restore = shell.expect("the restore", |effect| match effect {
        Effect::Restore { op, .. } => Some(*op),
        _ => None,
    });
    assert!(matches!(
        shell.state.phase("c"),
        Some(Phase::Restoring { .. })
    ));
    (shell, restore)
}

#[test]
fn a_walk_down_takes_a_fresh_cut_once_the_cell_its_cut_was_taken_under_lands() {
    let (mut shell, restore) = two_idle_and_one_arriving();

    // Three cells are occupied, one of them without memory of its own yet.
    // The cut evicts one idle resident.
    let first = sample(&mut shell, 3);
    let evicted = evicted_cell(&first)
        .unwrap_or_else(|| panic!("the cut evicts a resident: {first:?}"))
        .to_owned();
    shell.finish_eviction(&evicted);

    // A flat sample says the cut gave nothing back, and no second cut is
    // taken while the cell it was taken under is still on its way in.
    let flat = sample(&mut shell, 3);
    assert!(
        flat.is_empty(),
        "no cut is taken while the cell is still on its way in: {flat:?}"
    );

    // The cell lands. Its memory hides what the cut gave back, so the sample
    // stays flat, but the cut says nothing about yield: a fresh one is taken.
    let now_mono_ms = shell.now;
    shell.send(Event::RestoreCompleted {
        now_mono_ms,
        op: restore,
        result: Ok(RestoreOutcome {
            restored: false,
            alarm: None,
        }),
    });
    shell.settle();
    assert!(matches!(
        shell.state.phase("c"),
        Some(Phase::Resident { .. })
    ));
    let landed = sample(&mut shell, 2);

    let next = evicted_cell(&landed);
    assert!(
        next.is_some_and(|cell| cell != evicted),
        "the latch was held with the walk down stopped: {landed:?}"
    );
    shell.state.validate().expect("state invariant");
}

#[test]
fn a_walk_down_on_a_fully_weighed_cut_still_stops_when_it_gives_nothing_back() {
    let mut shell = Shell::new(config());
    for cell in ["a", "b", "d", "e"] {
        let request = shell.request(cell);
        shell.finish(request);
    }
    let first = sample(&mut shell, 4);
    let evicted = evicted_cell(&first)
        .unwrap_or_else(|| panic!("the cut evicts a resident: {first:?}"))
        .to_owned();
    shell.finish_eviction(&evicted);

    // Nothing was on its way in, so the flat sample is the cut's real yield:
    // memory the cells do not own. Holding the working set is the answer.
    let flat = sample(&mut shell, 3);
    assert!(flat.is_empty(), "the walk down kept cutting: {flat:?}");
}
