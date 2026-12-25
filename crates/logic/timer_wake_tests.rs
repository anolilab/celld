//! The timers an object runs in an event of its own are no use of it: they do
//! not put off its idle eviction, at their start or at their end. One that is
//! running still protects the object from the eviction, and one that never
//! starts leaves nothing behind.

use crate::scripted::Shell;
use crate::*;

const CELL: &str = "a";
/// A request id clear of the ones the shell hands out.
const WAKE: RequestId = 1_000;

fn config() -> Config {
    Config {
        max_resident: 4,
        idle_evict_ms: Some(1_000),
        ..crate::test_support::config()
    }
}

/// Take stock of the node's load, as the sampler does, which is where idle
/// objects are chosen for eviction.
fn sample(shell: &mut Shell) {
    let now_mono_ms = shell.now_mono_ms();
    shell.send(Event::LoadSampled {
        load: pressure::Load {
            resident_cells: 1,
            rss_bytes: 0,
            in_use_bytes: 0,
            cgroup_working_set_bytes: None,
            cgroup_current_bytes: None,
            container_reserved_bytes: 0,
        },
        now_mono_ms,
    });
}

fn start_wake(shell: &mut Shell, request: RequestId, cell: &str) {
    let now_mono_ms = shell.tick(1);
    shell.send(Event::TimerWakeRequestAt {
        request,
        cell: cell.into(),
        now_mono_ms,
    });
    shell.settle();
}

fn resident(shell: &Shell) -> bool {
    matches!(shell.state.phase(CELL), Some(Phase::Resident { .. }))
}

#[test]
fn a_wake_does_not_put_off_the_idle_eviction() {
    let mut shell = Shell::new(config());
    let request = shell.request(CELL);
    shell.finish(request);
    // Part of the idle time passes, a wake runs, and the rest passes.
    shell.tick(800);
    start_wake(&mut shell, WAKE, CELL);
    shell.finish(WAKE);
    shell.tick(300);
    sample(&mut shell);
    shell.finish_eviction(CELL);
    assert!(matches!(
        shell.state.phase(CELL),
        Some(Phase::Dormant { .. })
    ));
    assert!(shell.state.timer_wakes.is_empty());
}

#[test]
fn an_ordinary_request_does_put_off_the_idle_eviction() {
    let mut shell = Shell::new(config());
    let request = shell.request(CELL);
    shell.finish(request);
    shell.tick(800);
    let request = shell.request(CELL);
    shell.finish(request);
    shell.tick(300);
    sample(&mut shell);
    assert!(
        resident(&shell),
        "a request 300 ms ago did not count as use"
    );
}

#[test]
fn a_wake_that_is_running_protects_the_object_from_the_eviction() {
    let mut shell = Shell::new(config());
    let request = shell.request(CELL);
    shell.finish(request);
    shell.tick(5_000);
    start_wake(&mut shell, WAKE, CELL);
    assert!(shell.state.is_active(CELL));
    // Idle for far longer than the limit, but a callback is running.
    shell.tick(5_000);
    sample(&mut shell);
    assert!(
        resident(&shell),
        "the object was evicted under a running wake"
    );
    // Once it ends, the object is as idle as it was before it.
    shell.finish(WAKE);
    shell.tick(1);
    sample(&mut shell);
    shell.finish_eviction(CELL);
    assert!(matches!(
        shell.state.phase(CELL),
        Some(Phase::Dormant { .. })
    ));
}

#[test]
fn a_wake_that_was_cancelled_after_it_was_routed_leaves_nothing_behind() {
    let mut shell = Shell::new(config());
    let request = shell.request(CELL);
    shell.finish(request);
    start_wake(&mut shell, WAKE, CELL);
    // The reply raced its caller's death: no activity guard ever exists.
    shell.send(Event::Cancel { request: WAKE });
    assert!(shell.state.timer_wakes.is_empty());
    assert!(!shell.state.is_active(CELL));
}

/// What the core answers the wake `request`, if it did.
fn answered(effects: &[Effect], request: RequestId) -> Option<&Result<Route, RequestError>> {
    effects.iter().find_map(|effect| match effect {
        Effect::Complete { request: r, result } if *r == request => Some(result),
        _ => None,
    })
}

#[test]
fn a_wake_for_an_object_that_is_not_resident_is_refused_and_leaves_nothing_behind() {
    let mut shell = Shell::new(Config {
        max_resident: 1,
        ..config()
    });
    let holder = shell.request(CELL);
    // Another object has no room, and a wake is no reason to queue it or to start it.
    let now_mono_ms = shell.tick(1);
    let effects = shell.send(Event::TimerWakeRequestAt {
        request: WAKE,
        cell: "b".into(),
        now_mono_ms,
    });
    assert!(matches!(
        answered(&effects, WAKE),
        Some(Err(RequestError::NodeUnavailable))
    ));
    assert!(shell.state.timer_wakes.is_empty());
    assert!(shell.state.phase("b").is_none());
    shell.finish(holder);
}

#[test]
fn a_wake_during_the_proof_of_an_eviction_does_not_call_it_off() {
    let mut shell = Shell::new(config());
    let request = shell.request(CELL);
    shell.finish(request);
    shell.tick(5_000);
    sample(&mut shell);
    assert!(matches!(
        shell.state.phase(CELL),
        Some(Phase::EnsuringDurability { .. })
    ));
    let now_mono_ms = shell.tick(1);
    let effects = shell.send(Event::TimerWakeRequestAt {
        request: WAKE,
        cell: CELL.into(),
        now_mono_ms,
    });
    assert!(matches!(
        answered(&effects, WAKE),
        Some(Err(RequestError::NodeUnavailable))
    ));
    assert!(shell.state.timer_wakes.is_empty());
    // The proof goes on to the stop, and the object leaves.
    shell.finish_eviction(CELL);
    assert!(matches!(
        shell.state.phase(CELL),
        Some(Phase::Dormant { .. })
    ));
}

#[test]
fn a_wake_whose_write_is_pinned_leaves_no_mark_when_another_write_resets_the_cell() {
    let mut shell = Shell::new(config());
    let first = shell.request(CELL);
    start_wake(&mut shell, WAKE, CELL);
    // A write of the wake, on the gate, and the wake's callback done: pinned.
    shell.send(Event::Output {
        request: WAKE,
        channel: Channel::Response,
        position: Some(7),
        observed: None,
        epoch: None,
    });
    shell.send(Event::ActivityFinished { request: WAKE });
    assert!(shell.state.timer_wakes.contains(&WAKE));
    // The write of another request fails its proof, which resets the cell and
    // takes every write still on the gate with it.
    shell.send(Event::Output {
        request: first,
        channel: Channel::Response,
        position: Some(9),
        observed: None,
        epoch: None,
    });
    let gates: Vec<OpId> = std::iter::from_fn(|| {
        shell.take(|effect| match effect {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
    })
    .collect();
    assert!(!gates.is_empty());
    shell.send(Event::DurableReached {
        op: *gates.last().unwrap(),
        result: Err(Failure::Definite),
        source: ProofSource::Fleet,
    });
    assert!(
        shell.state.timer_wakes.is_empty(),
        "a reset left the mark of a wake behind"
    );
}

#[test]
fn a_wake_that_is_running_leaves_no_mark_when_the_node_is_fenced() {
    let mut shell = Shell::new(config());
    let request = shell.request(CELL);
    shell.finish(request);
    start_wake(&mut shell, WAKE, CELL);
    assert!(shell.state.timer_wakes.contains(&WAKE));
    shell.send(Event::NodeFenced);
    assert!(shell.state.timer_wakes.is_empty());
}
