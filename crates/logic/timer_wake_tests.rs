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

#[test]
fn a_wake_that_waits_for_room_and_is_cancelled_leaves_nothing_behind() {
    let mut shell = Shell::new(Config {
        max_resident: 1,
        ..config()
    });
    let holder = shell.request(CELL);
    // The object this wake is for has no room yet, so the wake queues.
    start_wake(&mut shell, WAKE, "b");
    assert!(shell.state.timer_wakes.contains(&WAKE));
    shell.send(Event::Cancel { request: WAKE });
    assert!(shell.state.timer_wakes.is_empty());
    assert!(!shell.state.is_active("b"));
    shell.finish(holder);
}
