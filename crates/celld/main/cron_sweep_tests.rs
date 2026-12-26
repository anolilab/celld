use super::*;

#[test]
fn a_sweep_that_left_a_cell_behind_is_due_again_after_its_delay() {
    let mut state = CronArmState::default();
    assert!(!state.sweep_due(), "nothing was left behind");
    state.sweep_retry_at = Some(Instant::now() + Duration::from_secs(60));
    assert!(!state.sweep_due(), "the delay has not passed");
    state.sweep_retry_at = Some(Instant::now());
    assert!(state.sweep_due());
}
