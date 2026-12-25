//! Each HTMLRewriter parses on a thread of its own, so a script that opens them
//! in a loop is held to a count and never to the failure of the OS to start one.

use super::*;
use crate::js::{Compat, Worker, WorkerConfig, WorkerConfigOptions};

fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
    crate::runtime::init_v8();
    crate::asyncrt::install_test_host_runtime();
    std::thread::spawn(test).join().expect("engine thread");
}

fn load_as(script: &str, principal: Option<html_rewriter::ThreadPrincipal>) -> Worker {
    let mut config = WorkerConfig::new(WorkerConfigOptions {
        src: "export default { fetch() { return new Response('ok'); } };".to_string(),
        script_name: script.to_string(),
        compat: Compat::default(),
        ..Default::default()
    });
    if let Some(principal) = principal {
        config = config.with_thread_principal(principal);
    }
    Worker::load_config(Arc::new(config)).expect("load worker")
}

fn load(script: &str) -> Worker {
    load_as(script, None)
}

const OPEN_THREE: &str = r#"
    const ids = [];
    for (let i = 0; i < 3; i++) ids.push(__celld.__hr_create('{"selectors":[]}'));
    return ids.join();
"#;

fn free_all(worker: &mut Worker, ids: &str) {
    for id in ids.split(',') {
        worker.eval_internal_for_test(&format!("__celld.__hr_free({id}); return '';"));
    }
}

/// Waits for the parser threads to exit, which they do once freed.
fn wait_for_threads(principal: &html_rewriter::ThreadPrincipal, expected: usize) {
    for _ in 0..200 {
        if html_rewriter::script_threads(principal) == expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    panic!(
        "{expected} parser threads expected, {} running",
        html_rewriter::script_threads(principal)
    );
}

#[test]
fn the_isolates_of_one_script_count_against_one_allowance() {
    on_engine_thread(|| {
        let principal = html_rewriter::ThreadPrincipal::new("rewriter-shared", 0);
        let (mut one, mut two) = (load("rewriter-shared"), load("rewriter-shared"));
        let first = one.eval_internal_for_test(OPEN_THREE);
        let second = two.eval_internal_for_test(OPEN_THREE);
        assert_eq!(html_rewriter::script_threads(&principal), 6);
        free_all(&mut one, &first);
        free_all(&mut two, &second);
        wait_for_threads(&principal, 0);
    });
}

#[test]
fn a_script_does_not_count_against_another() {
    on_engine_thread(|| {
        let (a, b) = (
            html_rewriter::ThreadPrincipal::new("rewriter-a", 0),
            html_rewriter::ThreadPrincipal::new("rewriter-b", 0),
        );
        let mut worker = load("rewriter-a");
        let ids = worker.eval_internal_for_test(OPEN_THREE);
        assert_eq!(html_rewriter::script_threads(&a), 3);
        assert_eq!(html_rewriter::script_threads(&b), 0);
        free_all(&mut worker, &ids);
        wait_for_threads(&a, 0);
    });
}

#[test]
fn a_loaded_worker_counts_against_the_script_that_loaded_it() {
    on_engine_thread(|| {
        let parent = html_rewriter::ThreadPrincipal::new("rewriter-parent", 0);
        let own = html_rewriter::ThreadPrincipal::new("__loader:7", 0);
        let mut child = load_as("__loader:7", Some(parent.clone()));
        let ids = child.eval_internal_for_test(OPEN_THREE);
        assert_eq!(html_rewriter::script_threads(&parent), 3);
        assert_eq!(html_rewriter::script_threads(&own), 0);
        free_all(&mut child, &ids);
        wait_for_threads(&parent, 0);
    });
}

#[test]
fn a_freed_rewriter_gives_its_thread_back() {
    on_engine_thread(|| {
        let principal = html_rewriter::ThreadPrincipal::new("rewriter-freed", 0);
        let mut worker = load("rewriter-freed");
        for _ in 0..3 {
            let ids = worker.eval_internal_for_test(OPEN_THREE);
            assert_eq!(html_rewriter::script_threads(&principal), 3);
            free_all(&mut worker, &ids);
            wait_for_threads(&principal, 0);
        }
    });
}

#[test]
fn retiring_an_isolate_frees_the_rewriters_it_still_holds() {
    on_engine_thread(|| {
        let mut worker = load("rewriter-retired");
        let ids = worker.eval_internal_for_test(
            r#"
            const ids = [];
            for (let i = 0; i < 4; i++) ids.push(__celld.__hr_create('{"selectors":[]}'));
            return ids.join();"#,
        );
        let ids: Vec<u64> = ids
            .split(',')
            .map(|id| id.parse().expect("an id"))
            .collect();
        assert!(ids.iter().all(|id| html_rewriter::is_registered(*id)));
        drop(worker);
        assert!(
            ids.iter().all(|id| !html_rewriter::is_registered(*id)),
            "the retired isolate's rewriters outlived it"
        );
    });
}
