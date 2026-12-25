//! Each HTMLRewriter parses on a thread of its own, so a script that opens them
//! in a loop is held to a count and never to the failure of the OS to start one.

use super::*;
use crate::js::{Compat, Worker, WorkerConfig, WorkerConfigOptions};

fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
    crate::runtime::init_v8();
    crate::asyncrt::install_test_host_runtime();
    std::thread::spawn(test).join().expect("engine thread");
}

fn load() -> Worker {
    let config = WorkerConfig::new(WorkerConfigOptions {
        src: "export default { fetch() { return new Response('ok'); } };".to_string(),
        script_name: "rewriter-threads".to_string(),
        compat: Compat::default(),
        ..Default::default()
    });
    Worker::load_config(Arc::new(config)).expect("load worker")
}

const OPEN_MANY: &str = r#"
    const ids = [];
    let refusal = "none";
    for (let i = 0; i < 40; i++) {
      try { ids.push(__celld.__hr_create('{"selectors":[]}')); }
      catch (error) { refusal = error.name + ": " + error.message; break; }
    }
    const opened = ids.length;
    for (const id of ids) __celld.__hr_free(id);
    return opened + "\n" + refusal;
"#;

#[test]
fn an_isolate_may_hold_only_so_many_parser_threads() {
    on_engine_thread(|| {
        let out = load().eval_internal_for_test(OPEN_MANY);
        let (opened, refusal) = out.split_once('\n').expect("two lines");
        assert_eq!(
            opened,
            html_rewriter::MAX_THREADS_PER_ISOLATE.to_string(),
            "{out}"
        );
        assert!(
            refusal.starts_with("RangeError: Too many HTMLRewriters"),
            "{out}"
        );
    });
}

#[test]
fn a_freed_rewriter_gives_its_thread_back() {
    on_engine_thread(|| {
        let mut worker = load();
        let first = worker.eval_internal_for_test(OPEN_MANY);
        // The parser threads exit once their rewriters are freed; give them a
        // moment, then the same isolate can open the same number again.
        let mut again = String::new();
        for _ in 0..200 {
            again = worker.eval_internal_for_test(OPEN_MANY);
            if again == first {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        panic!("the freed threads were never given back: {again}");
    });
}

#[test]
fn retiring_an_isolate_frees_the_rewriters_it_still_holds() {
    on_engine_thread(|| {
        let mut worker = load();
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
