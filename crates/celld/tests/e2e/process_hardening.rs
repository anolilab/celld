#![allow(clippy::disallowed_methods)] // The tests read /proc, not node storage.

//! A process that serves is non-dumpable: a process of the same user cannot
//! open its environment, memory or maps, which hold the node's credentials.
//! `CELLD_ALLOW_CORE_DUMPS=1` keeps it dumpable for an operator who debugs it.

/// The flag, and `/proc`, which shows it, are Linux's.
#[cfg(target_os = "linux")]
mod on_linux {
    use std::fs;

    use crate::e2e::harness::Server;

    /// The processes whose parent is `parent`, by reading `/proc/<pid>/stat`, which
    /// every process of the user can read whatever the process's dumpable state.
    fn children_of(parent: u32) -> Vec<u32> {
        fs::read_dir("/proc")
            .expect("read /proc")
            .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
            .filter(|pid| {
                let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
                    return false;
                };
                // The fields after the command, which sits in parentheses.
                let after = stat.rsplit_once(") ").map_or("", |(_, rest)| rest);
                after
                    .split(' ')
                    .nth(1)
                    .and_then(|ppid| ppid.parse::<u32>().ok())
                    == Some(parent)
            })
            .collect()
    }

    /// The pids of the node and of the supervisor that started it, as far as a
    /// reader of the same user can tell.
    fn serving_processes(server: &Server) -> Vec<u32> {
        let supervisor = server.pid();
        let mut pids = vec![supervisor];
        pids.extend(children_of(supervisor).into_iter().filter(|pid| {
            fs::read_to_string(format!("/proc/{pid}/comm")).is_ok_and(|name| name.trim() == "celld")
        }));
        pids
    }

    fn environment_opens(pid: u32) -> bool {
        fs::File::open(format!("/proc/{pid}/environ")).is_ok()
    }

    fn running_as_root() -> bool {
        // SAFETY: `geteuid` takes no arguments and touches no memory.
        unsafe { libc::geteuid() == 0 }
    }

    #[tokio::test]
    async fn a_serving_process_is_not_dumpable() {
        if running_as_root() {
            return; // Root opens every /proc file; the unit test reports the flag.
        }
        let server = Server::start("stub-tables", &[("CELLD_ALLOW_CORE_DUMPS", "0")]).await;
        let pids = serving_processes(&server);
        assert!(pids.len() >= 2, "the supervisor and its node: {pids:?}");
        for pid in pids {
            assert!(
                !environment_opens(pid),
                "a process of the same user opened the environment of {pid}"
            );
        }
    }

    #[tokio::test]
    async fn a_serving_process_stays_dumpable_when_the_operator_asks() {
        let server = Server::start("stub-tables", &[("CELLD_ALLOW_CORE_DUMPS", "1")]).await;
        for pid in serving_processes(&server) {
            assert!(environment_opens(pid), "{pid} is not dumpable");
        }
    }
}

#[tokio::test]
async fn a_value_that_is_not_a_flag_stops_the_node() {
    let exited =
        super::harness::run_expecting_exit("stub-tables", &[("CELLD_ALLOW_CORE_DUMPS", "yes")]);
    assert!(!exited.success, "{}", exited.output);
    assert!(
        exited.output.contains("CELLD_ALLOW_CORE_DUMPS"),
        "{}",
        exited.output
    );
}
