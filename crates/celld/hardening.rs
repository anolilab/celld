// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! What a serving process does to keep the credentials in its environment from
//! the other processes of its user.
//!
//! A node holds its platform's credentials in its environment (`AWS_*`,
//! `CELLD_OPERATOR_TOKEN`, tenant variables), and a fleet can run its nodes
//! under a user that tenant builds share while they run. A dumpable process lets
//! any process of that user read `/proc/<pid>/environ`, `mem` and `maps`, and
//! `ptrace` it.
//!
//! `prctl(PR_SET_DUMPABLE, 0)` marks the process non-dumpable. The kernel then
//! refuses those files to every process without `CAP_SYS_PTRACE` over the
//! process's user namespace, refuses `ptrace` from them, and writes no core dump.
//! Root on the host keeps all of it, the user who created the user namespace of
//! a rootless container does too, and so does anyone who sets
//! [`ALLOW_CORE_DUMPS`] to `1` for the run.
//!
//! `execve` resets the flag, so every process that serves sets it again as it
//! starts: `main` does it before anything else, and every way celld starts a
//! serving process (the node, the `celld dev` supervisor and the node it
//! spawns, the credential-rotation re-exec) passes through `main` with its
//! serving arguments. The commands an operator runs (`deploy`, `d1`, `r2` and
//! the rest) stay dumpable: they are short, and an operator debugging one needs
//! to attach.
//!
//! The guarantee holds from that call onward, not from `execve`: between the
//! two the process is still dumpable. Closing that window takes a launcher that
//! sets the flag before the image runs, which celld does not ship.
//!
//! A child of a serving process is dumpable again after its own `execve`, and it
//! inherits the environment. A child that needs none of the node's variables
//! starts with [`minimal_child_environment`].

/// With `1`, a serving process stays dumpable: a debugger can attach, `perf`
/// can sample it, and the kernel writes a core dump on a crash. Unset or `0`
/// (the default) makes a serving process non-dumpable.
pub const ALLOW_CORE_DUMPS: &str = "CELLD_ALLOW_CORE_DUMPS";

/// The variables a child of a serving process keeps, and why. None of them
/// authenticates; each says where something is, not who the node is.
///
/// - `PATH` finds the program and what it starts (the `node` of an esbuild that
///   is an npm wrapper, `hostname`'s own helpers).
/// - `HOME` and `TMPDIR` are where a program keeps its caches and scratch files.
/// - `NODE_PATH` is where esbuild looks for packages that a project resolves
///   outside its own `node_modules`, so a bundle that resolves through it still
///   builds.
/// - `ESBUILD_BINARY_PATH` names the binary the npm wrapper of esbuild runs; the
///   operator chose it, and without it the wrapper picks another.
///
/// Left out: `NODE_OPTIONS`, which can load code into the wrapper's `node` and
/// which the esbuild binary does not read; a proxy or certificate setting, since
/// neither esbuild nor `hostname` opens a connection; and everything else the
/// node holds, `CELLD_*` credentials first.
const CHILD_ENVIRONMENT: [&str; 5] = ["PATH", "HOME", "TMPDIR", "NODE_PATH", "ESBUILD_BINARY_PATH"];

/// Start a child of a serving process from an empty environment plus
/// [`CHILD_ENVIRONMENT`].
pub fn minimal_child_environment(command: &mut std::process::Command) {
    command.env_clear();
    for name in CHILD_ENVIRONMENT {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
}

/// Make this process non-dumpable unless [`ALLOW_CORE_DUMPS`] is `1`. A value
/// that is neither `0` nor `1` is reported by `env_vars::validate`; here it
/// keeps the default, which is the safe side.
pub fn harden_serving_process() {
    let allowed = std::env::var(ALLOW_CORE_DUMPS).is_ok_and(|value| value == "1");
    if allowed {
        return;
    }
    if let Err(error) = set_non_dumpable() {
        // Not fatal: a node on a kernel that refuses it still serves, and its
        // operator is told. On stderr: `main` calls this before it installs the
        // log subscriber, so a log event here would reach nobody.
        crate::note!("celld: could not mark the process non-dumpable: {error}");
    }
}

/// Make this process non-dumpable. Linux only; elsewhere this is a no-op.
#[cfg(target_os = "linux")]
pub fn set_non_dumpable() -> std::io::Result<()> {
    // SAFETY: `PR_SET_DUMPABLE` takes the scalar in `arg2` and reads or writes
    // no memory this process owns.
    let result = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Make this process non-dumpable. Linux only; elsewhere this is a no-op.
#[cfg(not(target_os = "linux"))]
pub fn set_non_dumpable() -> std::io::Result<()> {
    Ok(())
}

/// The kernel's view of this process's dumpable attribute: 0 is non-dumpable.
#[cfg(target_os = "linux")]
pub fn dumpable() -> i32 {
    // SAFETY: `PR_GET_DUMPABLE` writes nothing and reads no memory of ours.
    unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};

    /// The child re-enters this test with the marker set, hardens itself and
    /// reports what the kernel says.
    const CHILD_ENV: &str = "CELLD_HARDENING_TEST_CHILD";
    const TEST: &str = "hardening::tests::a_serving_child_is_not_dumpable";

    #[test]
    fn a_serving_child_is_not_dumpable() {
        if std::env::var_os(CHILD_ENV).is_some() {
            return child();
        }
        parent();
    }

    /// The child half: harden, say what `PR_GET_DUMPABLE` reports, and stay alive
    /// until the parent closes stdin.
    fn child() {
        harden_serving_process();
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "ready dumpable={}", dumpable()).expect("report to the parent");
        stdout.flush().expect("flush the report");
        let mut line = String::new();
        let _ = std::io::stdin().lock().read_line(&mut line);
    }

    /// Spawn the child with `allow` as the value of the knob (or unset), and
    /// answer what it reported and whether this process could open its
    /// environment.
    #[allow(clippy::disallowed_methods)] // The test reads /proc, not node storage.
    fn run(allow: Option<&str>) -> (String, bool) {
        let mut command = std::process::Command::new(std::env::current_exe().expect("test binary"));
        command
            .args(["--exact", TEST, "--nocapture"])
            .env(CHILD_ENV, "1")
            .env_remove(ALLOW_CORE_DUMPS)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null());
        if let Some(allow) = allow {
            command.env(ALLOW_CORE_DUMPS, allow);
        }
        let mut child = command.spawn().expect("spawn the child");
        let mut reader = BufReader::new(child.stdout.take().expect("piped stdout"));
        let mut line = String::new();
        let report = loop {
            line.clear();
            assert!(
                reader.read_line(&mut line).expect("read the report") > 0,
                "the child exited before it reported the flag"
            );
            if let Some(report) = line.trim().strip_prefix("ready ") {
                break report.to_string();
            }
        };
        let readable = std::fs::File::open(format!("/proc/{}/environ", child.id())).is_ok();
        drop(child.stdin.take());
        let mut sink = Vec::new();
        reader.read_to_end(&mut sink).expect("drain the child");
        child.wait().expect("reap the child");
        (report, readable)
    }

    /// A same-uid reader must not be able to open the environment of a serving
    /// child, and the child's own `PR_GET_DUMPABLE` must say 0. Root reads any
    /// `/proc` file, so the denial is only observable unprivileged; the report
    /// covers that case.
    fn parent() {
        let (report, readable) = run(None);
        assert_eq!(report, "dumpable=0");
        if unsafe { libc::geteuid() } != 0 {
            assert!(
                !readable,
                "a process of the same user could read the environment"
            );
        }
        let (report, _) = run(Some("0"));
        assert_eq!(report, "dumpable=0");
        let (report, readable) = run(Some("1"));
        assert_eq!(
            report, "dumpable=1",
            "{ALLOW_CORE_DUMPS}=1 keeps the process dumpable"
        );
        assert!(
            readable,
            "a dumpable process shows its environment to its user"
        );
    }
}

#[cfg(all(test, unix))]
mod environment_tests {
    use super::*;

    /// A child of a serving process must not see the node's variables: it
    /// starts from [`CHILD_ENVIRONMENT`] alone.
    #[test]
    fn a_child_gets_an_emptied_environment() {
        let secret = "CELLD_HARDENING_TEST_SECRET";
        std::env::set_var(secret, "must not reach the child");
        let mut command = std::process::Command::new("/usr/bin/env");
        minimal_child_environment(&mut command);
        let output = command.output().expect("run env");
        std::env::remove_var(secret);
        let text = String::from_utf8(output.stdout).expect("utf8");
        assert!(!text.contains(secret), "{text}");
        for line in text.lines() {
            let name = line.split('=').next().unwrap_or_default();
            assert!(
                CHILD_ENVIRONMENT.contains(&name),
                "an unexpected variable reached the child: {line}"
            );
        }
    }
}
