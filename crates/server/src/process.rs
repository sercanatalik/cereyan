//! Process liveness and signals for engine children, including adopted ones
//! that this server did not spawn.

#[cfg(unix)]
pub fn is_alive(pid: u32) -> bool {
    // Signal 0 checks existence and permission without delivering anything.
    // A zombie also answers, which is why owned children use try_wait first.
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

#[cfg(windows)]
pub fn is_alive(pid: u32) -> bool {
    std::process::Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).contains(&pid.to_string()))
        .unwrap_or(false)
}

/// Whether `pid` leads a process group of its own that is not this process's.
/// Engines are started that way, so a program a run starts is in the
/// engine's group unless it left it. The second test keeps a signal meant for
/// an engine from ever reaching the server's own group.
#[cfg(unix)]
fn leads_another_group(pid: libc::pid_t) -> bool {
    pid > 1 && unsafe { libc::getpgid(pid) == pid && libc::getpgrp() != pid }
}

/// Send `sig` to an engine and every process still in its group, or to the
/// engine alone when it does not lead a group of its own.
#[cfg(unix)]
fn signal_engine(pid: u32, sig: libc::c_int) {
    let pid = pid as libc::pid_t;
    unsafe {
        if leads_another_group(pid) {
            libc::killpg(pid, sig);
        } else if pid > 1 {
            libc::kill(pid, sig);
        }
    }
}

/// Ask an engine, and the processes its run started, to stop.
#[cfg(unix)]
pub fn terminate(pid: u32) {
    signal_engine(pid, libc::SIGTERM);
}

#[cfg(windows)]
pub fn terminate(pid: u32) {
    // Windows has no graceful signal; TerminateProcess after the grace period.
    kill(pid);
}

/// Kill an engine and the processes its run started.
#[cfg(unix)]
pub fn kill(pid: u32) {
    signal_engine(pid, libc::SIGKILL);
}

#[cfg(windows)]
pub fn kill(pid: u32) {
    // /T ends the processes the engine started along with it.
    let _ = std::process::Command::new("taskkill")
        .args(["/PID", &pid.to_string(), "/T", "/F"])
        .output();
}

/// Kill what is left of the group an engine led, after the engine itself
/// exited. A group outlives its leader while members remain, and its id is
/// not given to a new process until then, so this reaches only processes the
/// engine started. Nothing left is the usual case and is not an error.
#[cfg(unix)]
pub fn kill_leftovers(pid: u32) {
    let pid = pid as libc::pid_t;
    if pid > 1 && unsafe { libc::getpgrp() } != pid {
        unsafe {
            libc::killpg(pid, libc::SIGKILL);
        }
    }
}

/// Windows cannot find a dead process's children by its id: nothing to do.
#[cfg(windows)]
pub fn kill_leftovers(_pid: u32) {}

/// Resident memory of `pid` in bytes, or `None` where it cannot be read (the
/// process is gone, or the platform is not Linux or macOS).
#[cfg(target_os = "linux")]
pub fn resident_bytes(pid: u32) -> Option<u64> {
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    statm_resident_bytes(&statm, u64::try_from(page).ok()?)
}

/// Resident bytes from the text of `/proc/<pid>/statm` (`size resident shared
/// text lib data dt`, in pages) and the page size.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn statm_resident_bytes(statm: &str, page_size: u64) -> Option<u64> {
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    (page_size > 0).then(|| pages * page_size)
}

#[cfg(target_os = "macos")]
pub fn resident_bytes(pid: u32) -> Option<u64> {
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    let n = unsafe {
        libc::proc_pidinfo(
            pid as libc::c_int,
            libc::PROC_PIDTASKINFO,
            0,
            &mut info as *mut _ as *mut libc::c_void,
            size,
        )
    };
    (n == size).then_some(info.pti_resident_size)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn resident_bytes(_pid: u32) -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn reads_the_resident_memory_of_this_process() {
        let bytes = resident_bytes(std::process::id()).expect("readable here");
        assert!(bytes > 1_000_000, "{bytes} bytes is implausibly small");
    }

    #[test]
    fn statm_is_read_as_resident_pages() {
        assert_eq!(
            statm_resident_bytes("2048 300 120 10 0 500 0\n", 4096),
            Some(300 * 4096)
        );
        assert_eq!(statm_resident_bytes("2048", 4096), None, "truncated");
        assert_eq!(statm_resident_bytes("", 4096), None);
        assert_eq!(statm_resident_bytes("2048 300 1", 0), None, "no page size");
    }

    /// A shell leading its own group, as an engine does, with a `sleep` it
    /// started in the background, as a run starts a program. Returns the
    /// shell and the sleep's pid.
    #[cfg(unix)]
    fn leader_with_a_child() -> (std::process::Child, u32) {
        use std::io::BufRead;
        use std::os::unix::process::CommandExt;
        let mut shell = std::process::Command::new("sh")
            .args(["-c", "sleep 600 & echo $!; wait"])
            .stdout(std::process::Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufReader::new(shell.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        (shell, line.trim().parse().unwrap())
    }

    /// Whether `pid` is gone within two seconds. A killed orphan is reaped by
    /// init, so it may answer for a moment as a zombie.
    #[cfg(unix)]
    fn gone(pid: u32) -> bool {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while std::time::Instant::now() < until {
            if !is_alive(pid) {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        false
    }

    #[cfg(unix)]
    #[test]
    fn terminating_an_engine_reaches_what_it_started() {
        let (mut shell, sleep) = leader_with_a_child();
        terminate(shell.id());
        shell.wait().unwrap();
        assert!(gone(sleep), "the program the engine started outlived it");
    }

    #[cfg(unix)]
    #[test]
    fn killing_an_engine_reaches_what_it_started() {
        let (mut shell, sleep) = leader_with_a_child();
        kill(shell.id());
        shell.wait().unwrap();
        assert!(gone(sleep));
    }

    #[cfg(unix)]
    #[test]
    fn leftovers_of_a_dead_engine_are_killed() {
        let (mut shell, sleep) = leader_with_a_child();
        // The engine dies alone, as an out-of-memory kill would take it.
        unsafe { libc::kill(shell.id() as libc::pid_t, libc::SIGKILL) };
        shell.wait().unwrap();
        assert!(
            is_alive(sleep),
            "the program outlives its engine until cleaned up"
        );
        kill_leftovers(shell.id());
        assert!(gone(sleep));
    }

    #[cfg(unix)]
    #[test]
    fn a_process_outside_a_group_of_its_own_is_signalled_alone() {
        // Started in this test's own group: a group signal would hit the test.
        let mut child = std::process::Command::new("sleep")
            .arg("600")
            .spawn()
            .unwrap();
        assert!(!leads_another_group(child.id() as libc::pid_t));
        kill(child.id());
        child.wait().unwrap();
        // Still here, so the group was not signalled.
    }

    #[cfg(unix)]
    #[test]
    fn this_process_group_is_never_signalled() {
        let own = unsafe { libc::getpgrp() };
        assert!(!leads_another_group(own));
        // kill_leftovers refuses it too; reaching here proves it.
        kill_leftovers(own as u32);
    }

    #[test]
    fn a_missing_process_has_none() {
        // Larger than any pid a test machine hands out.
        assert_eq!(resident_bytes(u32::MAX - 1), None);
    }
}
