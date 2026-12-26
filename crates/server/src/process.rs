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

/// Whether this process leads a process group, as an engine does.
#[cfg(unix)]
pub fn leads_own_group() -> bool {
    unsafe { libc::getpgrp() == libc::getpid() }
}

#[cfg(not(unix))]
pub fn leads_own_group() -> bool {
    false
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

/// The present on the clock [`started_since`] compares start times with: wall
/// time in microseconds on macOS, clock ticks since boot on Linux.
#[cfg(target_os = "macos")]
pub fn start_clock() -> i64 {
    cereyan_core::now_micros()
}

#[cfg(target_os = "linux")]
pub fn start_clock() -> i64 {
    let mut now: libc::timespec = unsafe { std::mem::zeroed() };
    let hz = unsafe {
        libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut now);
        libc::sysconf(libc::_SC_CLK_TCK)
    } as i64;
    now.tv_sec as i64 * hz + now.tv_nsec as i64 * hz / 1_000_000_000
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn start_clock() -> i64 {
    0
}

/// The processes of group `group` that started at or after `since` (from
/// [`start_clock`]) and still run. Zombies are left out. Empty where a group's
/// members cannot be listed.
#[cfg(target_os = "macos")]
pub fn started_since(group: u32, since: i64) -> Vec<u32> {
    let mut pids: Vec<libc::pid_t> = vec![0; 256];
    loop {
        let bytes = std::mem::size_of_val(pids.as_slice()) as libc::c_int;
        let n = unsafe {
            libc::proc_listpgrppids(group as libc::pid_t, pids.as_mut_ptr().cast(), bytes)
        };
        let n = usize::try_from(n).unwrap_or(0);
        // A full buffer may have left some out.
        if n < pids.len() {
            pids.truncate(n);
            break;
        }
        pids = vec![0; pids.len() * 2];
    }
    pids.into_iter()
        .filter(|&pid| {
            let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
            let n = unsafe {
                libc::proc_pidinfo(
                    pid,
                    libc::PROC_PIDTBSDINFO,
                    0,
                    &mut info as *mut _ as *mut libc::c_void,
                    size,
                )
            };
            let started = info.pbi_start_tvsec as i64 * 1_000_000 + info.pbi_start_tvusec as i64;
            n == size
                && info.pbi_pgid == group
                && info.pbi_status != libc::SZOMB
                && started >= since
        })
        .map(|pid| pid as u32)
        .collect()
}

#[cfg(target_os = "linux")]
pub fn started_since(group: u32, since: i64) -> Vec<u32> {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
        .filter(|pid| {
            std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .ok()
                .and_then(|stat| stat_group_and_start(&stat))
                .is_some_and(|(g, started)| g == group && started >= since)
        })
        .collect()
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn started_since(_group: u32, _since: i64) -> Vec<u32> {
    Vec::new()
}

/// The process group and start time (ticks since boot) in the text of
/// `/proc/<pid>/stat`, or `None` for a zombie. The program's name, in
/// brackets, may itself hold spaces and brackets.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn stat_group_and_start(stat: &str) -> Option<(u32, i64)> {
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    if matches!(*fields.first()?, "Z" | "X") {
        return None;
    }
    Some((fields.get(2)?.parse().ok()?, fields.get(19)?.parse().ok()?))
}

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

    #[test]
    fn stat_is_read_past_a_name_with_brackets() {
        let stat = "42 (a) b (c)) S 1 40 40 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 98765 0 0";
        assert_eq!(stat_group_and_start(stat), Some((40, 98765)));
        assert_eq!(stat_group_and_start(&stat.replace(") S ", ") Z ")), None);
        assert_eq!(stat_group_and_start("42 (a) S 1"), None);
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_group_lists_what_started_since() {
        let before = start_clock();
        let (mut shell, sleep) = leader_with_a_child();
        let listed = started_since(shell.id(), before);
        assert!(
            listed.contains(&sleep) && listed.contains(&shell.id()),
            "{listed:?}"
        );
        // Past the clock's resolution, nothing in the group is that new.
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(started_since(shell.id(), start_clock()).is_empty());
        kill(shell.id());
        // Dead and not yet waited for: a zombie is not running.
        assert!(gone(sleep));
        assert!(started_since(shell.id(), before).is_empty());
        shell.wait().unwrap();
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
