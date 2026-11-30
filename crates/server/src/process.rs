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

#[cfg(unix)]
pub fn terminate(pid: u32) {
    unsafe {
        libc::kill(pid as libc::pid_t, libc::SIGTERM);
    }
}

#[cfg(windows)]
pub fn terminate(pid: u32) {
    // Windows has no graceful signal; TerminateProcess after the grace period.
    kill(pid);
}

#[cfg(unix)]
pub fn kill(pid: u32) {
    unsafe {
        libc::kill(pid as libc::pid_t, libc::SIGKILL);
    }
}

#[cfg(windows)]
pub fn kill(pid: u32) {
    let _ = std::process::Command::new("taskkill")
        .args(["/PID", &pid.to_string(), "/F"])
        .output();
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

    #[test]
    fn a_missing_process_has_none() {
        // Larger than any pid a test machine hands out.
        assert_eq!(resident_bytes(u32::MAX - 1), None);
    }
}
