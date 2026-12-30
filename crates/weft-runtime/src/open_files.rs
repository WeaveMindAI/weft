//! How many files this process may have open at once.
//!
//! Every connection is a file: each database connection of the pools, and
//! two for every call the runtime carries to a worker (the caller's and
//! the worker's). A shell or a service manager starts a process with a
//! low limit it is allowed to raise itself (the soft one; launchd's
//! default is 256), so the runtime raises its own as it starts: to what
//! weft asks a service manager for (`RUNTIME_OPEN_FILES`), or to the most
//! the machine lets it when that is lower, and never to a hard limit of
//! millions for its own sake. The workers it starts inherit it.
//! When even that is below what its database pools and a modest number of
//! calls need, it refuses to start and says how to raise it, since a
//! runtime that runs out of files fails calls at random.

/// How many open files the runtime wants besides its database
/// connections: its listeners, its log, and about 250 calls carried to
/// workers at once (two files each).
pub const BESIDE_THE_DATABASE: u64 = 512;

/// The fewest open files a runtime holding `database_connections` starts
/// with.
pub fn needed(database_connections: u32) -> u64 {
    u64::from(database_connections) + BESIDE_THE_DATABASE
}

/// The limit a runtime holding `database_connections` asks for.
fn wanted(database_connections: u32) -> u64 {
    weft_core::install::RUNTIME_OPEN_FILES.max(needed(database_connections))
}

/// What the machine allows this process: the limit in force, and the most
/// the process may raise it to itself (`None` for no bound).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub soft: Option<u64>,
    pub hard: Option<u64>,
}

/// The limit to set: `wanted`, never above the hard one nor above `cap`
/// (what the system lets any one process open, where it says), and never
/// below the one in force (no bound stays no bound).
pub fn target(limits: Limits, cap: Option<u64>, wanted: u64) -> Option<u64> {
    let soft = limits.soft?;
    let most = [limits.hard, cap].into_iter().flatten().fold(wanted, u64::min);
    Some(most.max(soft))
}

/// Why a runtime allowed `limit` open files cannot start when it needs
/// `needed`, of which `database_connections` are its database pools';
/// `None` when it can.
pub fn refusal(limit: Option<u64>, database_connections: u32) -> Option<String> {
    let needed = needed(database_connections);
    let limit = limit.filter(|limit| *limit < needed)?;
    Some(format!(
        "this machine lets weft's runtime open {limit} files at once, and it needs at least {needed}: {database_connections} for its \
         database connections and {BESIDE_THE_DATABASE} for the calls it carries to workers. Raise the limit where the runtime is \
         started, then start it again: `ulimit -n {needed}` in the shell that starts it, `LimitNOFILE=` in its systemd unit, or \
         `SoftResourceLimits` (`NumberOfFiles`) in its launchd job. A systemd unit `./setup.sh` writes already \
         asks for {wanted}; when the machine itself allows fewer, raise that first (`ulimit -Hn` shows it, \
         `/etc/security/limits.conf` or `sysctl kern.maxfilesperproc` sets it)",
        wanted = weft_core::install::RUNTIME_OPEN_FILES
    ))
}

/// Raise this process's limit to what the runtime asks for
/// (`RUNTIME_OPEN_FILES`, or what its pools need when that is more), as
/// far as the machine lets it, and refuse to go on below what
/// `database_connections` pool connections need. Answers the limit now in
/// force (`None` for no bound).
pub fn settle(database_connections: u32) -> anyhow::Result<Option<u64>> {
    let limits = read()?;
    let wanted = target(limits, system_cap(), wanted(database_connections));
    if wanted != limits.soft {
        set(wanted, limits.hard)?;
    }
    let now = read()?.soft;
    if let Some(why) = refusal(now, database_connections) {
        anyhow::bail!("{why}");
    }
    tracing::info!(target: "weft_runtime", open_files = ?now, was = ?limits.soft, "the most files this process may have open at once");
    Ok(now)
}

fn bound(value: libc::rlim_t) -> Option<u64> {
    (value != libc::RLIM_INFINITY).then_some(value)
}

fn read() -> anyhow::Result<Limits> {
    let mut now = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: `getrlimit` writes one `rlimit` into the place it is given.
    let read = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut now) };
    anyhow::ensure!(read == 0, "read this process's open-files limit: {}", std::io::Error::last_os_error());
    Ok(Limits { soft: bound(now.rlim_cur), hard: bound(now.rlim_max) })
}

fn set(soft: Option<u64>, hard: Option<u64>) -> anyhow::Result<()> {
    let raw = |value: Option<u64>| value.map_or(libc::RLIM_INFINITY, |value| value as libc::rlim_t);
    let wanted = libc::rlimit { rlim_cur: raw(soft), rlim_max: raw(hard) };
    // SAFETY: `setrlimit` reads the one `rlimit` it is given.
    let set = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &wanted) };
    anyhow::ensure!(set == 0, "raise this process's open-files limit to {soft:?}: {}", std::io::Error::last_os_error());
    Ok(())
}

/// The most files the system lets any one process open, where it says so
/// apart from the hard limit: macOS refuses a limit above
/// `kern.maxfilesperproc`, whatever the hard limit reads.
#[cfg(target_os = "macos")]
fn system_cap() -> Option<u64> {
    let mut value: libc::c_int = 0;
    let mut size = std::mem::size_of::<libc::c_int>() as libc::size_t;
    // SAFETY: `sysctlbyname` writes at most `size` bytes into `value`, an
    // int, which is what this name holds; nothing is set.
    let read = unsafe {
        libc::sysctlbyname(c"kern.maxfilesperproc".as_ptr(), (&mut value as *mut libc::c_int).cast(), &mut size, std::ptr::null_mut(), 0)
    };
    (read == 0 && value > 0).then_some(value as u64)
}

#[cfg(not(target_os = "macos"))]
fn system_cap() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_limit_goes_to_what_weft_asks_for_or_the_most_the_machine_allows() {
        let limits = |soft, hard| Limits { soft, hard };
        let wanted = 65_536;
        assert_eq!(target(limits(Some(256), Some(1_073_741_816)), None, wanted), Some(65_536), "what weft asks for, never the hard limit for its own sake");
        assert_eq!(target(limits(Some(256), None), None, wanted), Some(65_536));
        assert_eq!(target(limits(Some(256), None), Some(10_240), wanted), Some(10_240), "macOS: the system's own cap");
        assert_eq!(target(limits(Some(256), Some(4096)), Some(10_240), wanted), Some(4096));
        assert_eq!(target(limits(Some(200_000), Some(1_000_000)), Some(10_240), wanted), Some(200_000), "never lowered");
        assert_eq!(target(limits(None, None), Some(10_240), wanted), None, "no bound stays no bound");
    }

    #[test]
    fn a_limit_below_what_the_pools_need_is_refused_naming_the_way_out() {
        assert_eq!(refusal(None, 57), None);
        assert_eq!(refusal(Some(needed(57)), 57), None);
        let why = refusal(Some(256), 57).unwrap();
        for part in ["open 256 files", "at least 569", "57 for its database connections", "ulimit -n 569", "LimitNOFILE", "NumberOfFiles", "./setup.sh"] {
            assert!(why.contains(part), "missing `{part}`: {why}");
        }
    }

    /// The real thing, on this process: afterwards the limit in force is
    /// what weft asks for (or the most the machine allows), and never
    /// lower than before.
    #[test]
    fn this_process_is_raised_to_what_weft_asks_for() {
        let before = read().unwrap();
        let now = settle(0).unwrap();
        assert_eq!(now, target(before, system_cap(), wanted(0)));
        assert_eq!(read().unwrap().soft, now);
    }
}
