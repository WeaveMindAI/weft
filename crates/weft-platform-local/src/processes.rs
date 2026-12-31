//! The machine's processes, as the worker runner starts and stops them.
//!
//! The runner decides which worker to start, with what, and when to stop
//! it; every one of those decisions is tested against the fake here, and
//! only [`MachineProcesses`] touches the operating system.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;

use async_trait::async_trait;
use weft_process::worker::{WAIT_FOR_WORD_ENV, WORD};

/// One program to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Spawn {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    /// Its whole environment: nothing of the starter's own is passed on.
    pub env: BTreeMap<String, String>,
    /// Where everything it prints goes, stdout and stderr together,
    /// appended.
    pub log: PathBuf,
    /// Whether it does nothing until it hears weft's word
    /// ([`Spawned::word`]): a worker, which asks for it first
    /// (`weft_process::worker::name`).
    pub waits_for_word: bool,
}

/// How a process ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// It exited of its own, with this code.
    Code(i32),
    /// A signal ended it (killed from outside, out of memory).
    Signal(i32),
}

/// A process just started.
pub struct Spawned {
    pub pid: u32,
    /// `Some` once it ended.
    pub exit: tokio::sync::watch::Receiver<Option<Exit>>,
    /// Weft's word to go on, for one that waits for it.
    pub word: Option<Word>,
}

/// Weft's word that it wrote a process down, for the process to go on.
/// Dropped before it is given, by weft dying too, it ends the process.
pub struct Word(Box<dyn FnOnce() + Send>);

impl Word {
    pub fn give(self) {
        (self.0)()
    }
}

/// What a process is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// Stop when you can (`SIGTERM`), to the process alone: it winds its
    /// own work down, the programs it started among it. What is left of
    /// its group once it exited is the caller's to `Kill`, right after it
    /// saw it go, while the group's number is still the process's own.
    Term,
    /// Stop now (`SIGKILL`), to the process and every program it started
    /// (its process group, which [`Processes::spawn`] made its own), so
    /// nothing it ran outlives it.
    Kill,
}

#[async_trait]
pub trait Processes: Send + Sync {
    /// Start `spec` in a process group of its own, so a signal meant for
    /// weft's own process (a Ctrl+C in its terminal) never reaches it.
    fn spawn(&self, spec: &Spawn) -> anyhow::Result<Spawned>;

    /// Send `signal` to `pid`, a process [`Self::spawn`] started (a
    /// `Kill` to its process group with it). A process already gone is no
    /// error.
    fn signal(&self, pid: u32, signal: Signal) -> anyhow::Result<()>;

    /// When the process `pid` started, as a mark two processes that held
    /// the same pid one after the other never share; `None` when no
    /// process has it. What tells a worker an earlier life of weft started
    /// from a program that reused its pid since.
    async fn started(&self, pid: u32) -> anyhow::Result<Option<String>>;

    /// A loopback port nothing listens on right now.
    fn free_port(&self) -> anyhow::Result<u16>;

    /// The same for a worker to be asked on (`weft_process::ask`), over UDP.
    fn free_ask_port(&self) -> anyhow::Result<u16>;

    /// Whether another program holds the loopback port `port` right now:
    /// binding it there is refused as an address in use.
    fn port_taken(&self, port: u16) -> anyhow::Result<bool>;

    /// Whether any process is left in the process group whose leader was
    /// `pid` (a process [`Self::spawn`] started).
    fn group_left(&self, pid: u32) -> anyhow::Result<bool>;
}

/// How long a killed process group may take to be gone. `SIGKILL` cannot
/// be caught, so a group still there past this is stuck in the kernel,
/// and saying so beats starting its unit again on ports it still holds.
const KILLED_WITHIN: std::time::Duration = std::time::Duration::from_secs(5);

/// Kill the process group of `pid` ([`Signal::Kill`]) and answer once
/// none of it is left, so whatever starts next (the same unit again, on
/// its kept ports) never finds the killed one still holding them.
pub(crate) async fn kill_group(processes: &dyn Processes, pid: u32) -> anyhow::Result<()> {
    processes.signal(pid, Signal::Kill)?;
    let killed = std::time::Instant::now();
    while processes.group_left(pid)? {
        if killed.elapsed() >= KILLED_WITHIN {
            anyhow::bail!(
                "process group {pid} is still there {}s after it was killed; end it by hand with `kill -9 -- -{pid}` (as root, `sudo`, when part of it runs as another user)",
                KILLED_WITHIN.as_secs()
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Whether the process `pid` that started at the mark `started`
/// (`Processes::started`) still runs: its pid is held by that process,
/// not by one that took the pid since.
pub async fn runs(processes: &dyn Processes, pid: u32, started: &str) -> anyhow::Result<bool> {
    Ok(processes.started(pid).await?.as_deref() == Some(started))
}

/// Stop the process `pid` (started at the mark `started`) the way a
/// platform stops one: told to stop, given `grace` to exit on its own,
/// then its whole process group killed, whatever it started with it.
/// Answers whether it still ran when asked; one gone already (ended on its
/// own, or a pid another program took since) is sent nothing.
pub async fn stop(processes: &dyn Processes, pid: u32, started: &str, grace: std::time::Duration) -> anyhow::Result<bool> {
    if !runs(processes, pid, started).await? {
        return Ok(false);
    }
    processes.signal(pid, Signal::Term)?;
    let asked = std::time::Instant::now();
    while runs(processes, pid, started).await? && asked.elapsed() < grace {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    // Its process group, whether it exited within the grace or not: a
    // program it started can outlive it. Sent the moment it was seen gone
    // (or still there), so its group's number is still its own: one found
    // long dead above is never sent this.
    kill_group(processes, pid).await?;
    Ok(true)
}

/// Kill what is left of the process group of `pid`, a process
/// [`Processes::spawn`] started (at the mark `started`) that is gone: the
/// programs it started, which keep its group alive after it ended (a
/// child it never took down with it, because something killed it first).
/// Answers whether it sent anything.
///
/// The group's number is the gone process's pid, and the kernel never
/// hands out as a new pid a number a process group still holds. So while
/// no process has the pid, a group by that number can only be what is
/// left of the gone one, and killing it touches nothing else; once a
/// process has the pid again (whatever its mark), that group emptied
/// before the number was reused, nothing of the gone one is left in it,
/// and it is sent nothing. A process that still runs as `started` is not
/// gone, and is sent nothing either: stopping it is [`stop`]'s.
pub async fn kill_leftovers(processes: &dyn Processes, pid: u32, started: &str) -> anyhow::Result<bool> {
    match processes.started(pid).await? {
        None => {
            kill_group(processes, pid).await?;
            Ok(true)
        }
        Some(mark) if mark == started => anyhow::bail!("process {pid} still runs, so what it started is not left over: stop it instead"),
        Some(_) => Ok(false),
    }
}

/// The machine's own processes.
pub struct MachineProcesses;

#[async_trait]
impl Processes for MachineProcesses {
    fn spawn(&self, spec: &Spawn) -> anyhow::Result<Spawned> {
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&spec.log)
            .map_err(|e| anyhow::anyhow!("open {}: {e}", spec.log.display()))?;
        let both = log.try_clone().map_err(|e| anyhow::anyhow!("open {} twice: {e}", spec.log.display()))?;
        let mut command = tokio::process::Command::new(&spec.program);
        command.args(&spec.args).env_clear().envs(&spec.env).stdin(Stdio::null());
        if spec.waits_for_word {
            command.env(WAIT_FOR_WORD_ENV, "1").stdin(Stdio::piped());
        }
        let mut child = command
            .current_dir(&spec.cwd)
            .stdout(log)
            .stderr(both)
            .process_group(0)
            .spawn()
            .map_err(|e| anyhow::anyhow!("start {} in {}: {e}", spec.program.display(), spec.cwd.display()))?;
        let pid = child.id().ok_or_else(|| anyhow::anyhow!("{} ended before its pid could be read", spec.program.display()))?;
        let word = match child.stdin.take() {
            None => None,
            Some(pipe) => {
                let mut pipe = std::fs::File::from(pipe.into_owned_fd().map_err(|e| anyhow::anyhow!("open the pipe to process {pid}: {e}"))?);
                // A few bytes on an empty pipe: written at once. It fails
                // only on a process that ended already, which its exit says.
                Some(Word(Box::new(move || drop(std::io::Write::write_all(&mut pipe, WORD)))))
            }
        };
        let (tx, rx) = tokio::sync::watch::channel(None);
        let program = spec.program.clone();
        // Waited on for as long as it runs, so it never lingers as a zombie
        // and its end is known the moment it happens.
        tokio::spawn(async move {
            let exit = match child.wait().await {
                Ok(status) => exit_of(status),
                Err(e) => {
                    tracing::error!(target: "weft_platform_local::processes", pid, program = %program.display(), error = %e, "could not wait on a worker process");
                    Exit::Code(-1)
                }
            };
            let _ = tx.send(Some(exit));
        });
        Ok(Spawned { pid, exit: rx, word })
    }

    fn signal(&self, pid: u32, signal: Signal) -> anyhow::Result<()> {
        let pid = libc::pid_t::try_from(pid).map_err(|_| anyhow::anyhow!("pid {pid} is out of range"))?;
        // A negative pid is the process group whose leader `pid` is.
        let (to, number) = match signal {
            Signal::Term => (pid, libc::SIGTERM),
            Signal::Kill => (-pid, libc::SIGKILL),
        };
        // SAFETY: kill(2) takes plain integers and touches no memory of ours.
        if unsafe { libc::kill(to, number) } == 0 {
            return Ok(());
        }
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::ESRCH) {
            return Ok(());
        }
        anyhow::bail!("signal process {pid} ({signal:?}): {e}")
    }

    async fn started(&self, pid: u32) -> anyhow::Result<Option<String>> {
        started_mark(pid).await
    }

    fn free_port(&self) -> anyhow::Result<u16> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| anyhow::anyhow!("find a free loopback port: {e}"))?;
        Ok(listener.local_addr()?.port())
    }

    fn free_ask_port(&self) -> anyhow::Result<u16> {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").map_err(|e| anyhow::anyhow!("find a free loopback port: {e}"))?;
        Ok(socket.local_addr()?.port())
    }

    fn port_taken(&self, port: u16) -> anyhow::Result<bool> {
        loopback_taken(port)
    }

    fn group_left(&self, pid: u32) -> anyhow::Result<bool> {
        let group = libc::pid_t::try_from(pid).map_err(|_| anyhow::anyhow!("pid {pid} is out of range"))?;
        // Signal 0 sends nothing and only says whether the group exists.
        // SAFETY: kill(2) takes plain integers and touches no memory of ours.
        if unsafe { libc::kill(-group, 0) } == 0 {
            return Ok(true);
        }
        let e = std::io::Error::last_os_error();
        match e.raw_os_error() {
            Some(libc::ESRCH) => Ok(false),
            // Some of it is there, run by a user weft may not signal.
            Some(libc::EPERM) => Ok(true),
            _ => anyhow::bail!("look for process group {pid}: {e}"),
        }
    }
}

/// Whether the loopback port `port` is held right now: binding it is
/// refused as an address in use. The bind is let go at once.
fn loopback_taken(port: u16) -> anyhow::Result<bool> {
    match std::net::TcpListener::bind(("127.0.0.1", port)) {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => Ok(true),
        Err(e) => anyhow::bail!("bind loopback port {port}: {e}"),
    }
}

fn exit_of(status: std::process::ExitStatus) -> Exit {
    use std::os::unix::process::ExitStatusExt as _;
    match (status.code(), status.signal()) {
        (Some(code), _) => Exit::Code(code),
        (None, Some(signal)) => Exit::Signal(signal),
        (None, None) => Exit::Code(-1),
    }
}

/// The start time the kernel keeps for `pid` (`/proc/<pid>/stat`'s 22nd
/// field, in clock ticks since boot).
#[cfg(target_os = "linux")]
async fn started_mark(pid: u32) -> anyhow::Result<Option<String>> {
    let path = format!("/proc/{pid}/stat");
    let stat = match tokio::fs::read_to_string(&path).await {
        Ok(stat) => stat,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => anyhow::bail!("read {path}: {e}"),
    };
    Ok(Some(start_of_stat(&stat).ok_or_else(|| anyhow::anyhow!("{path} holds no start time: {stat:?}"))?.to_string()))
}

/// The start time `ps` prints for `pid` (macOS has no `/proc`).
#[cfg(not(target_os = "linux"))]
async fn started_mark(pid: u32) -> anyhow::Result<Option<String>> {
    started_by_ps(pid).await
}

/// The `ps` that prints when `pid` started: in UTC and in English whatever
/// the machine is set to, since a person who travels, or changes their
/// language, would otherwise change the mark of a process that still runs.
#[cfg_attr(target_os = "linux", allow(dead_code))]
fn ps_start(pid: u32) -> tokio::process::Command {
    let mut ps = tokio::process::Command::new("ps");
    ps.args(["-o", "lstart=", "-p", &pid.to_string()]).env("TZ", "UTC").env("LC_ALL", "C");
    ps
}

#[cfg_attr(target_os = "linux", allow(dead_code))]
async fn started_by_ps(pid: u32) -> anyhow::Result<Option<String>> {
    let out = ps_start(pid)
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e| anyhow::anyhow!("run `ps` to tell whether process {pid} is still the one weft started: {e}"))?;
    let printed = String::from_utf8_lossy(&out.stdout).trim().to_string();
    // `ps` exits 1 and prints nothing for a pid no process has.
    Ok((!printed.is_empty()).then_some(printed))
}

/// The 22nd field of a `/proc/<pid>/stat` line. The second field (the
/// program's name, in parentheses) may hold spaces and parentheses, so
/// the count starts after its last `)`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn start_of_stat(stat: &str) -> Option<&str> {
    let after_name = &stat[stat.rfind(')')? + 1..];
    // Fields 3 onwards; the start time is field 22.
    after_name.split_whitespace().nth(22 - 3)
}

#[cfg(test)]
pub mod fake {
    use super::*;
    use crate::worker_process::{answer_in_time, AskWorker, NoReply, ANSWER_WITHIN};
    use parking_lot::Mutex;
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use weft_process::ask::{Answer, Ask, NotTaken};
    use weft_process::worker::{ASK_KEY_ENV, ASK_LISTEN_ENV, NAME_ENV};

    /// How the next spawned process behaves.
    #[derive(Debug, Clone)]
    pub enum Behaviour {
        /// Serves `/_weft/healthz` on its `PORT`, and answers what weft
        /// asks a worker ([`AskWorker`]).
        Serves,
        /// Serves the same on the port its variable `0` holds.
        ServesOn(String),
        /// Runs, serving nothing, until a signal ends it.
        Runs,
        /// Prints `printed` to its log and ends with `exit` at once.
        Ends { printed: String, exit: Exit },
    }

    /// A dumb machine: every process lives in a map until a signal ends
    /// it, a serving one listens on its `PORT` for real, and what weft asks
    /// a worker is answered here with no socket in between.
    pub struct FakeProcesses {
        next_pid: Mutex<u32>,
        alive: Mutex<HashMap<u32, String>>,
        servers: Mutex<HashMap<u32, tokio::task::AbortHandle>>,
        /// What says each process ended.
        exits: Mutex<HashMap<u32, tokio::sync::watch::Sender<Option<Exit>>>>,
        /// The project's port of each process started as a front.
        fronts: Mutex<HashMap<u32, std::sync::Arc<FakeFront>>>,
        spawns: Mutex<Vec<Spawn>>,
        signals: Mutex<Vec<(u32, Signal)>>,
        behaviour: Mutex<Behaviour>,
        /// Pids that ignore `Signal::Term`.
        deaf: Mutex<HashSet<u32>>,
        /// Pids no signal can be sent to: `signal` fails.
        refusing: Mutex<HashSet<u32>>,
        /// Pids that listen and never answer.
        silent: Arc<Mutex<HashSet<u32>>>,
        /// Pids told to stop that finish their runs: they say so.
        draining: Mutex<HashSet<u32>>,
        /// For how many seconds a pid's nodes have held all its threads.
        threads_held: Mutex<HashMap<u32, u64>>,
        /// Pids that hear the next order about the project's port only
        /// after weft gave up on an answer.
        late: Mutex<HashSet<u32>>,
        /// The process weft asks at each address, and its key.
        asked_at: Mutex<HashMap<String, (u32, String)>>,
        next_ask_port: std::sync::atomic::AtomicU16,
        /// The ports the next worker is given, whoever has them.
        drawn_again: Mutex<Option<(u16, u16)>>,
        /// The pids still waiting for weft's word.
        waiting: Arc<Mutex<HashSet<u32>>>,
        /// How many looks at a killed pid's group still find it there, its
        /// ports held meanwhile.
        lingering: Mutex<HashMap<u32, u32>>,
        /// Told of every spawn, and of every signal.
        pub spawned: tokio::sync::Notify,
        pub signalled: tokio::sync::Notify,
        /// The fronts that offer the project's port, by the offer's id.
        offers: Arc<Mutex<HashMap<uuid::Uuid, Arc<FakeFront>>>>,
        /// Every offer ever made. The file it is made at stays, as when the
        /// worker that made it is killed.
        offered: Arc<Mutex<Vec<uuid::Uuid>>>,
        /// How many times a front closed the project's port.
        closed: Arc<std::sync::atomic::AtomicUsize>,
        /// Pids that never offer the port, and whether they leave the
        /// question unanswered.
        hands_nothing_over: Mutex<HashMap<u32, bool>>,
        /// Pids that die when told to receive the port.
        dies_when_offered: Mutex<HashSet<u32>>,
        /// Whether the next front started can never take the project's
        /// port.
        next_front_takes_nothing: std::sync::atomic::AtomicBool,
        /// What every serving process says it drives.
        pub driving: std::sync::Arc<std::sync::atomic::AtomicU64>,
        /// How many questions were asked, whatever came of them.
        pub questions: std::sync::atomic::AtomicUsize,
        /// The ports `free_port` handed out that no process listens on now,
        /// each still bound, so no other test on the machine is given one
        /// before a process of this fake takes it.
        reserved: Reserved,
        /// Ports a test listens on in place of this fake's processes.
        stand_ins: Mutex<HashSet<u16>>,
    }

    impl Default for FakeProcesses {
        fn default() -> Self {
            Self {
                next_pid: Mutex::new(1000),
                alive: Mutex::default(),
                servers: Mutex::default(),
                exits: Mutex::default(),
                fronts: Mutex::default(),
                spawns: Mutex::default(),
                signals: Mutex::default(),
                behaviour: Mutex::new(Behaviour::Serves),
                deaf: Mutex::default(),
                refusing: Mutex::default(),
                silent: Arc::default(),
                draining: Mutex::default(),
                threads_held: Mutex::default(),
                late: Mutex::default(),
                next_ask_port: std::sync::atomic::AtomicU16::new(1),
                drawn_again: Mutex::default(),
                waiting: Default::default(),
                asked_at: Mutex::default(),
                lingering: Mutex::default(),
                spawned: Default::default(),
                signalled: Default::default(),
                offers: Arc::default(),
                offered: Arc::default(),
                closed: Arc::default(),
                hands_nothing_over: Mutex::default(),
                dies_when_offered: Mutex::default(),
                next_front_takes_nothing: Default::default(),
                driving: Default::default(),
                questions: Default::default(),
                reserved: Reserved::default(),
                stand_ins: Mutex::default(),
            }
        }
    }

    impl FakeProcesses {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn behave(&self, behaviour: Behaviour) {
            *self.behaviour.lock() = behaviour;
        }

        /// A process this fake did not start (an earlier life's worker).
        pub fn running(&self, pid: u32, started: &str) {
            self.alive.lock().insert(pid, started.to_string());
        }

        /// The test listens on `port` in place of this fake's processes
        /// (to answer a readiness check itself): never taken by another
        /// program.
        pub fn stand_in_on(&self, port: u16) {
            self.stand_ins.lock().insert(port);
        }

        /// How many times the project's port was offered, and at how many of
        /// those the file it was offered at is still there.
        pub fn offered_and_left(&self) -> (usize, usize) {
            let offered = self.offered.lock();
            (offered.len(), offered.iter().filter(|at| weft_process::ask::meeting_at(**at).exists()).count())
        }

        /// `pid` ignores being told to stop.
        pub fn deaf(&self, pid: u32) {
            self.deaf.lock().insert(pid);
        }

        /// Signalling `pid` fails.
        pub fn refusing(&self, pid: u32) {
            self.refusing.lock().insert(pid);
        }

        pub fn is_alive(&self, pid: u32) -> bool {
            self.alive.lock().contains_key(&pid)
        }

        pub fn spawns(&self) -> Vec<Spawn> {
            self.spawns.lock().clone()
        }

        pub fn signals(&self) -> Vec<(u32, Signal)> {
            self.signals.lock().clone()
        }

        /// The pids spawned so far, in order.
        pub fn pids(&self) -> Vec<u32> {
            (1000..*self.next_pid.lock()).collect()
        }

        fn end(&self, pid: u32) {
            self.alive.lock().remove(&pid);
            if !self.lingering.lock().contains_key(&pid) {
                self.stop_serving(pid);
            }
            if let Some(exit) = self.exits.lock().remove(&pid) {
                let _ = exit.send(Some(Exit::Signal(9)));
            }
        }

        /// `pid` goes on running with nothing listening at its address.
        pub fn stop_serving(&self, pid: u32) {
            if let Some(server) = self.servers.lock().remove(&pid) {
                server.abort();
            }
            if let Some(front) = self.fronts.lock().remove(&pid) {
                front.close();
            }
        }

        /// Whether `pid`, started as a front, listens on the project's
        /// port now.
        pub fn holds_port(&self, pid: u32) -> bool {
            self.fronts.lock().get(&pid).is_some_and(|front| front.listening.lock().is_some())
        }

        /// `pid`, a front, no longer gives its port up when told to.
        pub fn keeps_port(&self, pid: u32) {
            if let Some(front) = self.fronts.lock().get(&pid) {
                front.gives_up.store(false, std::sync::atomic::Ordering::SeqCst);
            }
        }

        /// `pid`, a front, never hands its port over: it answers nothing to
        /// it when `silent`, the way a program an older weft built does,
        /// and says it cannot otherwise.
        pub fn hands_nothing_over(&self, pid: u32, silent: bool) {
            self.hands_nothing_over.lock().insert(pid, silent);
        }

        /// `pid` dies the moment it is told to receive the port.
        pub fn dies_when_offered_the_port(&self, pid: u32) {
            self.dies_when_offered.lock().insert(pid);
        }

        /// How many times a front closed the project's port, however it
        /// did.
        pub fn closed_the_port(&self) -> usize {
            self.closed.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// `pid` goes on listening and answers nothing from now on, the
        /// way a hung worker does.
        pub fn goes_silent(&self, pid: u32) {
            self.silent.lock().insert(pid);
        }

        /// `pid`, silent until now, answers again.
        pub fn speaks_again(&self, pid: u32) {
            self.silent.lock().remove(&pid);
        }

        /// `pid` takes no new call and finishes its runs, saying so: the
        /// project's port is closed.
        pub fn drains(&self, pid: u32) {
            self.draining.lock().insert(pid);
            if let Some(front) = self.fronts.lock().get(&pid) {
                front.close();
            }
        }

        /// Killed, `pid` is still there, and holds its ports, for the next
        /// `looks` at its group.
        pub fn lingers(&self, pid: u32, looks: u32) {
            self.lingering.lock().insert(pid, looks);
        }

        /// The next front started answers that another program holds the
        /// project's port whenever it is told to take it.
        pub fn next_front_takes_nothing(&self) {
            self.next_front_takes_nothing.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        /// `pid`'s nodes have held every one of its threads for `secs`.
        pub fn holds_its_threads(&self, pid: u32, secs: u64) {
            self.threads_held.lock().insert(pid, secs);
        }

        /// `pid` is held up at the next order about the project's port: it
        /// carries it out only a while after weft stopped waiting for the
        /// answer, and answers nothing until then.
        pub fn hears_late(&self, pid: u32) {
            self.late.lock().insert(pid);
        }

        /// The next worker is given the ports `pid` was, as if it had not
        /// listened on them yet.
        pub fn draws_the_ports_of(&self, pid: u32) {
            let env = &self.spawns.lock()[(pid - 1000) as usize].env;
            let asked: std::net::SocketAddr = env[ASK_LISTEN_ENV].parse().unwrap();
            *self.drawn_again.lock() = Some((env["PORT"].parse().unwrap(), asked.port()));
        }

        /// The name `pid`'s lease is under, which weft gave it.
        pub fn replica_of(&self, pid: u32) -> String {
            self.spawns.lock()[(pid - 1000) as usize].env[NAME_ENV].clone()
        }

        fn answer_of(&self, pid: u32, not_taken: Option<NotTaken>) -> Answer {
            Answer {
                driving: self.driving.load(std::sync::atomic::Ordering::SeqCst),
                stopping: self.draining.lock().contains(&pid),
                holds_port: self.holds_port(pid),
                threads_held_secs: self.threads_held.lock().get(&pid).copied().unwrap_or(0),
                not_taken,
            }
        }
    }

    #[async_trait]
    impl AskWorker for FakeProcesses {
        async fn ask(&self, address: &str, key: &str, ask: Ask) -> Result<Answer, NoReply> {
            self.questions.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::task::yield_now().await;
            let there = self.asked_at.lock().get(address).cloned();
            let (pid, its_key) = there.filter(|(pid, _)| self.servers.lock().contains_key(pid) && !self.waiting.lock().contains(pid)).ok_or(NoReply::Refused)?;
            let front = self.fronts.lock().get(&pid).cloned();
            if matches!(ask, Ask::ReceivePort(_)) && self.dies_when_offered.lock().contains(&pid) {
                self.end(pid);
                return Err(NoReply::Refused);
            }
            if matches!(ask, Ask::OfferPort(_)) {
                let hands_nothing_over = self.hands_nothing_over.lock().get(&pid).copied();
                match hands_nothing_over {
                    Some(true) => return answer_in_time(std::future::pending()).await,
                    Some(false) => return Ok(self.answer_of(pid, Some(NotTaken::failed("no file left to open")))),
                    None => {}
                }
            }
            let (offers, offered) = (self.offers.clone(), self.offered.clone());
            let order = move || match (ask, &front) {
                (Ask::HowAreYou, _) | (Ask::GiveUpPort, None) => None,
                (Ask::GiveUpPort, Some(front)) => {
                    front.release();
                    None
                }
                (Ask::TakePort | Ask::OfferPort(_) | Ask::ReceivePort(_), None) => Some(NotTaken::failed("no front")),
                (Ask::TakePort, Some(front)) => front.take(),
                (Ask::OfferPort(at), Some(front)) => {
                    if !front.offers() {
                        return Some(NotTaken::failed("it does not hold the project's port"));
                    }
                    std::fs::write(weft_process::ask::meeting_at(at), "").unwrap();
                    offered.lock().push(at);
                    offers.lock().insert(at, front.clone());
                    None
                }
                (Ask::ReceivePort(at), Some(front)) => {
                    let offer = offers.lock().remove(&at);
                    match offer {
                        Some(old) => front.receive(&old),
                        None => Some(NotTaken::failed("nobody offers the project's port")),
                    }
                }
            };
            if ask != Ask::HowAreYou && self.late.lock().remove(&pid) {
                let silent = self.silent.clone();
                silent.lock().insert(pid);
                tokio::spawn(async move {
                    tokio::time::sleep(ANSWER_WITHIN + std::time::Duration::from_secs(1)).await;
                    order();
                    silent.lock().remove(&pid);
                });
                return answer_in_time(std::future::pending()).await;
            }
            answer_in_time(async {
                // Another's question gets no answer, nor does any while it
                // is silent.
                while its_key != key || self.silent.lock().contains(&pid) {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                let not_taken = order();
                Ok(self.answer_of(pid, not_taken))
            })
            .await
        }
    }

    /// No test leaves a file behind: an offer made late, after weft gave up
    /// on it, still has its own, which a real worker removes itself.
    impl Drop for FakeProcesses {
        fn drop(&mut self) {
            for at in self.offered.lock().iter() {
                let _ = std::fs::remove_file(weft_process::ask::meeting_at(*at));
            }
        }
    }

    type Reserved = Arc<Mutex<HashMap<u16, std::net::TcpListener>>>;

    /// The project's port of a fake front: not held as it starts, held
    /// by a listener that takes no call once taken, and given up the way
    /// a worker does it (`weft_engine::front_port`).
    pub struct FakeFront {
        addr: std::net::SocketAddr,
        listening: Mutex<Option<std::net::TcpListener>>,
        /// Where the port is taken from, and goes back to when closed.
        reserved: Reserved,
        /// Counts the times it was closed.
        closed: Arc<std::sync::atomic::AtomicUsize>,
        gives_up: std::sync::atomic::AtomicBool,
        takes: bool,
    }

    impl FakeFront {
        fn close(&self) {
            if let Some(listener) = self.listening.lock().take() {
                self.closed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.reserved.lock().insert(self.addr.port(), listener);
            }
        }

        /// Whether it has the port to hand over, and does.
        fn offers(&self) -> bool {
            self.gives_up.load(std::sync::atomic::Ordering::SeqCst) && self.listening.lock().is_some()
        }

        /// Take the port `old` hands over, still open.
        fn receive(&self, old: &FakeFront) -> Option<NotTaken> {
            if !self.takes {
                return Some(NotTaken::failed("it takes nothing"));
            }
            let listener = old.listening.lock().take();
            let received = listener.is_some();
            *self.listening.lock() = listener;
            (!received).then(|| NotTaken::failed("the project's port did not come"))
        }

        fn release(&self) {
            if self.gives_up.load(std::sync::atomic::Ordering::SeqCst) {
                self.close();
            }
        }

        fn take(&self) -> Option<NotTaken> {
            let mut listening = self.listening.lock();
            if listening.is_some() {
                return None;
            }
            if !self.takes {
                return Some(NotTaken::HeldElsewhere);
            }
            let reserved = self.reserved.lock().remove(&self.addr.port());
            *listening = reserved.or_else(|| std::net::TcpListener::bind(self.addr).ok());
            listening.is_none().then_some(NotTaken::HeldElsewhere)
        }
    }

    #[async_trait]
    impl Processes for FakeProcesses {
        fn spawn(&self, spec: &Spawn) -> anyhow::Result<Spawned> {
            self.spawns.lock().push(spec.clone());
            self.spawned.notify_one();
            let pid = {
                let mut next = self.next_pid.lock();
                *next += 1;
                *next - 1
            };
            let (tx, rx) = tokio::sync::watch::channel(None);
            let word = spec.waits_for_word.then(|| {
                self.waiting.lock().insert(pid);
                let waiting = self.waiting.clone();
                Word(Box::new(move || {
                    waiting.lock().remove(&pid);
                }))
            });
            match self.behaviour.lock().clone() {
                Behaviour::Ends { printed, exit } => {
                    std::fs::write(&spec.log, printed)?;
                    tx.send(Some(exit)).unwrap();
                }
                Behaviour::Runs => {
                    self.alive.lock().insert(pid, format!("t{pid}"));
                    self.exits.lock().insert(pid, tx);
                }
                behaviour @ (Behaviour::Serves | Behaviour::ServesOn(_)) => {
                    // A front is told the project's address and takes
                    // the port once weft says so.
                    let front = match spec.env.get(weft_process::worker::FRONT_LISTEN_ENV) {
                        None => None,
                        Some(addr) => {
                            let addr: std::net::SocketAddr = addr.parse()?;
                            Some(std::sync::Arc::new(FakeFront {
                                addr,
                                listening: Mutex::new(None),
                                reserved: self.reserved.clone(),
                                closed: self.closed.clone(),
                                gives_up: std::sync::atomic::AtomicBool::new(true),
                                takes: !self.next_front_takes_nothing.swap(false, std::sync::atomic::Ordering::SeqCst),
                            }))
                        }
                    };
                    self.alive.lock().insert(pid, format!("t{pid}"));
                    let variable = match &behaviour {
                        Behaviour::ServesOn(variable) => variable.as_str(),
                        _ => "PORT",
                    };
                    let port: u16 = spec.env[variable].parse()?;
                    if spec.waits_for_word && self.asked_at.lock().contains_key(&spec.env[ASK_LISTEN_ENV]) {
                        // Another has its port: it ends like a real one,
                        // a moment after weft began to ask.
                        std::fs::write(&spec.log, format!("{} 127.0.0.1:{port}\n", weft_process::WORKER_PORT_TAKEN_LINE))?;
                        tokio::spawn(async move {
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            let _ = tx.send(Some(Exit::Code(weft_process::WORKER_PORT_TAKEN_EXIT)));
                        });
                        self.alive.lock().remove(&pid);
                        return Ok(Spawned { pid, exit: rx, word });
                    }
                    let reserved = self.reserved.lock().remove(&port);
                    let listener = match reserved {
                        Some(listener) => listener,
                        None => std::net::TcpListener::bind(("127.0.0.1", port))?,
                    };
                    listener.set_nonblocking(true)?;
                    if let Some(addr) = spec.env.get(ASK_LISTEN_ENV) {
                        self.asked_at.lock().insert(addr.clone(), (pid, spec.env[ASK_KEY_ENV].clone()));
                    }
                    let app = axum::Router::new().route("/_weft/healthz", axum::routing::get(|| async { axum::http::StatusCode::OK }));
                    let server = tokio::spawn(async move {
                        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                        axum::serve(listener, app).await.unwrap();
                    });
                    self.servers.lock().insert(pid, server.abort_handle());
                    self.exits.lock().insert(pid, tx);
                    if let Some(front) = front {
                        self.fronts.lock().insert(pid, front);
                    }
                }
            }
            Ok(Spawned { pid, exit: rx, word })
        }

        fn signal(&self, pid: u32, signal: Signal) -> anyhow::Result<()> {
            if self.refusing.lock().contains(&pid) {
                anyhow::bail!("signal process {pid} ({signal:?}): operation not permitted");
            }
            self.signals.lock().push((pid, signal));
            self.signalled.notify_one();
            if signal == Signal::Kill || !self.deaf.lock().contains(&pid) {
                self.end(pid);
            }
            Ok(())
        }

        async fn started(&self, pid: u32) -> anyhow::Result<Option<String>> {
            // A turn for the runtime, so the server of a process that just
            // ended lets go of its port before anything binds it again.
            tokio::task::yield_now().await;
            Ok(self.alive.lock().get(&pid).cloned())
        }

        /// Counted up, since nothing is ever bound on one here.
        fn free_ask_port(&self) -> anyhow::Result<u16> {
            if let Some((_, asked)) = self.drawn_again.lock().take() {
                return Ok(asked);
            }
            Ok(self.next_ask_port.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
        }

        fn free_port(&self) -> anyhow::Result<u16> {
            if let Some((calls, _)) = *self.drawn_again.lock() {
                return Ok(calls);
            }
            let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
            let port = listener.local_addr()?.port();
            self.reserved.lock().insert(port, listener);
            Ok(port)
        }

        /// A port this fake handed out is its own until a process serves
        /// on it, and one a test stands in on is its processes', neither
        /// taken; any other is the machine's say.
        fn port_taken(&self, port: u16) -> anyhow::Result<bool> {
            if self.reserved.lock().contains_key(&port) || self.stand_ins.lock().contains(&port) {
                return Ok(false);
            }
            super::loopback_taken(port)
        }

        /// A process of this fake is its whole group, gone once it ended,
        /// or a few looks later ([`Self::lingers`]).
        fn group_left(&self, pid: u32) -> anyhow::Result<bool> {
            if let Some(looks) = self.lingering.lock().get_mut(&pid) {
                if *looks > 0 {
                    *looks -= 1;
                    return Ok(true);
                }
            }
            if self.lingering.lock().remove(&pid).is_some() {
                self.stop_serving(pid);
            }
            Ok(self.alive.lock().contains_key(&pid))
        }
    }

    /// The ports a process unit keeps come from the same machine, held
    /// the same way until its process serves on one.
    impl crate::kept_ports::PickPorts for FakeProcesses {
        fn turn(&self) -> anyhow::Result<Box<dyn crate::kept_ports::Turn + '_>> {
            Ok(Box::new(self))
        }
    }

    impl crate::kept_ports::Turn for &FakeProcesses {
        fn free_port(&self, besides: &[u16]) -> anyhow::Result<u16> {
            loop {
                let port = Processes::free_port(*self)?;
                if !besides.contains(&port) {
                    return Ok(port);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_start_time_is_read_past_a_name_holding_spaces_and_parentheses() {
        let stat = "4242 (my (odd) prog) S 1 4242 4242 0 -1 4194304 100 0 0 0 1 2 0 0 20 0 1 0 98765 1000 50";
        assert_eq!(start_of_stat(stat), Some("98765"));
        assert_eq!(start_of_stat("4242 (cut"), None);
    }

    /// This process's own mark is there and stays the same; a pid no
    /// process has is `None`.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_live_process_has_a_steady_mark() {
        let me = std::process::id();
        let mark = MachineProcesses.started(me).await.unwrap();
        assert!(mark.is_some());
        assert_eq!(MachineProcesses.started(me).await.unwrap(), mark);
        assert_eq!(MachineProcesses.started(u32::MAX / 2).await.unwrap(), None);
    }

    /// The mark `ps` gives is the start in UTC, whatever time zone and
    /// language this machine is set to.
    #[tokio::test]
    async fn the_mark_of_ps_does_not_follow_the_machines_time_zone() {
        let set: Vec<_> = ps_start(1).as_std().get_envs().map(|(name, value)| (name.to_owned(), value.map(|v| v.to_owned()))).collect();
        assert_eq!(set, [("LC_ALL".into(), Some("C".into())), ("TZ".into(), Some("UTC".into()))]);
        let mark = started_by_ps(std::process::id()).await.unwrap().expect("this process runs");
        let started = chrono::NaiveDateTime::parse_from_str(&mark, "%a %b %e %H:%M:%S %Y").expect("English, whatever the machine speaks");
        let ago = chrono::Utc::now().naive_utc() - started;
        assert!((-5..600).contains(&ago.num_seconds()), "{mark} is not the start of a test that just began, in UTC");
        assert_eq!(started_by_ps(u32::MAX / 2).await.unwrap(), None);
    }

    /// A stop answers only once the whole group is gone, the program its
    /// process started included, so nothing of it still holds a port the
    /// next start binds.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_stop_answers_once_nothing_of_the_group_is_left() {
        let dir = tempfile::tempdir().unwrap();
        let spec = Spawn {
            program: PathBuf::from("/bin/sh"),
            // The shell ignores the stop it is told, and leaves a child of
            // its own in the group.
            args: vec!["-c".into(), "trap '' TERM; sleep 30 & wait".into()],
            cwd: dir.path().to_path_buf(),
            env: BTreeMap::from([("PATH".to_string(), "/bin:/usr/bin".to_string())]),
            log: dir.path().join("log"),
            waits_for_word: false,
        };
        let spawned = MachineProcesses.spawn(&spec).unwrap();
        let started = MachineProcesses.started(spawned.pid).await.unwrap().unwrap();
        assert!(MachineProcesses.group_left(spawned.pid).unwrap());
        assert!(stop(&MachineProcesses, spawned.pid, &started, std::time::Duration::from_millis(100)).await.unwrap());
        assert!(!MachineProcesses.group_left(spawned.pid).unwrap(), "the shell's sleep went with it");
    }
}
