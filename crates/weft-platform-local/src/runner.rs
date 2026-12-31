//! Workers as processes on the machine.
//!
//! A worker is the project's compiled program (`<workers dir>/<binary
//! hash>/worker`, built on this machine by `images`), run as a plain
//! process in the project's folder, so its nodes reach the person's files
//! and programs the way anything else they run does. One process per
//! project, program and worker settings, started the first time weft
//! calls it and stopped once it has had nothing to do for the idle window
//! (`workerIdleStopSeconds`), unless the project keeps copies warm
//! (`workers.min_instances`). A change of settings or of program starts a
//! new one for the calls after it; the old one finishes what it drives and
//! goes once idle, the project's front included.
//!
//! The project's front (`Runner::front`: the program its callers reach)
//! listens on the project's own port, so a caller talks to the worker
//! with nothing of weft's in between. It is kept running for as long as it
//! is the front. It is a worker of its own, its name carrying the port
//! (`Workers::name_of`): a program that served calls on a loopback
//! port before it became the front keeps that worker, which finishes what
//! it runs and goes once idle, while the front starts beside it.
//!
//! A front starts without the project's port and takes it once it serves.
//! When another version becomes the front (`Runner::front`), the order is:
//! the new version's worker is up first, then the old front hands it the
//! port's listening socket itself ([`Workers::pass_port`]). The port is
//! never closed on the way, so none of the project's callers is refused,
//! and the old front keeps its runs and the calls it already holds. If the
//! new one goes away before it has the port, the old one never stopped
//! serving on it. Weft holds no socket itself: a port is open only while a
//! worker accepts on it, whichever life of the runtime started that worker.
//!
//! A front that cannot hand its port over (one an older weft built, one
//! with no file left to open, one listening on another address than the
//! install's now) closes it instead, and the new one opens it: callers are
//! refused for the instant between the two. If the new one cannot, the port
//! goes back to the old one. A version made the front again while its old
//! worker still runs has that worker take the port back, the same two ways.
//!
//! Every worker listens on a loopback port of its own, where weft reaches
//! it, the front included. Weft's own
//! endpoints answer only the project's worker key
//! (`weft_core::caller_token::worker_door_key`), which the worker derives
//! from the project secret it holds. The worker calls the broker with a
//! token the install signed for exactly its project.
//!
//! A worker's environment is exactly what the runner gives it: nothing of
//! the runtime's own passes on (its secrets above all) except the
//! machine's `PATH` and `HOME`, so a node finds the programs the person
//! has, the same ones the needs check found (`needs`). The worker still
//! runs as the person, so it can read whatever they can, the install's
//! `secrets.env` included. What it prints goes to
//! `<install dir>/workers/logs/<name>.log`.
//!
//! A restart of the runtime leaves its workers running to finish their
//! runs. The workers each life starts are written down
//! (`registry`, `<install dir>/workers/running.json`), so the next life
//! has the front among them hand the project's port over, tells them all to
//! stop (which hands back the runs that can pause and lets the others
//! finish), and forgets them once they are gone. The one with the port is
//! told last, once the port is with this life's front
//! ([`Workers::still_answers`]).
//!
//! A worker is written down before it starts, under the name its lease
//! will be under, and its process is added the moment it is there. It
//! waits for weft's word that this was done (`weft_process::worker::name`)
//! and ends without it, so no process ever runs that nothing would stop.
//! An entry goes only once the lease under that name is ended: while the
//! database refuses, the sweep tries again, and so does the next life.
//!
//! What a worker is doing has one answer, [`State`], whichever life
//! started it (`worker_process` has the table). So has the project's port:
//! a worker holds it when it says so, with every answer, and one that was
//! told to take it or give it up and did not answer may hold it or not
//! until it does. Whoever starts, stops,
//! kills or moves the port of a worker holds its slot's gate from the look
//! that decides it to the end, on a task of its own: a call waits on that
//! task, and one that goes away stops nothing.
//!
//! A call to a worker that serves pays for none of this ([`Workers::up`]):
//! no look at the worker, no lock held across a wait, no task, no query.
//! The runner hears a worker's process end the moment it does. A worker is
//! looked at ([`Workers::look`]) when a call got no answer from it, before
//! the next call goes to it, and on every sweep ([`Workers::tend`]). One
//! that gives no answer is asked again and again from then on
//! ([`Workers::watch`]), until it answers or is hung.
//!
//! Every stop is the same: the worker is told, and then it finishes its
//! runs however long they take. Weft kills a worker for one reason of its
//! own, that it is hung; the rest are asked for (its project removed, its
//! program deleted, the install stopped). One whose nodes never let go of
//! its threads is left alone, since a run may be computing: `weft status`
//! says which it is, and a new version takes its port all the same. A kill answers once the process
//! is gone, so what starts next finds the project's port free.
//!
//! One copy per project, program and settings serves every run: a laptop
//! has one machine, so `max_instances` changes nothing here, and
//! `concurrency` is the worker's own business.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use weft_process::identity::{mint_replica_id, Principal};
use tokio::time::Instant;
use weft_core::projects::StuckWorker;
use weft_platform_traits::{HeldWorkers, Patience, PortTaken, ProjectFolders, Runner, WorkerEndpoint, WorkerSettings, WorkerTarget, WorkerWontStart};
use weft_process::ask::{meeting_at, mint_key, Answer, Ask, NotTaken};
use weft_process::{worker, Clock, WORKER_PORT_TAKEN_EXIT, WORKER_PORT_TAKEN_LINE};

use crate::identity::LocalIdentity;
use crate::layout::InstallLayout;
use crate::processes::{Exit, Processes, Signal, Spawn};
use crate::registry::{self, Entry, Registry};
use crate::worker_process::{AskWorker, Here, NoReply, State, UdpAsk, Worker, ANSWER_WITHIN, HUNG_AFTER, MISSES_TO_HANG};

/// How long a started worker gets to answer that it is up. The
/// worker's own start is weft's code (the user's nodes run later, per
/// run), so a worker that does not answer by then is broken.
const START_DEADLINE: Duration = Duration::from_secs(120);

/// How long between two questions to a worker that is starting.
const ASK_AGAIN: Duration = Duration::from_millis(100);

/// How long this life's sweep leaves a front an earlier life started its
/// port, for this life's own to come up and be handed it. Past it, the
/// project has no front any more, or none that starts, and the old one is
/// told to stop like the others.
const HANDED_WITHIN: Duration = START_DEADLINE;

/// How long a worker a weft from before workers gave their port up started
/// gets to exit before it is killed ([`Workers::port_off`]).
const WORKER_STOP_GRACE: Duration = Duration::from_secs(10);

/// How many times a start draws its worker's ports before it fails: another
/// program, a start under way, or one of weft's own sockets can take one
/// between the draw and the worker opening it.
const PORT_DRAWS: u32 = 3;

/// How long a handover waits for the watch of a worker that gave no answer
/// about the project's port: long enough for it to answer or be found hung
/// ([`HUNG_AFTER`]) and killed.
const WATCH_OVER_WITHIN: Duration = Duration::from_secs(2 * HUNG_AFTER.as_secs());

/// How many of a worker's last lines an error about its start carries.
const LOG_TAIL_LINES: usize = 50;

/// A local worker's broker token never expires on its own: the process is
/// the credential's life, and rotating `WEFT_IDENTITY_KEY` revokes every
/// one at once.
const WORKER_TOKEN_LIFE_SECS: i64 = 100 * 365 * 24 * 3600;

/// What the runner needs besides the machine's processes.
#[derive(Clone)]
pub struct LocalRunnerConfig {
    /// The broker's address as a process on this machine reaches it
    /// (`InstallConfig::role_addresses(Vantage::Machine)`).
    pub broker_url: String,
    /// The install's caller-ticket secret, each project's own secret is
    /// derived from (`weft_core::caller_token::ProjectSecret`); a worker is
    /// given only its project's.
    pub install_secret: Vec<u8>,
    /// How long a worker with nothing to do stays up.
    pub idle_stop: Duration,
    /// The install's folders: its workers' logs, scratch folders and
    /// registry go in `InstallLayout::workers`.
    pub install: InstallLayout,
    /// Where the machine keeps weft's programs (`images::Program`): the
    /// workers, one folder per binary hash, and the node test servers,
    /// shared by every install.
    pub workers_dir: PathBuf,
    /// What a worker gets of the machine's own environment: its `PATH` and
    /// `HOME`, as the runtime has them.
    pub machine_env: BTreeMap<String, String>,
    /// The install's clock factor (`weft_core::time_scale`). Its workers
    /// run at it too: a worker's claim heartbeat and the broker's claim
    /// length are one protocol, and must agree.
    pub time_scale: f64,
    /// What the install allows at its public edge, which a worker's door
    /// holds its callers to.
    pub edge: weft_platform_traits::config::EdgeConfig,
    /// The address a project's own port opens on: the install's public
    /// port's.
    pub project_ip: std::net::IpAddr,
}

/// Lets go of the runs of a worker whose process is gone
/// (`weft_task_store::worker_door::process_gone`): its lease says whose
/// they are, and may hold them for days with nobody left to run them.
#[async_trait]
pub trait Leases: Send + Sync {
    async fn process_gone(&self, replica: &str) -> anyhow::Result<()>;
}

/// The leases of the install's database.
pub struct StoredLeases(pub weft_task_store::db::Pool);

#[async_trait]
impl Leases for StoredLeases {
    async fn process_gone(&self, replica: &str) -> anyhow::Result<()> {
        weft_task_store::worker_door::process_gone(&self.0, replica).await
    }
}

/// The install's workers, as weft asks for them ([`Runner`]). What a call
/// asks for is done by [`Workers`] on a task of its own that the caller
/// waits on ([`Self::carry`]), so a caller that goes away stops nothing
/// half done.
pub struct LocalRunner {
    workers: Arc<Workers>,
}

/// The install's worker processes, and everything done to them. Whatever
/// starts, stops, kills or moves a worker holds its slot's gate
/// ([`Workers::gate`]) from the look that decides it to the end.
struct Workers {
    processes: Arc<dyn Processes>,
    folders: Arc<dyn ProjectFolders>,
    identity: Arc<LocalIdentity>,
    clock: Arc<dyn Clock>,
    leases: Arc<dyn Leases>,
    asks: Arc<dyn AskWorker>,
    cfg: LocalRunnerConfig,
    registry: Registry,
    /// Every worker process this life and earlier ones started that is not
    /// known to be gone, or whose lease is still to be ended: what the
    /// registry's file holds.
    known: parking_lot::Mutex<Vec<Arc<Worker>>>,
    /// The ones written down there whose process is not there yet. Locked
    /// only with `known` held.
    starting: parking_lot::Mutex<Vec<Entry>>,
    /// The ones calls go to, by slot ([`Self::name_of`]).
    running: parking_lot::Mutex<HashMap<String, Arc<Worker>>>,
    /// The gate of each slot.
    gates: tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// One move of a project's port at a time. Whoever takes more than one
    /// gate holds its project's, so two never wait on each other's gates.
    handovers: tokio::sync::Mutex<HashMap<uuid::Uuid, Arc<tokio::sync::Mutex<()>>>>,
    /// This life of the runtime, on every worker it starts (its registry
    /// entry and its name), so a worker an earlier life left running is
    /// never taken for one of this life's (nor replaced by name while it
    /// finishes its runs).
    life: String,
    /// When this life began.
    began: std::time::Instant,
    /// Each project's front: what runs on its port.
    fronts: parking_lot::Mutex<HashMap<uuid::Uuid, Front>>,
    /// The slot of the worker each project's calls go to now
    /// ([`Self::keep_only_current_warm`]): only that one starts warm. A
    /// project not named here since this life began starts its workers
    /// as their settings say.
    current: parking_lot::Mutex<HashMap<uuid::Uuid, String>>,
}

/// What a project's callers reach: the program and settings, and on which
/// port (so a front that went down is started again). Its worker is the
/// one in the slot named for both (`Workers::name_of`), kept up however
/// idle.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Front {
    port: u16,
    target: WorkerTarget,
}

/// What a worker answered when told to take the project's port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Took {
    Yes,
    /// Another program holds it.
    HeldElsewhere,
}

/// What came of having a worker hand the project's port to another.
#[derive(Debug, PartialEq, Eq)]
enum Handed {
    Over,
    /// It has no port to hand over: it handed it over already, or closed it.
    NothingHeld,
    /// It has it, or may, and it did not go over, for this reason.
    Not(String),
}

/// Why a project's port did not move to its new version.
struct NotMoved {
    why: anyhow::Error,
    /// The worker the port may still be with.
    kept_by: Option<Arc<Worker>>,
}

/// Held for as long as a caller talks to the worker.
struct Hold {
    worker: Arc<Worker>,
    clock: Arc<dyn Clock>,
}

impl Drop for Hold {
    fn drop(&mut self) {
        *self.worker.last_used.lock() = self.clock.now();
        self.worker.holds.fetch_sub(1, Ordering::SeqCst);
    }
}

impl LocalRunner {
    /// A runner that knows the workers earlier lives left running (its
    /// registry, read here).
    pub fn new(
        processes: Arc<dyn Processes>,
        folders: Arc<dyn ProjectFolders>,
        identity: Arc<LocalIdentity>,
        clock: Arc<dyn Clock>,
        leases: Arc<dyn Leases>,
        cfg: LocalRunnerConfig,
    ) -> anyhow::Result<Self> {
        let registry = Registry::in_dir(&cfg.install.workers());
        let now = clock.now();
        let mut known = Vec::new();
        for entry in registry.load()? {
            match Worker::left_by_an_earlier_life(entry.clone(), now) {
                Some(worker) => known.push(Arc::new(worker)),
                // Out of the file at the next change of it.
                None => registry.remove_leftovers(&entry),
            }
        }
        let workers = Workers {
            processes,
            folders,
            identity,
            clock,
            leases,
            asks: Arc::new(UdpAsk::new()),
            cfg,
            registry,
            known: parking_lot::Mutex::new(known),
            starting: parking_lot::Mutex::default(),
            running: parking_lot::Mutex::default(),
            gates: tokio::sync::Mutex::default(),
            handovers: tokio::sync::Mutex::default(),
            life: random_hex(4),
            began: now,
            fronts: parking_lot::Mutex::default(),
            current: parking_lot::Mutex::default(),
        };
        Ok(Self { workers: Arc::new(workers) })
    }

    /// Do `work` on a task of its own and wait for it. A caller that stops
    /// waiting (its own client hung up) leaves the work running to its
    /// end: a worker is never left killed by halves, or started and known
    /// to nobody.
    async fn carry<T, Work>(&self, work: impl FnOnce(Arc<Workers>) -> Work) -> anyhow::Result<T>
    where
        T: Send + 'static,
        Work: std::future::Future<Output = anyhow::Result<T>> + Send + 'static,
    {
        match tokio::spawn(work(self.workers.clone())).await {
            Ok(done) => done,
            Err(e) => Err(anyhow::anyhow!("weft's own work on a worker broke off: {e}")),
        }
    }

    /// Look after every worker process weft started
    /// ([`Workers::sweep`]). Called on an interval by the process keeper.
    pub async fn sweep_idle(&self) -> anyhow::Result<()> {
        self.carry(|workers| async move { workers.sweep().await }).await
    }
}

impl Workers {
    /// The slot of this life's worker for `target` ([`worker_name`], then
    /// the life), and the project's `port` when it is the front: a worker
    /// that may hold the port is never the one that may not, so a program
    /// becoming the front starts its front beside the worker it had, never
    /// in its place.
    fn name_of(&self, target: &WorkerTarget, port: Option<u16>) -> String {
        let base = format!("{}-{}", worker_name(target.project, &target.image, &target.settings), self.life);
        match port {
            Some(port) => format!("{base}-front{port}"),
            None => base,
        }
    }

    /// The name of the next process in `slot`: the slot's own, unless a
    /// worker that left it still has that name. Logs and scratch folders
    /// go by process name, so two processes never share one.
    fn process_name(&self, slot: &str) -> String {
        let known = self.known.lock();
        let starting = self.starting.lock();
        let taken = |name: &str| known.iter().any(|w| w.entry.name == name) || starting.iter().any(|e| e.name == name);
        if !taken(slot) {
            return slot.to_string();
        }
        (2u32..).map(|n| format!("{slot}-{n}")).find(|name| !taken(name)).expect("a name no process has")
    }

    /// The slot of `front`'s worker.
    fn front_name(&self, front: &Front) -> String {
        self.name_of(&front.target, Some(front.port))
    }

    /// The project's port, when `target` is what its front runs.
    fn front_port(&self, target: &WorkerTarget) -> Option<u16> {
        self.fronts.lock().get(&target.project).filter(|front| front.target == *target).map(|front| front.port)
    }

    /// Keep warm only the worker `target`'s calls go to (its front, when
    /// `target` is what the front runs), and only when its settings ask
    /// for it: every other worker of the project, another program's,
    /// other settings', or the loopback copy of a program that became the
    /// front, finishes what it drives and goes once idle.
    fn keep_only_current_warm(&self, target: &WorkerTarget) {
        let name = self.name_of(target, self.front_port(target));
        // Held while every worker is decided, the way `started` decides one
        // that just started.
        let mut current = self.current.lock();
        current.insert(target.project, name.clone());
        let warm = target.settings.min_instances > 0;
        let project = worker_name_prefix(target.project);
        for (slot, worker) in self.running.lock().iter() {
            if slot.starts_with(&project) {
                worker.keep_warm.store(warm && *slot == name, Ordering::SeqCst);
            }
        }
    }

    /// A call on `worker`, one this life started.
    fn hold(&self, worker: &Arc<Worker>) -> WorkerEndpoint {
        worker.holds.fetch_add(1, Ordering::SeqCst);
        *worker.last_used.lock() = self.clock.now();
        let here = worker.here.as_ref().expect("calls go only to workers this life started");
        WorkerEndpoint {
            base_url: here.base_url.clone(),
            bearer: here.bearer.clone(),
            hold: Some(Box::new(Hold { worker: worker.clone(), clock: self.clock.clone() })),
        }
    }

    /// The worker for `target` with a call on it, when it runs and nothing
    /// said to look at it: what every call to a running worker takes, with
    /// no call to the worker, no query, no task and no wait behind another
    /// start. Held under the same lock the idle sweep lets a worker go
    /// under, so a worker is never stopped with a call just handed to it.
    fn up(&self, target: &WorkerTarget) -> Option<WorkerEndpoint> {
        let name = self.name_of(target, self.front_port(target));
        let running = self.running.lock();
        let worker = running.get(&name).filter(|worker| !worker.ended() && !worker.look.load(Ordering::SeqCst))?;
        Some(self.hold(worker))
    }

    /// The gate of `slot`, held: whoever holds it is the one doing
    /// anything to the slot's workers.
    async fn gate(&self, slot: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = self.gates.lock().await.entry(slot.to_string()).or_default().clone();
        gate.lock_owned().await
    }

    /// The gate of `slot`, unless somebody holds it.
    async fn gate_if_free(&self, slot: &str) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let gate = self.gates.lock().await.entry(slot.to_string()).or_default().clone();
        gate.try_lock_owned().ok()
    }

    /// The gates of every one of `slots`, held. Asked for only with the
    /// project's handover held ([`Self::handover_of`]).
    async fn gates_of(&self, slots: BTreeSet<String>) -> Vec<tokio::sync::OwnedMutexGuard<()>> {
        let mut held = Vec::with_capacity(slots.len());
        for slot in &slots {
            held.push(self.gate(slot).await);
        }
        held
    }

    /// The one move of `project`'s port at a time, held.
    async fn handover_of(&self, project: uuid::Uuid) -> tokio::sync::OwnedMutexGuard<()> {
        let handover = self.handovers.lock().await.entry(project).or_default().clone();
        handover.lock_owned().await
    }

    /// Every known worker of `project`.
    fn known_of(&self, project: uuid::Uuid) -> Vec<Arc<Worker>> {
        self.known.lock().iter().filter(|w| w.entry.project == project).cloned().collect()
    }

    /// Whether `worker`'s process still runs. This life hears its own
    /// end; an earlier life's pid is looked up ([`registry::still_runs`]).
    async fn runs(&self, worker: &Worker) -> anyhow::Result<bool> {
        match worker.here {
            None if !worker.gone() => registry::still_runs(self.processes.as_ref(), &worker.entry).await,
            _ => Ok(!worker.ended()),
        }
    }

    /// Ask `worker`, once, and note what it says.
    async fn ask(&self, worker: &Worker, ask: Ask) -> Result<Answer, NoReply> {
        let Some(address) = &worker.entry.address else {
            return Err(NoReply::NotAsked("the weft that started it is from before workers could be asked".to_string()));
        };
        worker.told(ask);
        let answer = self.asks.ask(address, &worker.entry.key, ask).await?;
        worker.heard(&answer);
        Ok(answer)
    }

    /// Ask `worker`, and have it watched when it gives no answer.
    async fn hear(self: &Arc<Self>, worker: &Arc<Worker>, ask: Ask) -> Result<Answer, NoReply> {
        let said = self.ask(worker, ask).await;
        if matches!(said, Err(NoReply::Refused | NoReply::Silent)) && worker.watch_begins() {
            let (workers, worker) = (self.clone(), worker.clone());
            tokio::spawn(async move {
                if let Err(e) = workers.watch(&worker).await {
                    tracing::warn!(
                        target: "weft_platform_local::runner",
                        worker = %worker.entry.name, pid = worker.pid, error = %format!("{e:#}"),
                        "could not end a worker that answers nothing; the next sweep looks at it again"
                    );
                }
                worker.watch_ended();
            });
        }
        said
    }

    /// Ask `worker`, which just left a question unanswered, until it
    /// answers one, is gone, or left [`MISSES_TO_HANG`] of them in a row
    /// unanswered: then it is hung, and killed. One question every
    /// [`ANSWER_WITHIN`], so that is [`HUNG_AFTER`] in all; the ones weft
    /// could not ask, or was held up for, count for nothing.
    async fn watch(&self, worker: &Arc<Worker>) -> anyhow::Result<()> {
        let answers = worker.answers.load(Ordering::SeqCst);
        // Whoever heard an answer meanwhile, a call's look or a sweep.
        let answered = || worker.answers.load(Ordering::SeqCst) != answers;
        let mut missed = 1;
        while missed < MISSES_TO_HANG {
            let asked = Instant::now();
            let said = self.ask(worker, Ask::HowAreYou).await;
            if answered() || !self.runs(worker).await? {
                return Ok(());
            }
            missed += u32::from(!matches!(said, Err(NoReply::NotAsked(_))));
            tokio::time::sleep_until(asked + ANSWER_WITHIN).await;
        }
        let _gate = self.gate(worker.slot()).await;
        if !answered() && self.runs(worker).await? {
            self.settle(worker, State::Hung).await?;
        }
        Ok(())
    }

    /// Look at `worker`: its [`State`] now.
    async fn look(self: &Arc<Self>, worker: &Arc<Worker>) -> anyhow::Result<State> {
        if !self.runs(worker).await? {
            return Ok(State::Gone);
        }
        let said = self.hear(worker, Ask::HowAreYou).await;
        // It may have ended while it was asked.
        if said.is_err() && !self.runs(worker).await? {
            return Ok(State::Gone);
        }
        Ok(State::of(&said, worker.leaving()))
    }

    /// Do what `state` asks of `worker` and say whether calls still go to
    /// it. One that takes none any more leaves its slot, so the next call
    /// starts another there: a draining one is left to finish, a hung one
    /// is killed, one that is gone is cleared away. One that could not be
    /// killed or cleared stays known, and the next sweep tries again.
    async fn settle(&self, worker: &Arc<Worker>, state: State) -> anyhow::Result<bool> {
        if matches!(state, State::Serving { .. } | State::Stuck) {
            return Ok(true);
        }
        let first = !worker.leaving();
        self.leave_slot(worker);
        let (name, pid) = (&worker.entry.name, worker.pid);
        match state {
            State::Serving { .. } | State::Stuck => unreachable!("answered above"),
            State::Draining => {
                if first {
                    tracing::info!(
                        target: "weft_platform_local::runner",
                        worker = %name, pid,
                        "a worker stopped taking calls and finishes what it runs; the next call starts another in its place"
                    );
                }
            }
            State::Hung => {
                tracing::warn!(
                    target: "weft_platform_local::runner",
                    worker = %name, pid, calls_on_it = worker.holds.load(Ordering::SeqCst),
                    last_lines = %log_tail(&self.registry.log_of(name)),
                    "a worker answered nothing for {}s, not even whether it is busy: it is killed, and its durable runs carry on in another",
                    HUNG_AFTER.as_secs()
                );
                self.kill(worker).await?;
            }
            State::Gone => self.clear(worker).await?,
        }
        Ok(false)
    }

    /// No call goes to `worker` any more.
    fn leave_slot(&self, worker: &Arc<Worker>) {
        let mut running = self.running.lock();
        if running.get(worker.slot()).is_some_and(|there| Arc::ptr_eq(there, worker)) {
            running.remove(worker.slot());
        }
        worker.leaving.store(true, Ordering::SeqCst);
    }

    /// Change what is known, and what is starting, and write it down.
    fn record(&self, change: impl FnOnce(&mut Vec<Arc<Worker>>, &mut Vec<Entry>)) -> anyhow::Result<()> {
        let mut known = self.known.lock();
        let mut starting = self.starting.lock();
        change(&mut known, &mut starting);
        let entries: Vec<Entry> = known.iter().map(|w| w.written()).chain(starting.iter().cloned()).collect();
        self.registry.save(&entries)
    }

    /// `worker`'s process is gone, with everything it started and left: end
    /// its lease, so that any run still down as its own is let go of now
    /// ([`Leases::process_gone`]), and forget it. While the database
    /// refuses, it stays known as gone, and the next sweep tries again.
    async fn forget(&self, worker: &Worker) -> anyhow::Result<()> {
        worker.gone.store(true, Ordering::SeqCst);
        if let Some(replica) = &worker.entry.replica {
            if let Err(e) = self.leases.process_gone(replica).await {
                tracing::warn!(
                    target: "weft_platform_local::runner",
                    worker = %worker.entry.name, error = %format!("{e:#}"),
                    "could not let go of the runs of a worker that is gone; the next sweep tries again"
                );
                return self.record(|_, _| ());
            }
        }
        self.record(|known, _| known.retain(|w| !std::ptr::eq(w.as_ref(), worker)))
    }

    /// Clear away `worker`, whose process ended: kill what it started and
    /// left behind, and forget it. One nobody told to stop crashed or was
    /// killed from outside: its log's last lines go to the runtime's log
    /// before the log goes with it.
    async fn clear(&self, worker: &Worker) -> anyhow::Result<()> {
        if !worker.gone() {
            crate::processes::kill_leftovers(self.processes.as_ref(), worker.pid, &worker.entry.started).await?;
            if !worker.stopping.load(Ordering::SeqCst) {
                tracing::warn!(
                    target: "weft_platform_local::runner",
                    worker = %worker.entry.name, last_lines = %log_tail(&self.registry.log_of(&worker.entry.name)),
                    "a worker ended on its own before weft stopped it"
                );
            }
            self.registry.remove_leftovers(&worker.entry);
        }
        self.forget(worker).await
    }

    /// Kill `worker` outright (the runs on it die with it), and forget it.
    /// Answers once its process is gone, with every program it started.
    async fn kill(&self, worker: &Worker) -> anyhow::Result<()> {
        if !worker.gone() {
            self.registry.kill_and_clear(self.processes.as_ref(), &worker.entry).await?;
        }
        self.forget(worker).await
    }

    /// Kill every one of `workers` (of `whose`), each tried whatever the
    /// others did; the ones that would not go are named with the command
    /// that stops them by hand.
    async fn kill_all(&self, workers: &[Arc<Worker>], whose: &str) -> anyhow::Result<()> {
        let mut left = Vec::new();
        for worker in workers {
            self.leave_slot(worker);
            if let Err(e) = self.kill(worker).await {
                left.push((worker.pid, format!("{}: {e:#}", worker.pid)));
            }
        }
        match by_hand(&left) {
            None => Ok(()),
            Some(said) => anyhow::bail!("could not kill the workers of {whose} {said}"),
        }
    }

    /// Tell `worker` to stop: it hands back the runs that can pause,
    /// finishes the others however long they take, and exits. Once is
    /// enough: a signal sent is never lost.
    fn tell_to_stop(&self, worker: &Worker) -> anyhow::Result<()> {
        self.processes.signal(worker.pid, Signal::Term)?;
        if !worker.stopping.swap(true, Ordering::SeqCst) && worker.here.is_none() {
            tracing::info!(
                target: "weft_platform_local::runner",
                worker = %worker.entry.name, pid = worker.pid,
                "a worker an earlier run of the runtime started is finishing its runs before it goes"
            );
        }
        Ok(())
    }

    /// Tell `worker`, a front, to take the project's port.
    async fn take_port(self: &Arc<Self>, worker: &Arc<Worker>) -> anyhow::Result<Took> {
        let pid = worker.pid;
        let answer = self
            .hear(worker, Ask::TakePort)
            .await
            .map_err(|none| anyhow::anyhow!("no word from the worker (pid {pid}) told to take the project's port: {none}"))?;
        match answer.not_taken {
            _ if answer.holds_port => Ok(Took::Yes),
            Some(NotTaken::HeldElsewhere) => Ok(Took::HeldElsewhere),
            Some(NotTaken::Failed(why)) => anyhow::bail!("the worker (pid {pid}) could not take the project's port: {why}"),
            None => anyhow::bail!("the worker (pid {pid}) took the project's port and closed it again at once; its log says why"),
        }
    }

    /// `project`'s own secret, which its workers hold.
    fn secret_of(&self, project: uuid::Uuid) -> weft_core::caller_token::ProjectSecret {
        weft_core::caller_token::ProjectSecret::of(&self.cfg.install_secret, project)
    }

    /// Start a worker for `target` in `slot`, and wait until it answers.
    /// One meant as the front (`port`) is told the project's address and
    /// starts without it: the port is taken once it serves
    /// ([`Self::take_port`]). A worker that exits as it starts, whose
    /// program is gone, or whose project has no folder here, is
    /// [`WorkerWontStart`].
    ///
    /// A project's worker runs in the project's folder; a node test server
    /// runs in its own scratch folder, since the package it tests may
    /// belong to no project with a folder here (the standard library's).
    async fn start(&self, target: &WorkerTarget, slot: &str, port: Option<u16>) -> anyhow::Result<Arc<Worker>> {
        let program = crate::images::Program::of(&target.image).ok_or_else(|| {
            anyhow::anyhow!("{} names none of weft's programs (`weft-worker:<binary hash>`, `weft-node-tests:<test hash>`)", target.image)
        })?;
        let name = self.process_name(slot);
        let (log, scratch) = (self.registry.log_of(&name), self.registry.scratch_of(&name));
        let cwd = match program {
            crate::images::Program::Worker(_) => self.folders.folder(target.project).await?.ok_or_else(|| {
                anyhow::Error::new(WorkerWontStart {
                    why: format!(
                        "project {} has no folder on this machine, and a worker on a local install runs in its project's folder; \
                         open the project from its folder on this machine",
                        target.project
                    ),
                })
            })?,
            crate::images::Program::NodeTestServer(_) => scratch.clone(),
        };
        let file = program.file(&self.cfg.workers_dir);
        if !file.is_file() {
            return Err(anyhow::Error::new(WorkerWontStart {
                why: format!("its program {} ({}) is no longer on this machine", target.image, file.display()),
            }));
        }
        // Where its calls go, and where weft asks it how it is. A front is
        // told the project's address besides, for the project's callers.
        let loopback = |port| std::net::SocketAddr::new(std::net::IpAddr::from([127, 0, 0, 1]), port);
        let listen = Listen {
            calls: loopback(self.processes.free_port()?),
            asked: loopback(self.processes.free_ask_port()?),
            front: port.map(|port| std::net::SocketAddr::new(self.cfg.project_ip, port)),
        };
        for dir in [log.parent().expect("a worker's log is in a folder").to_path_buf(), scratch.clone()] {
            std::fs::create_dir_all(&dir).map_err(|e| anyhow::anyhow!("create {}: {e}", dir.display()))?;
        }
        let secret = self.secret_of(target.project);
        let token = self.identity.mint(
            Principal::Worker { tenant: target.tenant.clone(), project: target.project },
            now_unix() + WORKER_TOKEN_LIFE_SECS,
        );
        let mut entry = Entry {
            name: name.clone(),
            pid: None,
            life: self.life.clone(),
            key: mint_key(),
            project: target.project,
            image: target.image.clone(),
            started: String::new(),
            address: Some(listen.asked.to_string()),
            replica: Some(mint_replica_id("worker")),
            slot: Some(slot.to_string()),
            port,
            killed: false,
        };
        let env = worker_env(target, &self.cfg, &secret, &token, listen, &scratch, &entry);
        // Written down before it is there, so a weft that dies from here on
        // leaves nothing the next one does not know of.
        if let Err(e) = self.record(|_, starting| starting.push(entry.clone())) {
            self.starting.lock().retain(|e| e.name != name);
            self.registry.remove_leftovers(&entry);
            return Err(e.context(format!("the worker of project {} was not started, since weft could not write it down", target.project)));
        }
        let spawn = Spawn { program: file, args: program.args().iter().map(|a| a.to_string()).collect(), cwd, env, log: log.clone(), waits_for_word: true };
        let spawned = match self.processes.spawn(&spawn) {
            Ok(spawned) => spawned,
            Err(e) => {
                self.registry.remove_leftovers(&entry);
                self.record(|_, starting| starting.retain(|e| e.name != name))?;
                return Err(e.context(format!("start the worker of project {}", target.project)));
            }
        };
        let pid = spawned.pid;
        let tracked = self.processes.started(pid).await.and_then(|started| {
            entry.pid = Some(pid);
            // One that ended already has no start time: heard below.
            entry.started = started.unwrap_or_default();
            let here = Here { base_url: format!("http://{}", listen.calls), bearer: secret.worker_door_key(), exit: spawned.exit.clone() };
            let worker = Arc::new(Worker::started(pid, entry.clone(), here, self.clock.now()));
            self.record(|known, starting| {
                starting.retain(|e| e.name != name);
                known.push(worker.clone());
            })?;
            Ok(worker)
        });
        let worker = match tracked {
            Ok(worker) => worker,
            // Its process is written down nowhere, so nothing would ever
            // stop it: killed now, with whatever it started.
            Err(e) => {
                self.known.lock().retain(|w| w.entry.name != name);
                self.starting.lock().retain(|e| e.name != name);
                let lost = format!("could not keep track of the worker of project {} (pid {pid}): {e:#}", target.project);
                return Err(match crate::processes::kill_group(self.processes.as_ref(), pid).await {
                    Ok(()) => anyhow::anyhow!("{lost}; it was killed"),
                    Err(kill) => anyhow::anyhow!("{lost}; killing it failed too ({kill:#}): stop it by hand with `kill -9 -- -{pid}`"),
                });
            }
        };
        if let Some(word) = spawned.word {
            word.give();
        }

        let mut exit = spawned.exit;
        let ended = async { exit.wait_for(|exit| exit.is_some()).await.ok().and_then(|exit| *exit).expect("a process's end is always said") };
        let up = async {
            while self.ask(&worker, Ask::HowAreYou).await.is_err() {
                tokio::time::sleep(ASK_AGAIN).await;
            }
        };
        tokio::select! {
            biased;
            exit = ended => {
                let tail = log_tail(&log);
                // The error says it ended, and why.
                worker.stopping.store(true, Ordering::SeqCst);
                self.clear(&worker).await?;
                Err(start_failure(target.project, exit, &tail))
            }
            () = up => Ok(worker.clone()),
            () = tokio::time::sleep(START_DEADLINE) => {
                let tail = log_tail(&log);
                self.kill(&worker).await?;
                anyhow::bail!(
                    "the worker of project {} did not answer weft within {}s; if the project was last built by an older weft, run `weft resync` in its folder to build it again. Its last lines:\n{tail}",
                    target.project,
                    START_DEADLINE.as_secs()
                );
            }
        }
    }

    /// The worker in `slot`, started when none takes calls there. The one
    /// there is trusted to serve, and looked at only when a call got no
    /// answer from it ([`Worker::look`]); what the look finds is settled
    /// ([`Self::settle`]) before another starts. Called under the slot's
    /// gate. The project's port is not this function's: see
    /// [`Self::ensure`] and [`Self::front`].
    async fn started(self: &Arc<Self>, target: &WorkerTarget, slot: &str, port: Option<u16>) -> anyhow::Result<Arc<Worker>> {
        let there = self.running.lock().get(slot).cloned();
        if let Some(worker) = there {
            let state = match (worker.ended(), worker.look.swap(false, Ordering::SeqCst)) {
                (true, _) => State::Gone,
                (false, false) => State::Serving { driving: None },
                (false, true) => self.look(&worker).await?,
            };
            if self.settle(&worker, state).await? {
                return Ok(worker);
            }
        }
        let mut draws = 1;
        let worker = loop {
            match self.start(target, slot, port).await {
                Err(e) if draws < PORT_DRAWS && e.is::<DrawnPortTaken>() => draws += 1,
                started => break started?,
            }
        };
        // Warm only when it is the worker the project's calls go to now
        // (one an older program's run resumes on finishes it and goes once
        // idle), decided as it joins the others under the same lock
        // `keep_only_current_warm` decides them under, so a `prepare`
        // during its start is never missed.
        let current = self.current.lock();
        let warm = target.settings.min_instances > 0 && current.get(&target.project).is_none_or(|now| now == slot);
        worker.keep_warm.store(warm, Ordering::SeqCst);
        self.running.lock().insert(slot.to_string(), worker.clone());
        drop(current);
        Ok(worker)
    }

    /// The worker for `target` with a call on it, started when it is not
    /// running: the project's front, holding its port, when `target` is
    /// what the front runs, and one on a loopback port of its own
    /// otherwise.
    async fn ensure(self: &Arc<Self>, target: &WorkerTarget) -> anyhow::Result<WorkerEndpoint> {
        // Which worker this is depends on whether `target` is the front,
        // which a `front` holding the gate may change meanwhile: asked
        // again once the gate is held, so a call that waited behind a
        // front moving off this program never takes the port back.
        let (port, slot, _gate) = loop {
            let port = self.front_port(target);
            let slot = self.name_of(target, port);
            let held = self.gate(&slot).await;
            if self.front_port(target) == port {
                break (port, slot, held);
            }
        };
        let worker = self.started(target, &slot, port).await?;
        // Taken with the gate held, so no sweep lets it go in between.
        let call = self.hold(&worker);
        let Some(port) = port.filter(|_| !worker.holds_port()) else {
            return Ok(call);
        };
        // The front, started again after it went down, or one that gave the
        // port up after weft stopped waiting for it to: it takes the port.
        if self.take_port(&worker).await? == Took::Yes {
            return Ok(call);
        }
        let ours = self.known_of(target.project).into_iter().find(|other| !Arc::ptr_eq(other, &worker) && other.may_hold_port());
        if let Some(ours) = ours {
            anyhow::bail!(
                "port {port} is still with another worker of the project (pid {}); the next look at the project's address moves it",
                ours.pid
            );
        }
        // Another program holds the port: this is no front any more. Its
        // calls go to a loopback worker of its program from now on, which
        // is the one kept warm, and this one goes once idle.
        worker.keep_warm.store(false, Ordering::SeqCst);
        let mut fronts = self.fronts.lock();
        if fronts.get(&target.project).is_some_and(|front| front.target == *target && front.port == port) {
            fronts.remove(&target.project);
            // Decided with the front still held, so a `front` naming it
            // again meanwhile is never undone here.
            let mut current = self.current.lock();
            if current.get(&target.project) == Some(&slot) {
                current.insert(target.project, self.name_of(target, None));
            }
        }
        Err(anyhow::Error::new(PortTaken { port }))
    }

    /// Look after every worker process weft started, whichever life of the
    /// runtime did ([`Self::tend`]). One whose slot somebody is working on
    /// is theirs, and looked at on the next sweep. Each is tried whatever
    /// the others did, and the ones that would not go are named together
    /// at the end. A look is one call to the worker on this machine; the
    /// database hears only of a worker whose process is gone, until it took
    /// that.
    async fn sweep(self: &Arc<Self>) -> anyhow::Result<()> {
        let all = self.known.lock().clone();
        let mut left: Vec<(u32, String)> = Vec::new();
        for worker in all {
            let Some(_gate) = self.gate_if_free(worker.slot()).await else { continue };
            if let Err(e) = self.tend(&worker).await {
                left.push((worker.pid, format!("{}: {e:#}", worker.entry.name)));
            }
        }
        // A gate nobody holds or waits on, of a slot with no worker.
        let slots: BTreeSet<String> = self.known.lock().iter().map(|w| w.slot().to_string()).collect();
        self.gates.lock().await.retain(|slot, gate| slots.contains(slot) || Arc::strong_count(gate) > 1);
        match by_hand(&left) {
            None => Ok(()),
            Some(said) => anyhow::bail!("the idle sweep could not stop every worker it should have {said}"),
        }
    }

    /// Look at `worker` and do what its [`State`] asks, under its slot's
    /// gate, held since before the look:
    ///
    /// - at work, stuck, or giving no sign yet: its idle window starts over;
    /// - serving with nothing to do: told to stop once idle
    ///   ([`Self::stop_if_idle`]);
    /// - in no slot any more (an earlier life's, or one this life let go):
    ///   told to stop, unless it was or says it is stopping, and then left
    ///   to finish;
    /// - hung or gone: settled ([`Self::settle`]), wherever it is. A
    ///   project's front that went this way is started again by the next
    ///   look at the project's address.
    async fn tend(self: &Arc<Self>, worker: &Arc<Worker>) -> anyhow::Result<()> {
        // Settled by whoever held the gate before.
        if !self.known.lock().iter().any(|known| Arc::ptr_eq(known, worker)) {
            return Ok(());
        }
        // Nobody is starting it, since its gate is free: known and in no
        // slot, no call will ever reach it.
        if !self.running.lock().get(worker.slot()).is_some_and(|there| Arc::ptr_eq(there, worker)) {
            worker.leaving.store(true, Ordering::SeqCst);
        }
        match self.look(worker).await? {
            State::Serving { driving: Some(0) } => self.stop_if_idle(worker).await,
            State::Serving { .. } | State::Stuck => {
                *worker.last_used.lock() = self.clock.now();
                Ok(())
            }
            State::Draining => {
                self.settle(worker, State::Draining).await?;
                if self.still_answers(worker) {
                    return Ok(());
                }
                match worker.stopping.load(Ordering::SeqCst) {
                    true => Ok(()),
                    false => self.tell_to_stop(worker),
                }
            }
            state => self.settle(worker, state).await.map(|_| ()),
        }
    }

    /// Whether `worker`, a front an earlier life started, still answers its
    /// project's callers until this life's front has the port, which it
    /// hands over ([`Self::pass_port`]): told to stop, it would close it.
    /// No longer than [`HANDED_WITHIN`].
    fn still_answers(&self, worker: &Worker) -> bool {
        worker.here.is_none() && worker.holds_port() && self.clock.now().saturating_duration_since(self.began) < HANDED_WITHIN
    }

    /// Tell `worker`, which serves and drives nothing, to stop if it is
    /// idle now: not kept warm, not the front, no call on it, and unused
    /// for the idle window. All of it read under the gate and the lock a
    /// call is handed out under, so a call, a `prepare` or a `front` that
    /// came since is never missed. It drains like any other from then on:
    /// a run a caller's open connection brought it since the look is
    /// handed back if it can pause, and finished if it cannot.
    async fn stop_if_idle(&self, worker: &Arc<Worker>) -> anyhow::Result<()> {
        let is_front = self.fronts.lock().values().any(|front| self.front_name(front) == worker.slot());
        {
            let mut running = self.running.lock();
            let idle = !is_front
                && !worker.keep_warm.load(Ordering::SeqCst)
                && worker.holds.load(Ordering::SeqCst) == 0
                && self.clock.now().saturating_duration_since(*worker.last_used.lock()) >= self.cfg.idle_stop;
            if !idle {
                return Ok(());
            }
            running.remove(worker.slot());
            worker.leaving.store(true, Ordering::SeqCst);
        }
        self.tell_to_stop(worker)?;
        // Gone already, as a rule: an idle worker has nothing to finish.
        match self.runs(worker).await? {
            true => Ok(()),
            false => self.clear(worker).await,
        }
    }

    /// Have `holder`, which may hold the project's port, hand it to `new`;
    /// whether `new` has it. When it does not, it holds nothing, and the
    /// port moves the other way ([`Self::port_off`], then
    /// [`Self::take_port`]). An error is `new` giving no word: it may have
    /// the port all the same. Called with `holder`'s gate held.
    async fn pass_port(self: &Arc<Self>, holder: &Arc<Worker>, new: &Arc<Worker>) -> anyhow::Result<bool> {
        // One that cannot be asked, or is gone: `port_off` sees to it.
        if holder.entry.address.is_none() || !self.runs(holder).await.unwrap_or(false) {
            return Ok(false);
        }
        let at = uuid::Uuid::new_v4();
        let handed = self.hand_over(holder, new, at).await;
        // `holder` removes it itself, unless it was killed meanwhile.
        let meeting = meeting_at(at);
        match tokio::fs::remove_file(&meeting).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                tracing::warn!(target: "weft_platform_local::runner", path = %meeting.display(), error = %e, "could not remove the file a port was handed over at");
            }
            _ => {}
        }
        match handed? {
            Handed::Over => Ok(true),
            Handed::NothingHeld => Ok(false),
            Handed::Not(why) => {
                tracing::warn!(
                    target: "weft_platform_local::runner",
                    from = %holder.entry.name, to = %new.entry.name, %why,
                    "the project's port could not be handed over; it is closed and opened again instead, which refuses the callers of that instant"
                );
                Ok(false)
            }
        }
    }

    /// The questions of [`Self::pass_port`], the port offered as `at`.
    async fn hand_over(self: &Arc<Self>, holder: &Arc<Worker>, new: &Arc<Worker>, at: uuid::Uuid) -> anyhow::Result<Handed> {
        let not_taken = |answer: Answer| match answer.not_taken {
            Some(NotTaken::Failed(why)) => why,
            Some(NotTaken::HeldElsewhere) => "another program holds it".to_string(),
            None => "it closed it again at once; its log says why".to_string(),
        };
        let why = match self.hear(holder, Ask::OfferPort(at)).await {
            Err(none) => format!("the version before gave no word: {none}"),
            Ok(answer) if !answer.holds_port => return Ok(Handed::NothingHeld),
            Ok(answer) if answer.not_taken.is_some() => format!("the version before: {}", not_taken(answer)),
            Ok(_) => match self.hear(new, Ask::ReceivePort(at)).await {
                Ok(answer) if answer.holds_port => return Ok(Handed::Over),
                Ok(answer) => format!("the new version: {}", not_taken(answer)),
                // Heard once it answers this, it holds nothing: what it is
                // told comes to it in order.
                Err(none) => match self.hear(new, Ask::GiveUpPort).await {
                    Ok(_) => format!("the new version gave no word: {none}"),
                    Err(_) => anyhow::bail!("no word from the worker (pid {}) told to take the project's port over: {none}", new.pid),
                },
            },
        };
        Ok(Handed::Not(why))
    }

    /// The project's port off `worker`, which may hold it; whether it is,
    /// from what the worker says once it was told. Not when it gave no
    /// answer: it may hold the port until it does, or until its watch
    /// finds it hung. One that is gone is cleared away. An earlier life's
    /// worker is told to stop besides, which hands back the runs
    /// that can pause and lets the others finish. One a weft from before
    /// workers gave their port up started cannot be asked, so it is
    /// stopped the old way: told, given [`WORKER_STOP_GRACE`], killed.
    /// Called under its slot's gate.
    async fn port_off(self: &Arc<Self>, worker: &Arc<Worker>) -> anyhow::Result<bool> {
        if worker.entry.address.is_none() {
            worker.stopping.store(true, Ordering::SeqCst);
            crate::processes::stop(self.processes.as_ref(), worker.pid, &worker.entry.started, WORKER_STOP_GRACE).await?;
            self.clear(worker).await?;
            return Ok(true);
        }
        if !self.runs(worker).await? {
            self.settle(worker, State::Gone).await?;
            return Ok(true);
        }
        if self.hear(worker, Ask::GiveUpPort).await.is_err() && !self.runs(worker).await? {
            self.settle(worker, State::Gone).await?;
            return Ok(true);
        }
        if worker.here.is_none() && !worker.stopping.load(Ordering::SeqCst) {
            self.tell_to_stop(worker)?;
        }
        Ok(!worker.may_hold_port())
    }

    /// Make `target` the project's front on `port`. The order of a
    /// handover: the new version's worker is up first, then the port moves
    /// to it, and it goes back to the worker that had it when the new one
    /// cannot take it. The project's callers notice nothing, unless the port
    /// could not be handed over ([`Self::pass_port`]).
    async fn front(self: &Arc<Self>, target: &WorkerTarget, port: u16) -> anyhow::Result<()> {
        let slot = self.name_of(target, Some(port));
        let _handover = self.handover_of(target.project).await;
        // Up first, and looked at: a front its callers reach on its own
        // port gets no call from weft that could say it stopped answering.
        // A version that cannot start leaves the port where it is.
        let (new, _in_use) = {
            let _gate = self.gate(&slot).await;
            if let Some(there) = self.running.lock().get(&slot) {
                there.look.store(true, Ordering::SeqCst);
            }
            let new = self.started(target, &slot, Some(port)).await?;
            // Not idle while the port moves.
            let in_use = self.hold(&new);
            (new, in_use)
        };
        // The workers that had the port when this began, or were found with
        // it since: one that gave it up between two tries is still the one
        // it goes back to.
        let mut had: Vec<Arc<Worker>> = Vec::new();
        let mut waited = false;
        let _gates = loop {
            // The gates of the front before, which may be starting again
            // right now, and of every worker that may hold the port, taken
            // before asking who holds it and kept until the new front is
            // named: a call for the old program meanwhile waits, and then
            // finds it no front any more instead of taking the port back.
            self.add_holders(&mut had, &new);
            let mut slots: BTreeSet<String> = had.iter().map(|w| w.slot().to_string()).collect();
            slots.extend(self.fronts.lock().get(&target.project).map(|front| self.front_name(front)));
            slots.remove(&slot);
            let gates = self.gates_of(slots).await;
            if new.holds_port() {
                break gates;
            }
            self.add_holders(&mut had, &new);
            match self.move_port(target.project, port, &new, &had).await {
                Ok(()) => break gates,
                // It may close the port any moment, with nobody to open it
                // again before the next look: moved as soon as it answers,
                // or is killed as hung, which takes its gate.
                Err(NotMoved { kept_by: Some(holder), .. }) if !waited => {
                    waited = true;
                    drop(gates);
                    let _ = tokio::time::timeout(WATCH_OVER_WITHIN, holder.unwatched()).await;
                }
                Err(not_moved) => return Err(not_moved.why),
            }
        };
        // The new front is the one wanting the port from now on. A worker
        // its program had on a loopback port is left to finish what it
        // runs, and is no longer kept warm: the front takes its calls.
        self.fronts.lock().insert(target.project, Front { port, target: target.clone() });
        self.keep_only_current_warm(target);
        Ok(())
    }

    /// Add to `had` every worker of `new`'s project, besides `new`, that may
    /// hold the project's port and is not in it yet.
    fn add_holders(&self, had: &mut Vec<Arc<Worker>>, new: &Arc<Worker>) {
        for worker in self.known_of(new.entry.project) {
            if worker.may_hold_port() && !Arc::ptr_eq(&worker, new) && !had.iter().any(|w| Arc::ptr_eq(w, &worker)) {
                had.push(worker);
            }
        }
    }

    /// Move `port` from whichever of `holders` still has it to `new`.
    /// Called with their gates held.
    async fn move_port(self: &Arc<Self>, project: uuid::Uuid, port: u16, new: &Arc<Worker>, holders: &[Arc<Worker>]) -> Result<(), NotMoved> {
        // The ones the port may still be with.
        let mut kept: Vec<Arc<Worker>> = Vec::new();
        let mut handed = None;
        for holder in holders.iter().filter(|w| w.may_hold_port()) {
            match self.pass_port(holder, new).await {
                Ok(false) => {}
                Ok(true) => {
                    handed = Some(Ok(Took::Yes));
                    break;
                }
                Err(no_word) => {
                    handed = Some(Err(no_word));
                    break;
                }
            }
            let off = self.port_off(holder).await.unwrap_or_else(|e| {
                tracing::warn!(target: "weft_platform_local::runner", worker = %holder.entry.name, error = %format!("{e:#}"), "could not take the project's port off a worker");
                false
            });
            if !off {
                kept.push(holder.clone());
            }
        }
        let took = match handed {
            Some(handed) => handed,
            None => self.take_port(new).await,
        };
        if !matches!(took, Ok(Took::Yes)) {
            return Err(self.port_stays(project, port, new, holders, &kept, took).await);
        }
        for holder in holders {
            // One process holds a port: the new one has it now, whatever
            // another managed to answer.
            holder.lost_port();
            holder.keep_warm.store(false, Ordering::SeqCst);
            // It served the project's callers until now, on connections
            // weft knows nothing of: its idle window starts here.
            *holder.last_used.lock() = self.clock.now();
            tracing::info!(
                target: "weft_platform_local::runner",
                worker = %holder.entry.name, port,
                "the project's port moved to its new version; the worker that held it keeps its runs and goes once idle"
            );
            // An earlier life's: no call of this one ever goes to it. The
            // callers it had taken on the port still get their run there
            // before it stops (`weft_engine::front_port`).
            if holder.here.is_none() && !holder.ended() && !holder.stopping.load(Ordering::SeqCst) {
                if let Err(e) = self.tell_to_stop(holder) {
                    tracing::warn!(target: "weft_platform_local::runner", worker = %holder.entry.name, error = %format!("{e:#}"), "could not tell a worker an earlier life started to stop; the next sweep tries again");
                }
            }
        }
        Ok(())
    }

    /// `new`, the new version's worker, could not take `port` (`took`):
    /// the port goes back to whichever of `holders`, the workers that had
    /// it, still takes calls, and the error says where the port is now.
    /// `kept` are the ones that never gave it up. With nothing of the
    /// project's on it, another program holds it ([`PortTaken`]), and the
    /// project is no front on that port any more.
    async fn port_stays(
        self: &Arc<Self>,
        project: uuid::Uuid,
        port: u16,
        new: &Arc<Worker>,
        holders: &[Arc<Worker>],
        kept: &[Arc<Worker>],
        took: anyhow::Result<Took>,
    ) -> NotMoved {
        let said = |why| NotMoved { why, kept_by: None };
        let again = "weft tries again within half a minute";
        if new.may_hold_port() {
            // It gave no answer, and may have taken it all the same. What
            // it says to this is noted, and read below or at the next try.
            let _ = self.hear(new, Ask::GiveUpPort).await;
        }
        if let Some(busy) = kept.iter().find(|w| w.may_hold_port()) {
            let why = anyhow::anyhow!(
                "the worker of the version before (pid {}) has not given up port {port} yet. \
                 The project answers on that version until it does; {again}",
                busy.pid
            );
            return NotMoved { why, kept_by: Some(busy.clone()) };
        }
        for old in holders.iter().filter(|old| !old.stopping.load(Ordering::SeqCst) && !old.ended()) {
            if matches!(self.take_port(old).await, Ok(Took::Yes)) {
                let why = match took {
                    Err(e) => format!("{e:#}"),
                    Ok(_) => "another program held it for a moment".to_string(),
                };
                return said(anyhow::anyhow!(
                    "the new version's worker could not take port {port} ({why}), so the port went back to the version before (pid {}); {again}",
                    old.pid
                ));
            }
        }
        match took {
            // It may have the port, or open it any moment: heard again once
            // it answers, or is killed as hung.
            Err(e) if new.may_hold_port() => {
                NotMoved { why: e.context(format!("project {project}'s port {port} may be with a new version that does not answer; {again}")), kept_by: Some(new.clone()) }
            }
            Err(e) => said(e.context(format!("project {project}'s port {port} is with no version of it now; {again}"))),
            // Nothing of weft's holds it: another program does.
            Ok(_) => {
                let mut fronts = self.fronts.lock();
                if fronts.get(&project).is_some_and(|front| front.port == port) {
                    fronts.remove(&project);
                }
                said(anyhow::Error::new(PortTaken { port }))
            }
        }
    }

    /// Kill every worker of `project`. Every start or stop of one under
    /// way is waited out, so its worker is killed with the rest. The
    /// dispatcher asks for no new worker of a project it is removing (its
    /// runs are taken down before this).
    async fn kill_project(&self, project: uuid::Uuid) -> anyhow::Result<()> {
        let _handover = self.handover_of(project).await;
        let prefix = worker_name_prefix(project);
        let mut slots: BTreeSet<String> = self.gates.lock().await.keys().filter(|slot| slot.starts_with(&prefix)).cloned().collect();
        slots.extend(self.known_of(project).iter().map(|w| w.slot().to_string()));
        let _gates = self.gates_of(slots).await;
        self.fronts.lock().remove(&project);
        self.current.lock().remove(&project);
        self.kill_all(&self.known_of(project), &format!("project {project}")).await
    }

    /// Kill every worker running `image`.
    async fn kill_image(&self, image: &str) -> anyhow::Result<()> {
        let on_it: Vec<Arc<Worker>> = self.known.lock().iter().filter(|w| w.entry.image == image).cloned().collect();
        let mut failed = Vec::new();
        for worker in on_it {
            let _gate = self.gate(worker.slot()).await;
            if let Err(e) = self.kill_all(std::slice::from_ref(&worker), image).await {
                failed.push(format!("{e:#}"));
            }
        }
        anyhow::ensure!(failed.is_empty(), "{}", failed.join("; "));
        Ok(())
    }
}

#[async_trait]
impl Runner for LocalRunner {
    async fn prepare(&self, target: &WorkerTarget) -> anyhow::Result<()> {
        target.settings.validate().map_err(|e| anyhow::anyhow!("project {}: {e}", target.project))?;
        // A worker started with other settings or on another program keeps
        // what it drives and stops once idle, like any other: calls go to
        // one started with these from now on (its name follows them). The
        // one they go to is kept warm again when it is asked for, a worker
        // these settings had before another prepare included.
        self.workers.keep_only_current_warm(target);
        if target.settings.min_instances > 0 {
            let target = target.clone();
            self.carry(|workers| async move { workers.ensure(&target).await }).await?;
        }
        Ok(())
    }

    // A local process is up in seconds, so every caller waits it out:
    // there is no bring-up long enough to answer `WorkerStarting` to.
    async fn endpoint(&self, target: &WorkerTarget, _patience: Patience) -> anyhow::Result<WorkerEndpoint> {
        if let Some(endpoint) = self.workers.up(target) {
            return Ok(endpoint);
        }
        let target = target.clone();
        self.carry(|workers| async move { workers.ensure(&target).await }).await
    }

    /// A call that got no answer, whether nothing listened or the worker
    /// kept silent, is the sign to look at the worker
    /// ([`Self::forget_address`]): a worker that answered anything serves.
    fn call_ended(&self, target: &WorkerTarget, call: weft_platform_traits::WorkerCall) {
        if matches!(call, weft_platform_traits::WorkerCall::NoAnswer { .. }) || call.address_is_gone() {
            self.forget_address(target);
        }
    }

    /// The worker is looked at before the next call goes to it
    /// ([`Worker::look`]).
    fn forget_address(&self, target: &WorkerTarget) {
        let name = self.workers.name_of(target, self.workers.front_port(target));
        if let Some(worker) = self.workers.running.lock().get(&name) {
            worker.look.store(true, Ordering::SeqCst);
        }
    }

    async fn front(&self, target: &WorkerTarget, port: Option<u16>) -> anyhow::Result<weft_core::projects::ProjectAddress> {
        let port = port.ok_or_else(|| anyhow::anyhow!("a local project's front needs the project's port"))?;
        let target = target.clone();
        self.carry(|workers| async move { workers.front(&target, port).await }).await?;
        Ok(weft_core::projects::ProjectAddress::Serving { url: port_url(self.workers.cfg.project_ip, port) })
    }

    // A worker with other settings already finishes what it drives and
    // stops once idle, since calls go to one started with the current
    // ones (`prepare`, `front`). Settling only says again which one is
    // kept warm: a `prepare` from a caller holding settings from before a
    // change may have made the stale one the warm one.
    async fn settle(&self, target: &WorkerTarget) -> anyhow::Result<()> {
        self.workers.keep_only_current_warm(target);
        Ok(())
    }

    async fn let_front_go(&self, project: uuid::Uuid) -> anyhow::Result<()> {
        // No longer a front, it stops once idle like any worker: a project
        // that takes no calls keeps no instance warm.
        let front = self.workers.fronts.lock().remove(&project);
        if let Some(front) = front {
            if let Some(worker) = self.workers.running.lock().get(&self.workers.front_name(&front)) {
                worker.keep_warm.store(false, Ordering::SeqCst);
            }
        }
        Ok(())
    }

    async fn kill_workers(&self, project: uuid::Uuid) -> anyhow::Result<()> {
        self.carry(|workers| async move { workers.kill_project(project).await }).await
    }

    /// Every worker process in the install's registry that is not gone.
    async fn held_workers(&self) -> anyhow::Result<Vec<HeldWorkers>> {
        let known = self.workers.known.lock();
        Ok(known
            .iter()
            .filter(|w| !w.gone())
            .map(|w| HeldWorkers { project: w.entry.project, name: w.entry.name.clone(), delete_by_hand: "weft daemon stop".to_string() })
            .collect())
    }

    /// The ones whose nodes held all their threads when they last
    /// answered: the sweep asks every worker, so nobody is asked here.
    async fn stuck_workers(&self, project: uuid::Uuid) -> anyhow::Result<Vec<StuckWorker>> {
        let stuck = |w: Arc<Worker>| w.stuck_for().map(|held| StuckWorker { pid: w.pid, for_secs: held.as_secs() });
        Ok(self.workers.known_of(project).into_iter().filter_map(stuck).collect())
    }

    /// Nothing is kept here past the workers' processes.
    async fn retire(&self, _project: uuid::Uuid) -> anyhow::Result<()> {
        Ok(())
    }

    async fn forget_image(&self, image: &str) -> anyhow::Result<()> {
        let image = image.to_string();
        self.carry(|workers| async move { workers.kill_image(&image).await }).await
    }
}

/// What to say of the workers (`left`: pid and why) that would not go:
/// why, and the command that stops them by hand. `None` when all went.
fn by_hand(left: &[(u32, String)]) -> Option<String> {
    if left.is_empty() {
        return None;
    }
    let why: Vec<&str> = left.iter().map(|(_, why)| why.as_str()).collect();
    let pids: Vec<String> = left.iter().map(|(pid, _)| pid.to_string()).collect();
    Some(format!("({}); stop them by hand with `kill -9 {}`", why.join("; "), pids.join(" ")))
}

/// A worker ended as it started because one of the free ports it was given
/// was taken meanwhile; its last words. Started again on other ports
/// ([`PORT_DRAWS`]).
#[derive(Debug)]
struct DrawnPortTaken(String);

impl std::fmt::Display for DrawnPortTaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DrawnPortTaken {}

/// Why a worker that ended while it started cannot serve: a port it was
/// given was taken between the draw and the start ([`DrawnPortTaken`]), the
/// program itself failing
/// ([`WorkerWontStart`]: no retry changes it), or a signal from outside,
/// which says nothing of the program and is tried again. The project's
/// own port is never part of a start (a front takes it once it serves).
fn start_failure(project: uuid::Uuid, exit: Exit, tail: &str) -> anyhow::Error {
    let said = |how: String| format!("the worker of project {project} did not come up ({how}); its last lines:\n{tail}");
    match exit {
        Exit::Code(WORKER_PORT_TAKEN_EXIT) if tail.contains(WORKER_PORT_TAKEN_LINE) => {
            anyhow::Error::new(DrawnPortTaken(said("the free port it was given was taken meanwhile".into())))
        }
        Exit::Code(code) => anyhow::Error::new(WorkerWontStart { why: said(format!("exited with code {code}")) }),
        Exit::Signal(signal) => anyhow::anyhow!(said(format!("killed by signal {signal}"))),
    }
}

/// The last lines of the log at `path`; what went wrong reading it, when
/// it could not be read.
fn log_tail(path: &Path) -> String {
    match std::fs::read(path) {
        Ok(bytes) => {
            let text = String::from_utf8_lossy(&bytes);
            let all: Vec<&str> = text.lines().collect();
            all[all.len().saturating_sub(LOG_TAIL_LINES)..].join("\n")
        }
        Err(e) => format!("(its log {} could not be read: {e})", path.display()),
    }
}

/// Where a caller on this machine reaches the project port `port` opened
/// on `ip`.
fn port_url(ip: std::net::IpAddr, port: u16) -> String {
    format!("http://{}", std::net::SocketAddr::new(loopback_if_any(ip), port))
}

/// The address a caller on this machine reaches a port opened on `ip` at.
fn loopback_if_any(ip: std::net::IpAddr) -> std::net::IpAddr {
    if ip.is_unspecified() {
        std::net::IpAddr::from([127, 0, 0, 1])
    } else {
        ip
    }
}

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock past UNIX_EPOCH")
        .as_secs() as i64
}

fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).expect("the OS random source");
    hex::encode(buf)
}

fn worker_name_prefix(project: uuid::Uuid) -> String {
    format!("weft-w-{}-", project.simple())
}

/// The start of the names of `project`'s workers on `image`.
fn worker_image_prefix(project: uuid::Uuid, image: &str) -> String {
    let digest = Sha256::digest(image.as_bytes());
    let hex: String = digest.iter().take(6).map(|b| format!("{b:02x}")).collect();
    format!("{}{hex}-", worker_name_prefix(project))
}

/// The name of `project`'s worker on `image` with `settings`, which the
/// runner suffixes with its life (`Workers::name_of`): the same for
/// the same three, so a change of settings starts a worker that has them
/// (a process's environment is fixed when it starts). A project id
/// belongs to one install, so the name is that install's.
pub fn worker_name(project: uuid::Uuid, image: &str, settings: &WorkerSettings) -> String {
    let encoded = serde_json::to_vec(settings).expect("worker settings serialize");
    let digest = Sha256::digest(&encoded);
    let hex: String = digest.iter().take(4).map(|b| format!("{b:02x}")).collect();
    format!("{}{hex}", worker_image_prefix(project, image))
}

/// Where a worker listens.
#[derive(Debug, Clone, Copy)]
struct Listen {
    /// For the calls weft hands it.
    calls: std::net::SocketAddr,
    /// For weft asking how it is (`weft_process::ask`).
    asked: std::net::SocketAddr,
    /// The project's own address, on the project's front.
    front: Option<std::net::SocketAddr>,
}

/// The worker's whole environment: what of the machine's own it gets,
/// where it listens (`listen`), its scratch folder, what weft wrote down
/// for it (`entry`: its name and its key), and what it is
/// (`weft_process::worker::WorkerEnv`, the part every platform sets).
fn worker_env(
    target: &WorkerTarget,
    cfg: &LocalRunnerConfig,
    secret: &weft_core::caller_token::ProjectSecret,
    token: &str,
    listen: Listen,
    scratch: &Path,
    entry: &Entry,
) -> BTreeMap<String, String> {
    let mut env: BTreeMap<String, String> = cfg.machine_env.clone();
    let mut set = |k: &str, v: String| {
        env.insert(k.to_string(), v);
    };
    set(worker::PORT_ENV, listen.calls.port().to_string());
    set(worker::LISTEN_ENV, listen.calls.ip().to_string());
    set(worker::ASK_LISTEN_ENV, listen.asked.to_string());
    set(worker::ASK_KEY_ENV, entry.key.clone());
    if let Some(name) = &entry.replica {
        set(worker::NAME_ENV, name.clone());
    }
    if let Some(front) = listen.front {
        set(worker::FRONT_LISTEN_ENV, front.to_string());
    }
    set(worker::SCRATCH_DIR_ENV, scratch.display().to_string());
    let shared = worker::WorkerEnv {
        project: target.project,
        tenant: target.tenant.clone(),
        broker_url: cfg.broker_url.clone(),
        identity: weft_process::ProcessIdentity::Token(token.to_string()),
        project_secret: secret.to_hex(),
        // A local worker's callers reach it straight on the machine (its
        // front's port), or through the install's relay, which says who
        // they are itself.
        trusted_hops: 0,
        invalid_tokens_per_minute: cfg.edge.invalid_tokens_per_minute,
        needs_from: weft_core::needs::NeedsFrom::Machine,
        settings: target.settings.worker_env(),
        binary_hash: target.binary_hash.clone(),
    };
    for (name, value) in shared.to_env() {
        set(name, value);
    }
    if cfg.time_scale != 1.0 {
        set(weft_core::time_scale::TIME_SCALE_ENV, cfg.time_scale.to_string());
    }
    env
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::processes::fake::{Behaviour, FakeProcesses};
    use crate::processes::{MachineProcesses, Spawned};
    use weft_process::worker::STUCK_AFTER;
    use weft_platform_traits::FakeProjectFolders;
    use weft_process::FakeClock;

    /// The workers weft said are gone, by the name their lease is under
    /// (`FakeProcesses::replica_of`).
    #[derive(Default)]
    struct FakeLeases {
        gone: parking_lot::Mutex<Vec<String>>,
        /// The database refuses the next one.
        refuses: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl Leases for FakeLeases {
        async fn process_gone(&self, replica: &str) -> anyhow::Result<()> {
            anyhow::ensure!(!self.refuses.swap(false, Ordering::SeqCst), "the database refused");
            self.gone.lock().push(replica.to_string());
            Ok(())
        }
    }

    /// Where a worker built by hand for an environment test listens.
    const LISTEN: Listen = {
        let loopback = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        Listen { calls: std::net::SocketAddr::new(loopback, 14200), asked: std::net::SocketAddr::new(loopback, 14201), front: None }
    };

    fn target(min_instances: u32) -> WorkerTarget {
        WorkerTarget {
            tenant: "local".into(),
            project: uuid::Uuid::from_u128(7),
            image: "weft-worker:abc".into(),
            binary_hash: Some("ab".into()),
            settings: WorkerSettings { min_instances, ..Default::default() },
        }
    }

    fn entry() -> Entry {
        Entry {
            name: "w".into(),
            pid: None,
            life: "0000".into(),
            key: "k".into(),
            project: target(0).project,
            image: target(0).image,
            started: String::new(),
            address: None,
            replica: None,
            slot: None,
            port: None,
            killed: false,
        }
    }

    /// A worker an earlier life started.
    struct Earlier {
        name: String,
        pid: u32,
    }

    /// A machine for one test: an install folder, the worker programs
    /// `abc` and `def`, and project 7's folder.
    struct Machine {
        install: tempfile::TempDir,
        workers: tempfile::TempDir,
        folder: tempfile::TempDir,
        processes: Arc<FakeProcesses>,
        folders: Arc<FakeProjectFolders>,
        clock: Arc<FakeClock>,
        leases: Arc<FakeLeases>,
    }

    impl Machine {
        fn new() -> Self {
            let workers = tempfile::tempdir().unwrap();
            for hash in ["abc", "def"] {
                std::fs::create_dir_all(workers.path().join(hash)).unwrap();
                std::fs::write(workers.path().join(hash).join("worker"), "").unwrap();
            }
            let folder = tempfile::tempdir().unwrap();
            let folders = Arc::new(FakeProjectFolders::new());
            folders.set(target(0).project, folder.path());
            Self { install: tempfile::tempdir().unwrap(), workers, folder, processes: Arc::new(FakeProcesses::new()), folders, clock: FakeClock::new(), leases: Arc::default() }
        }

        fn cfg(&self) -> LocalRunnerConfig {
            LocalRunnerConfig {
                broker_url: "http://127.0.0.1:14113/broker".into(),
                install_secret: vec![0xcd; 32],
                idle_stop: Duration::from_secs(300),
                install: InstallLayout::new(self.install.path()),
                workers_dir: self.workers.path().to_path_buf(),
                machine_env: [("PATH".to_string(), "/usr/bin:/opt/bin".to_string()), ("HOME".to_string(), "/home/me".to_string())].into(),
                time_scale: 1.0,
                edge: weft_platform_traits::config::EdgeConfig {
                    trusted_proxy_hops: weft_platform_traits::config::ProxyHops { public: 0, outside: 0, domains: 0 },
                    invalid_tokens_per_minute: Some(30),
                },
                project_ip: std::net::IpAddr::from([127, 0, 0, 1]),
            }
        }

        fn runner(&self) -> LocalRunner {
            self.runner_on(self.processes.clone(), self.processes.clone())
        }

        fn runner_on(&self, processes: Arc<dyn Processes>, asks: Arc<dyn AskWorker>) -> LocalRunner {
            let mut runner = LocalRunner::new(
                processes,
                self.folders.clone(),
                Arc::new(LocalIdentity::from_hex(&"ab".repeat(32)).unwrap()),
                self.clock.clone(),
                self.leases.clone(),
                self.cfg(),
            )
            .unwrap();
            Arc::get_mut(&mut runner.workers).expect("nothing runs yet").asks = asks;
            runner
        }

        /// Look at every worker, and let the ones that answer nothing be
        /// watched until they are hung. For a test on a paused clock.
        async fn sweep_until_hung(&self, runner: &LocalRunner) {
            runner.sweep_idle().await.unwrap();
            tokio::time::sleep(HUNG_AFTER).await;
        }

        fn registry(&self) -> Vec<Entry> {
            Registry::in_dir(&InstallLayout::new(self.install.path()).workers()).load().unwrap()
        }

        /// Write down a worker an earlier life started, of a weft from
        /// before workers could be asked, and make it run.
        fn earlier(&self, name: &str, pid: u32, project: uuid::Uuid) -> Earlier {
            let entry = Entry { name: name.into(), pid: Some(pid), started: format!("t{pid}"), project, image: "weft-worker:old".into(), ..entry() };
            let mut all = self.registry();
            all.push(entry.clone());
            Registry::in_dir(&InstallLayout::new(self.install.path()).workers()).save(&all).unwrap();
            self.processes.running(pid, &entry.started);
            Earlier { name: entry.name, pid }
        }

        /// The pids sent `signal`.
        fn signalled(&self, signal: Signal) -> Vec<u32> {
            self.processes.signals().into_iter().filter(|(_, s)| *s == signal).map(|(pid, _)| pid).collect()
        }
    }

    #[tokio::test]
    async fn the_first_call_starts_the_worker_in_its_folder_and_later_calls_reuse_it() {
        let m = Machine::new();
        let r = m.runner();
        let first = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let second = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        assert_eq!(first.bearer, second.bearer, "one worker, one key");
        let spawns = m.processes.spawns();
        assert_eq!(spawns.len(), 1, "started once");

        let spawn = &spawns[0];
        let name = r.workers.name_of(&target(0), None);
        assert_eq!(spawn.program, m.workers.path().join("abc").join("worker"));
        assert!(spawn.args.is_empty(), "a worker serves as it is");
        assert_eq!(spawn.cwd, m.folder.path(), "a worker runs in its project's folder");
        assert_eq!(spawn.log, m.install.path().join(format!("workers/logs/{name}.log")));
        assert_eq!(first.base_url, format!("http://127.0.0.1:{}", spawn.env["PORT"]));
        assert_eq!(spawn.env["WEFT_LISTEN"], "127.0.0.1");
        assert_eq!(spawn.env["WEFT_BROKER_URL"], "http://127.0.0.1:14113/broker");
        let scratch = m.install.path().join(format!("workers/scratch/{name}"));
        assert_eq!(spawn.env["WEFT_SCRATCH_DIR"], scratch.display().to_string());
        assert!(scratch.is_dir());
        assert_eq!((spawn.env["PATH"].as_str(), spawn.env["HOME"].as_str()), ("/usr/bin:/opt/bin", "/home/me"), "the machine's programs");
        let unexpected: Vec<&String> = spawn
            .env
            .keys()
            .filter(|k| !k.starts_with("WEFT_") && !["PORT", "PATH", "HOME"].contains(&k.as_str()))
            .collect();
        assert!(unexpected.is_empty(), "nothing else of the runtime's environment: {unexpected:?}");

        let written = m.registry();
        assert_eq!(written.len(), 1);
        assert_eq!((written[0].name.as_str(), written[0].life.as_str()), (name.as_str(), r.workers.life.as_str()));
        assert_eq!((written[0].pid, written[0].slot.as_deref()), (Some(m.processes.pids()[0]), Some(name.as_str())));
        assert_eq!((written[0].key.as_str(), written[0].replica.as_ref()), (spawn.env["WEFT_ASK_KEY"].as_str(), Some(&spawn.env["WEFT_WORKER_NAME"])));
        assert_ne!(written[0].key, first.bearer, "what weft asks a worker is signed with a key of that worker alone");
    }

    /// A worker runs in its project's folder, and one with none here is
    /// refused naming the project, never started somewhere else.
    #[tokio::test]
    async fn a_project_with_no_folder_here_is_refused() {
        let m = Machine::new();
        let mut elsewhere = target(0);
        elsewhere.project = uuid::Uuid::from_u128(8);
        let e = m.runner().endpoint(&elsewhere, Patience::Brief).await.expect_err("no folder");
        assert!(WorkerWontStart::is(&e) && format!("{e:#}").contains(&elsewhere.project.to_string()), "{e:#}");
        assert!(m.processes.spawns().is_empty());
    }

    /// A node test server starts with `serve`, in its own scratch folder,
    /// whether or not its project has a folder here.
    #[tokio::test]
    async fn a_node_test_server_serves_from_its_scratch_folder() {
        let m = Machine::new();
        let dir = m.workers.path().join("node-tests/cd");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("worker"), "").unwrap();
        let mut server = target(0);
        server.image = "weft-node-tests:cd".into();
        server.binary_hash = None;
        server.project = uuid::Uuid::from_u128(8);
        let r = m.runner();
        r.endpoint(&server, Patience::Brief).await.unwrap();
        let spawn = &m.processes.spawns()[0];
        assert_eq!(spawn.program, dir.join("worker"));
        assert_eq!(spawn.args, ["serve"]);
        let scratch = m.install.path().join(format!("workers/scratch/{}", r.workers.name_of(&server, None)));
        assert_eq!(spawn.cwd, scratch);
        assert!(!spawn.env.contains_key("WEFT_BINARY_HASH"));
        assert_eq!(spawn.env["WEFT_PROJECT_ID"], server.project.to_string());
    }

    /// A project's front listens on the project's port for its callers
    /// and on a loopback port of its own for weft. A new version takes the
    /// port over at once: the old front gives it up and is not stopped.
    #[tokio::test]
    async fn the_front_listens_on_the_projects_port_and_a_new_one_takes_it_over() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        let address = r.front(&target(0), Some(port)).await.unwrap();
        assert_eq!(address, weft_core::projects::ProjectAddress::Serving { url: format!("http://127.0.0.1:{port}") });
        let first = &m.processes.spawns()[0];
        assert_eq!(first.env["WEFT_FRONT_LISTEN"], format!("127.0.0.1:{port}"), "the project's port, for its callers");
        assert_ne!(first.env["PORT"], port.to_string(), "and a port of its own, for weft");
        let old = m.processes.pids()[0];
        assert!(m.processes.holds_port(old));

        let mut next = target(0);
        next.image = "weft-worker:def".into();
        let address = r.front(&next, Some(port)).await.unwrap();
        assert_eq!(address, weft_core::projects::ProjectAddress::Serving { url: format!("http://127.0.0.1:{port}") });
        let new = m.processes.pids()[1];
        assert_eq!(m.processes.closed_the_port(), 0, "it was handed over, never closed");
        assert!(m.processes.signals().is_empty() && m.processes.is_alive(old), "the old front is not stopped");
        assert!(!m.processes.holds_port(old) && m.processes.holds_port(new), "the port moved");
        let spawns = m.processes.spawns();
        assert_eq!(spawns.len(), 2);
        assert_eq!(spawns[1].env["WEFT_FRONT_LISTEN"], format!("127.0.0.1:{port}"));
        assert_eq!(spawns[1].program, m.workers.path().join("def").join("worker"));

        // No front any more and never kept warm, it goes once idle.
        m.clock.advance(Duration::from_secs(301));
        r.sweep_idle().await.unwrap();
        assert_eq!(m.signalled(Signal::Term), vec![old]);
        assert!(m.processes.is_alive(new), "the front stays");
    }

    /// A front still running something gives the project's port up at
    /// once all the same: the new version serves the project's callers
    /// straight away, and what the old one runs is not cut.
    #[tokio::test]
    async fn a_busy_front_gives_the_port_up_at_once_and_keeps_its_call() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let call = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let old = m.processes.pids()[0];

        let mut next = target(0);
        next.image = "weft-worker:def".into();
        let address = r.front(&next, Some(port)).await.unwrap();
        assert_eq!(address, weft_core::projects::ProjectAddress::Serving { url: format!("http://127.0.0.1:{port}") });
        let new = m.processes.pids()[1];
        assert!(m.processes.holds_port(new) && !m.processes.holds_port(old), "the new version holds the port now");
        assert!(m.processes.signals().is_empty() && m.processes.is_alive(old), "nothing is stopped while a call is on it");
        assert_eq!(m.processes.offered_and_left(), (1, 0), "the file it was handed over at is gone");

        m.clock.advance(Duration::from_secs(600));
        r.sweep_idle().await.unwrap();
        assert!(m.processes.is_alive(old), "still held");
        drop(call);
        m.clock.advance(Duration::from_secs(301));
        r.sweep_idle().await.unwrap();
        assert_eq!(m.signalled(Signal::Term), vec![old], "idle now, the old front goes");
    }

    /// A front built by an older weft, or that cannot open the file the
    /// port is handed over at, does not hand it over: it gives it up, and
    /// the new one takes it, in the same handover.
    #[tokio::test(start_paused = true)]
    async fn a_front_that_cannot_hand_its_port_over_gives_it_up() {
        for silent in [true, false] {
            let m = Machine::new();
            let port = m.processes.free_port().unwrap();
            let r = m.runner();
            r.front(&target(0), Some(port)).await.unwrap();
            let old = m.processes.pids()[0];
            m.processes.hands_nothing_over(old, silent);
            let mut next = target(0);
            next.image = "weft-worker:def".into();
            r.front(&next, Some(port)).await.unwrap();
            let new = m.processes.pids()[1];
            assert_eq!(m.processes.closed_the_port(), 1);
            assert!(m.processes.holds_port(new) && !m.processes.holds_port(old));
            assert!(m.processes.signals().is_empty() && m.processes.is_alive(old), "the old one keeps its runs");
        }
    }

    /// A worker that handed its port over already has none to pass: said as
    /// that, never as a port that has to be closed and opened again.
    #[tokio::test]
    async fn a_worker_without_the_port_has_nothing_to_hand_over() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let mut next = target(0);
        next.image = "weft-worker:def".into();
        r.front(&next, Some(port)).await.unwrap();
        let worker = |pid| r.workers.known.lock().iter().find(|worker| worker.pid == pid).cloned().unwrap();
        let (old, new) = (worker(m.processes.pids()[0]), worker(m.processes.pids()[1]));
        assert_eq!(r.workers.hand_over(&old, &new, uuid::Uuid::new_v4()).await.unwrap(), Handed::NothingHeld);
        assert!(m.processes.holds_port(new.pid));
    }

    /// The new version dies as the port is handed to it: the old front
    /// never stopped serving, and says so.
    #[tokio::test]
    async fn a_new_version_that_dies_at_the_handover_leaves_the_port_open() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        m.processes.dies_when_offered_the_port(old + 1);
        let mut next = target(0);
        next.image = "weft-worker:def".into();
        r.front(&next, Some(port)).await.expect_err("the new version is gone");
        assert!(m.processes.holds_port(old) && !m.processes.is_alive(old + 1));
        assert_eq!(m.processes.closed_the_port(), 0, "and it was open all along");
        assert_eq!(m.processes.offered_and_left(), (1, 0), "the file it was offered at is gone all the same");
        assert_eq!(r.workers.front_port(&target(0)), Some(port), "the version before is still the front");
    }

    /// An old front that serves and does not give the port up keeps it,
    /// with what runs on it: the new version is up beside it, the look
    /// fails saying where the port is, never as an address that serves,
    /// and nothing tells anybody to kill anything.
    #[tokio::test]
    async fn a_front_that_keeps_the_port_is_left_running_and_the_look_says_so() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        m.processes.keeps_port(old);

        let mut next = target(0);
        next.image = "weft-worker:def".into();
        let refused = format!("{:#}", r.front(&next, Some(port)).await.unwrap_err());
        assert!(refused.contains(&format!("has not given up port {port} yet")) && !refused.contains("kill"), "{refused}");
        assert!(m.processes.signals().is_empty() && m.processes.is_alive(old) && m.processes.holds_port(old), "left as it was");
        assert_eq!(r.workers.front_port(&target(0)), Some(port), "the version before is still the front");
        let new = m.processes.pids()[1];
        assert!(m.processes.is_alive(new) && !m.processes.holds_port(new), "the new version is up, without the port");
    }

    /// The order of a handover. A new version that cannot start leaves
    /// the port with the old front, which goes on serving.
    #[tokio::test]
    async fn a_new_version_that_cannot_start_leaves_the_port_with_the_old_one() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        m.processes.behave(Behaviour::Ends { printed: "thread 'main' panicked\n".into(), exit: Exit::Code(101) });
        let mut next = target(0);
        next.image = "weft-worker:def".into();
        let e = r.front(&next, Some(port)).await.expect_err("it cannot start");
        assert!(WorkerWontStart::is(&e), "{e:#}");
        assert!(m.processes.holds_port(old) && m.processes.signals().iter().all(|(pid, _)| *pid != old), "the old front was never asked for the port");
        assert_eq!(r.workers.front_port(&target(0)), Some(port));
    }

    /// A new version that is up and cannot take the port gives it back:
    /// the old front serves the project's callers again.
    #[tokio::test]
    async fn a_port_the_new_version_cannot_take_goes_back_to_the_old_one() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        m.processes.next_front_takes_nothing();
        let mut next = target(0);
        next.image = "weft-worker:def".into();
        let refused = format!("{:#}", r.front(&next, Some(port)).await.unwrap_err());
        assert!(refused.contains("went back to the version before"), "{refused}");
        assert!(m.processes.holds_port(old) && m.processes.signals().is_empty(), "the old front holds the port again");
        assert_eq!(r.workers.front_port(&target(0)), Some(port), "and is still the front");
        let again = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        assert_eq!(again.base_url, format!("http://127.0.0.1:{}", m.processes.spawns()[0].env["PORT"]), "its calls go to it as before");
    }

    /// A port a program that is not weft's holds is said as such, and the
    /// project is no front on it any more, so the install gives it
    /// another.
    #[tokio::test]
    async fn a_port_another_program_holds_is_said_as_taken() {
        let m = Machine::new();
        let outside = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = outside.local_addr().unwrap().port();
        let r = m.runner();
        let e = r.front(&target(0), Some(port)).await.expect_err("taken");
        assert_eq!(PortTaken::of(&e), Some(port), "{e:#}");
        assert!(r.workers.fronts.lock().is_empty(), "no front on that port");
    }

    /// An old front that gives no answer keeps the port, with what runs on
    /// it, until it has answered nothing for so long that it is hung: then
    /// weft kills it, and the same handover goes on, though the killed
    /// process lets go of the port only a while after.
    #[tokio::test(start_paused = true)]
    async fn a_hung_front_gives_way_at_a_handover_once_its_port_is_free() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        m.processes.goes_silent(old);
        m.processes.lingers(old, 5);
        let mut next = target(0);
        next.image = "weft-worker:def".into();

        let began = tokio::time::Instant::now();
        r.front(&next, Some(port)).await.unwrap();
        assert!(began.elapsed() >= HUNG_AFTER, "one silence proves nothing");
        assert_eq!(m.processes.signals(), vec![(old, Signal::Kill)], "hung: killed by weft");
        assert!(m.processes.holds_port(m.processes.pids()[1]), "the new version holds the port, at the same address");
    }

    /// The front is starting again when a new version takes over: the
    /// handover waits for that start, so the port moves off the worker it
    /// ends with, and the project keeps its address.
    #[tokio::test]
    async fn a_handover_waits_for_the_front_before_to_finish_starting_again() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = Arc::new(m.runner());
        r.front(&target(0), Some(port)).await.unwrap();
        let crashed = m.processes.pids()[0];
        m.processes.signal(crashed, Signal::Kill).unwrap();
        m.processes.spawned.notified().await;
        // The front starts again on a call, and is not answering yet.
        let again = crashed + 1;
        m.processes.goes_silent(again);
        let caller = r.clone();
        let call = tokio::spawn(async move { caller.endpoint(&target(0), Patience::Brief).await });
        m.processes.spawned.notified().await;

        let mut next = target(0);
        next.image = "weft-worker:def".into();
        let mover = r.clone();
        let handover = tokio::spawn(async move { mover.front(&next, Some(port)).await });
        // Only the port is left to move, and the handover waits for it: on
        // the gate of the front before, which its start holds. One that
        // does not wait is done by itself.
        let gate = r.workers.gates.lock().await[&r.workers.name_of(&target(0), Some(port))].clone();
        let (kept_here, map, starting) = (1, 1, 1);
        while !handover.is_finished() && Arc::strong_count(&gate) == kept_here + map + starting {
            tokio::task::yield_now().await;
        }
        if handover.is_finished() {
            panic!("the handover did not wait for the front before, half started: {:?}", handover.await);
        }
        m.processes.speaks_again(again);
        call.await.unwrap().unwrap();
        handover.await.unwrap().expect("no other program ever held the port");
        assert!(m.processes.holds_port(again + 1) && !m.processes.holds_port(again), "the port is with the new version");
        assert!(m.processes.is_alive(again));
    }

    /// A front that just gave its port up served callers weft knows
    /// nothing of until then: its idle window starts at the handover,
    /// however long ago weft last called it.
    #[tokio::test]
    async fn a_front_is_not_idle_the_moment_it_gives_its_port_up() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        m.clock.advance(Duration::from_secs(3600));
        let mut next = target(0);
        next.image = "weft-worker:def".into();
        r.front(&next, Some(port)).await.unwrap();
        r.sweep_idle().await.unwrap();
        assert!(m.processes.signals().is_empty(), "its window just began");
        m.clock.advance(Duration::from_secs(301));
        r.sweep_idle().await.unwrap();
        assert_eq!(m.signalled(Signal::Term), vec![old]);
    }

    /// A version made the front again while its old front still runs has
    /// that worker take the port back: no second worker of the same name.
    #[tokio::test]
    async fn a_version_made_the_front_again_takes_the_port_back() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let _call = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let mut next = target(0);
        next.image = "weft-worker:def".into();
        r.front(&next, Some(port)).await.unwrap();
        let (first, second) = (m.processes.pids()[0], m.processes.pids()[1]);

        r.front(&target(0), Some(port)).await.unwrap();
        assert!(m.processes.holds_port(first) && !m.processes.holds_port(second), "the first version holds the port again");
        assert_eq!(m.processes.spawns().len(), 2, "nothing new was started");
        assert!(m.processes.signals().is_empty());
    }

    /// The worker a program had on a loopback port is never stopped when
    /// the program becomes the front, whatever it is running: the front
    /// starts beside it and takes the calls after, and the old worker goes
    /// once idle like any other.
    #[tokio::test]
    async fn a_busy_worker_is_never_stopped_when_its_program_becomes_the_front() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        let on_loopback = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let loopback = m.processes.pids()[0];
        r.front(&target(0), Some(port)).await.unwrap();
        let front = m.processes.pids()[1];
        assert!(m.processes.signals().is_empty() && m.processes.is_alive(loopback), "its call goes on");
        let on_front = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        assert_eq!(on_front.base_url, format!("http://127.0.0.1:{}", m.processes.spawns()[1].env["PORT"]), "the calls after go to the front");
        drop(on_front);

        m.clock.advance(Duration::from_secs(600));
        r.sweep_idle().await.unwrap();
        assert!(m.processes.is_alive(loopback), "still held");
        drop(on_loopback);
        m.clock.advance(Duration::from_secs(301));
        r.sweep_idle().await.unwrap();
        assert!(m.signalled(Signal::Term).contains(&loopback), "idle now, it goes");
        assert!(m.processes.is_alive(front), "the front stays");
    }

    /// Serving: a call to a worker that runs costs no question to it.
    #[tokio::test]
    async fn a_serving_worker_takes_calls_with_no_look_at_it() {
        let m = Machine::new();
        let r = m.runner();
        let first = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let pid = m.processes.pids()[0];
        // Nothing listens at its address any more: a look would see it.
        m.processes.stop_serving(pid);
        let asked = m.processes.questions.load(Ordering::SeqCst);
        let unchecked = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        assert_eq!(unchecked.base_url, first.base_url);
        assert_eq!(m.processes.questions.load(Ordering::SeqCst), asked, "no question before the call");
    }

    /// Starting: a worker that has not answered yet takes no call, and a
    /// call for it waits behind the start instead of making one of its
    /// own, so calls that come together share one worker.
    #[tokio::test]
    async fn a_call_waits_behind_a_start_and_goes_nowhere_meanwhile() {
        let m = Machine::new();
        let r = m.runner();
        let starting = r.workers.gate(&r.workers.name_of(&target(0), None)).await;
        assert!(r.workers.up(&target(0)).is_none(), "nothing to route to yet");
        let wanted = target(0);
        let mut call = Box::pin(r.endpoint(&wanted, Patience::Brief));
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut call).await.is_err(), "it waits for the start");
        assert!(m.processes.pids().is_empty(), "and starts nothing itself meanwhile");
        drop(starting);
        let (first, second) = tokio::join!(call, r.endpoint(&wanted, Patience::Brief));
        assert_eq!(first.unwrap().base_url, second.unwrap().base_url);
        assert_eq!(m.processes.pids().len(), 1, "one start for both");
    }

    /// Draining: a worker that says it is finishing its runs is never
    /// ended by weft, however long they take. Calls go to another started
    /// in its place, under a name of its own, and the drained one is
    /// forgotten once it ended by itself.
    #[tokio::test]
    async fn a_draining_worker_is_never_stopped_and_another_takes_its_calls() {
        let m = Machine::new();
        let r = m.runner();
        let first = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let old = m.processes.pids()[0];
        drop(first);
        m.processes.drains(old);
        r.call_ended(&target(0), weft_platform_traits::WorkerCall::NoAnswer { connect: true });
        let next = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        assert_eq!(next.base_url, format!("http://127.0.0.1:{}", m.processes.spawns()[1].env["PORT"]), "the call goes to the new one");
        assert!(m.processes.signals().is_empty() && m.processes.is_alive(old), "the draining one is left to finish");
        let slot = r.workers.name_of(&target(0), None);
        let names: Vec<String> = m.registry().into_iter().map(|e| e.name).collect();
        assert_eq!(names, vec![slot.clone(), format!("{slot}-2")], "two processes, two names, so two logs and scratch folders");

        for _ in 0..100 {
            m.clock.advance(Duration::from_secs(3600));
            r.sweep_idle().await.unwrap();
        }
        assert!(m.processes.is_alive(old) && m.processes.signals().is_empty(), "days later, it still finishes its runs");
        // It ends by itself.
        m.processes.signal(old, Signal::Kill).unwrap();
        r.sweep_idle().await.unwrap();
        let names: Vec<String> = m.registry().into_iter().map(|e| e.name).collect();
        assert!(!names.contains(&slot), "forgotten once it ended: {names:?}");
    }

    /// A worker that hangs while it finishes its runs is killed like any
    /// other, one of this life or one an earlier life left.
    #[tokio::test(start_paused = true)]
    async fn a_worker_that_hangs_while_it_finishes_is_killed_whichever_life_started_it() {
        let m = Machine::new();
        let earlier_life = m.runner();
        drop(earlier_life.endpoint(&target(0), Patience::Brief).await.unwrap());
        drop(earlier_life.endpoint(&target(1), Patience::Brief).await.unwrap());
        drop(earlier_life);

        let r = m.runner();
        let mut mine = target(0);
        mine.image = "weft-worker:def".into();
        drop(r.endpoint(&mine, Patience::Brief).await.unwrap());
        let all = m.processes.pids();
        assert_eq!(all.len(), 3);
        for pid in &all {
            m.processes.deaf(*pid);
            m.processes.drains(*pid);
        }
        r.sweep_idle().await.unwrap();
        for pid in &all {
            m.processes.goes_silent(*pid);
        }
        m.sweep_until_hung(&r).await;
        let mut killed = m.signalled(Signal::Kill);
        killed.sort();
        assert_eq!(killed, all);
        assert!(m.registry().is_empty());
    }

    /// Hung against slow: a worker idle until then, whose lease ran out
    /// long ago as an idle one's does, takes a run and leaves a question
    /// unanswered now and then, half a minute apart. It is never stopped
    /// for that. Only one that answered nothing for the whole of
    /// [`HUNG_AFTER`] is killed, calls on it or not, and replaced. Its runs
    /// are let go of there and then: its lease may hold them for days when
    /// they wait on a person.
    #[tokio::test(start_paused = true)]
    async fn a_slow_worker_is_never_stopped_and_a_hung_one_is_replaced_and_its_runs_let_go() {
        let m = Machine::new();
        let r = m.runner();
        drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());
        let pid = m.processes.pids()[0];
        m.clock.advance(Duration::from_secs(250));
        let silent = weft_platform_traits::WorkerCall::NoAnswer { connect: false };
        let held = r.endpoint(&target(0), Patience::Brief).await.unwrap();

        for _ in 0..10 {
            m.processes.goes_silent(pid);
            r.call_ended(&target(0), silent);
            let slow = r.endpoint(&target(0), Patience::Brief).await.unwrap();
            assert_eq!(slow.base_url, held.base_url, "calls still go to it");
            m.processes.speaks_again(pid);
            m.clock.advance(Duration::from_secs(30));
            tokio::time::sleep(Duration::from_secs(30)).await;
            r.sweep_idle().await.unwrap();
        }
        assert!(m.processes.signals().is_empty() && m.processes.spawns().len() == 1, "never stopped");
        let asked = m.processes.questions.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(m.processes.questions.load(Ordering::SeqCst), asked, "one that answers is watched no more");

        // Hung, with its callers trying it all along.
        m.processes.goes_silent(pid);
        let began = tokio::time::Instant::now();
        while m.processes.signals().is_empty() {
            assert!(began.elapsed() <= HUNG_AFTER + ANSWER_WITHIN, "still not killed");
            r.call_ended(&target(0), silent);
            drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());
        }
        assert!(began.elapsed() >= HUNG_AFTER, "killed after {:?}", began.elapsed());
        let next = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        assert_eq!(m.processes.signals(), vec![(pid, Signal::Kill)], "killed by weft, with a call still on it");
        assert_ne!(next.base_url, held.base_url, "and another started");
        assert_eq!(m.registry().len(), 1, "the hung one is forgotten");
        assert_eq!(*m.leases.gone.lock(), [m.processes.replica_of(pid)], "and its runs are let go of");
    }

    /// Weft held up again and again (its process stopped, the machine out
    /// of breath) while it waits on a worker that gives no answer learns
    /// nothing of it, and never kills it for that. Once weft runs, the same
    /// silence counts.
    #[tokio::test(start_paused = true)]
    async fn a_silence_weft_was_held_up_through_kills_nobody() {
        let m = Machine::new();
        let r = m.runner();
        drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());
        m.processes.goes_silent(m.processes.pids()[0]);
        r.sweep_idle().await.unwrap();
        let asked = m.processes.questions.load(Ordering::SeqCst);
        while m.processes.questions.load(Ordering::SeqCst) < asked + 2 * MISSES_TO_HANG as usize {
            tokio::time::advance(Duration::from_secs(60)).await;
            tokio::task::yield_now().await;
            assert!(m.processes.signals().is_empty(), "killed for weft's own standstill");
        }
        tokio::time::sleep(HUNG_AFTER + ANSWER_WITHIN).await;
        assert_eq!(m.signalled(Signal::Kill), m.processes.pids());
    }

    /// The old worker closes the port only after weft stopped waiting for
    /// its answer: the same handover has the new version listening as soon
    /// as the old one answers again, with no look in between.
    #[tokio::test(start_paused = true)]
    async fn a_release_that_lands_late_has_the_new_version_listening_at_once() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        m.processes.hears_late(old);
        let mut next = target(0);
        next.image = "weft-worker:def".into();
        let began = tokio::time::Instant::now();
        r.front(&next, Some(port)).await.unwrap();
        assert!(began.elapsed() < 2 * ANSWER_WITHIN, "it took {:?}", began.elapsed());
        assert!(m.processes.holds_port(m.processes.pids()[1]) && !m.processes.holds_port(old));
        assert!(m.processes.signals().is_empty() && m.processes.is_alive(old), "the old one keeps its runs");
    }

    /// An order to give the port up that a worker carries out after weft
    /// stopped waiting for its answer: weft never takes the port for held
    /// by a worker that closed it, whichever version it looks at next.
    #[tokio::test(start_paused = true)]
    async fn a_release_that_lands_late_never_loses_the_projects_address() {
        for goes_back in [true, false] {
            let m = Machine::new();
            let port = m.processes.free_port().unwrap();
            let r = m.runner();
            r.front(&target(0), Some(port)).await.unwrap();
            let old = m.processes.pids()[0];
            m.processes.hears_late(old);
            // The new version cannot take it either, so it goes back to the
            // old one, which had closed it by then.
            m.processes.next_front_takes_nothing();
            let mut next = target(0);
            next.image = "weft-worker:def".into();
            let refused = format!("{:#}", r.front(&next, Some(port)).await.unwrap_err());
            assert!(refused.contains("went back to the version before") && m.processes.holds_port(old), "{refused}");
            let (version, worker) = if goes_back {
                (target(0), old)
            } else {
                m.processes.signal(m.processes.pids()[1], Signal::Kill).unwrap();
                (next, old + 2)
            };
            r.front(&version, Some(port)).await.unwrap();
            assert!(m.processes.holds_port(worker), "the address answers again");
        }
    }

    /// Two starts are given one port: the one that finds it taken starts
    /// again on others, and the other's answers are never taken for its
    /// own, so the worker that runs keeps its lease and its runs.
    #[tokio::test]
    async fn two_starts_on_one_port_are_never_taken_for_each_other() {
        let m = Machine::new();
        let r = m.runner();
        let first = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let running = m.processes.pids()[0];
        m.processes.draws_the_ports_of(running);
        let second = r.endpoint(&target(1), Patience::Brief).await.expect("it starts again on other ports");
        assert_ne!(second.base_url, first.base_url);
        assert_eq!(m.processes.spawns().len(), 3, "the taken port cost one start");
        assert!(m.processes.is_alive(running) && !m.leases.gone.lock().contains(&m.processes.replica_of(running)), "the first one's lease is its own");
        let left: Vec<Option<u32>> = m.registry().into_iter().map(|e| e.pid).collect();
        assert_eq!(left, [Some(running), Some(running + 2)]);
    }

    /// The database refuses to end the lease of a worker that is gone: the
    /// worker stays written down, as gone, and the next sweep ends it, of
    /// this life or of the next.
    #[tokio::test]
    async fn a_worker_stays_written_down_until_its_lease_is_ended() {
        for same_life in [true, false] {
            let m = Machine::new();
            let mut r = m.runner();
            drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());
            let pid = m.processes.pids()[0];
            m.processes.signal(pid, Signal::Kill).unwrap();
            m.leases.refuses.store(true, Ordering::SeqCst);
            r.sweep_idle().await.unwrap();
            assert!(m.registry()[0].killed && m.leases.gone.lock().is_empty());
            assert!(r.held_workers().await.unwrap().is_empty(), "nothing of it is left to stop");
            if !same_life {
                r = m.runner();
            }
            r.sweep_idle().await.unwrap();
            assert_eq!(*m.leases.gone.lock(), [m.processes.replica_of(pid)]);
            assert!(m.registry().is_empty());
        }
    }

    /// Stopping the install kills its workers with no database at hand: the
    /// runtime's next life ends their leases, so their runs carry on.
    #[tokio::test]
    async fn the_next_life_lets_go_of_the_runs_of_the_workers_a_stop_killed() {
        let m = Machine::new();
        let r = m.runner();
        drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());
        drop(r);
        let dir = InstallLayout::new(m.install.path()).workers();
        assert_eq!(registry::stop_all(m.processes.as_ref(), &dir).await.unwrap(), 1);
        let next = m.runner();
        next.sweep_idle().await.unwrap();
        assert_eq!(*m.leases.gone.lock(), [m.processes.replica_of(1000)]);
        assert!(m.registry().is_empty());
    }

    /// The machine's own processes, seen by a weft that dies right after a
    /// start, before it learns anything of the process.
    #[derive(Default)]
    struct DiesAfterASpawn {
        spawned: tokio::sync::Notify,
    }

    #[async_trait]
    impl Processes for DiesAfterASpawn {
        fn spawn(&self, spec: &Spawn) -> anyhow::Result<Spawned> {
            let spawned = MachineProcesses.spawn(spec);
            self.spawned.notify_one();
            spawned
        }
        fn signal(&self, pid: u32, signal: Signal) -> anyhow::Result<()> {
            MachineProcesses.signal(pid, signal)
        }
        async fn started(&self, _pid: u32) -> anyhow::Result<Option<String>> {
            std::future::pending().await
        }
        fn free_port(&self) -> anyhow::Result<u16> {
            MachineProcesses.free_port()
        }
        fn free_ask_port(&self) -> anyhow::Result<u16> {
            MachineProcesses.free_ask_port()
        }
        fn port_taken(&self, port: u16) -> anyhow::Result<bool> {
            MachineProcesses.port_taken(port)
        }
        fn group_left(&self, pid: u32) -> anyhow::Result<bool> {
            MachineProcesses.group_left(pid)
        }
    }

    /// Weft dies right after a worker's process started, before it could
    /// write the process down: the worker ends by itself, and the next life
    /// finds what was written before the start and clears it away.
    #[test]
    fn a_weft_that_dies_right_after_a_start_leaves_no_worker_behind() {
        use std::os::unix::fs::PermissionsExt as _;
        let m = Machine::new();
        // A worker that asks for its name first, the way a real one does,
        // and says in the project's folder what became of it.
        let program = m.workers.path().join("abc/worker");
        let waits = "[ -z \"$WEFT_WAIT_FOR_WORD\" ] || read word || { echo > ended; exit 1; }";
        std::fs::write(&program, format!("#!/bin/sh\n{waits}\necho > ran\n")).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();

        let life = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let processes = Arc::new(DiesAfterASpawn::default());
        let runner = m.runner_on(processes.clone(), Arc::new(UdpAsk::new()));
        life.block_on(async {
            let wanted = target(0);
            tokio::select! {
                _ = runner.endpoint(&wanted, Patience::Brief) => panic!("it never hears that the worker is up"),
                () = processes.spawned.notified() => {}
            }
        });
        let written = m.registry();
        assert_eq!((written.len(), written[0].pid), (1, None), "written down before it is there");
        let scratch = Registry::in_dir(&InstallLayout::new(m.install.path()).workers()).scratch_of(&written[0].name);
        assert!(scratch.is_dir());
        life.shutdown_background();
        drop(runner);

        let (ended, ran) = (m.folder.path().join("ended"), m.folder.path().join("ran"));
        let since = std::time::Instant::now();
        while !ended.exists() && !ran.exists() {
            assert!(since.elapsed() < Duration::from_secs(20), "the worker still waits for a weft that died");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!ran.exists(), "it ran, known to nobody");

        let life = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        life.block_on(async {
            let next = m.runner();
            next.endpoint(&target(0), Patience::Brief).await.unwrap();
        });
        let left: Vec<Option<u32>> = m.registry().into_iter().map(|e| e.pid).collect();
        assert_eq!(left, [Some(1000)], "only the next life's own");
        assert!(!scratch.exists());
    }

    /// Stuck: nodes that never let go of a worker's threads. It is shown,
    /// with for how long, and never stopped for it, however long that is;
    /// its calls still go to it, and a new version takes its port.
    #[tokio::test]
    async fn a_stuck_worker_is_shown_and_left_alone_and_its_port_still_moves() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let pid = m.processes.pids()[0];
        m.processes.holds_its_threads(pid, STUCK_AFTER.as_secs() - 1);
        r.sweep_idle().await.unwrap();
        assert!(r.stuck_workers(target(0).project).await.unwrap().is_empty());
        m.processes.holds_its_threads(pid, 75);
        r.sweep_idle().await.unwrap();
        let stuck = [StuckWorker { pid, for_secs: 75 }];
        assert_eq!(r.stuck_workers(target(0).project).await.unwrap(), stuck);
        assert!(r.stuck_workers(uuid::Uuid::from_u128(8)).await.unwrap().is_empty(), "another project has none");
        drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());

        let mut next = target(0);
        next.image = "weft-worker:def".into();
        r.front(&next, Some(port)).await.unwrap();
        assert!(m.processes.holds_port(m.processes.pids()[1]), "the new version has the address");
        for _ in 0..10 {
            m.clock.advance(Duration::from_secs(3600));
            r.sweep_idle().await.unwrap();
        }
        assert!(m.processes.signals().is_empty() && m.processes.is_alive(pid), "a run may be computing");
        assert_eq!(r.stuck_workers(target(0).project).await.unwrap(), stuck, "still shown");
        m.processes.holds_its_threads(pid, 0);
        r.sweep_idle().await.unwrap();
        assert!(r.stuck_workers(target(0).project).await.unwrap().is_empty());
    }

    /// Weft's own trouble asking (no file or port left to it) says nothing of a worker: nothing changes for a front, its port or
    /// its calls, however long it lasts.
    #[tokio::test]
    async fn weft_failing_to_ask_changes_nothing_for_a_worker() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let mut r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let pid = m.processes.pids()[0];
        Arc::get_mut(&mut r.workers).unwrap().asks = Arc::new(UdpAsk::failing_to_ask());
        for _ in 0..5 {
            m.clock.advance(HUNG_AFTER);
            r.call_ended(&target(0), weft_platform_traits::WorkerCall::NoAnswer { connect: true });
            r.sweep_idle().await.unwrap();
            r.endpoint(&target(0), Patience::Brief).await.unwrap();
        }
        assert_eq!(m.processes.pids(), [pid], "no other was started");
        assert!(m.processes.signals().is_empty() && m.processes.holds_port(pid));
        assert!(r.workers.known.lock()[0].holds_port(), "and it is known to hold the port");
    }

    /// A hung front gets no call from weft that could say so (its callers
    /// reach it on the project's port): the sweep finds it, kills it, and
    /// the next look at the project's address starts the front again on
    /// the port.
    #[tokio::test(start_paused = true)]
    async fn a_hung_front_is_replaced_by_the_sweep_and_the_next_look() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        m.processes.goes_silent(old);
        r.sweep_idle().await.unwrap();
        assert!(m.processes.signals().is_empty(), "one silence proves nothing");
        tokio::time::sleep(HUNG_AFTER).await;
        assert_eq!(m.processes.signals(), vec![(old, Signal::Kill)]);
        let address = r.front(&target(0), Some(port)).await.unwrap();
        assert_eq!(address, weft_core::projects::ProjectAddress::Serving { url: format!("http://127.0.0.1:{port}") });
        assert!(m.processes.holds_port(m.processes.pids()[1]), "the front is back on the project's port");
    }

    // A caller that hangs up while the worker it asked for starts stops
    // nothing: the start goes on, and the next call gets that worker.
    weft_core::stress_test!(
        name: a_caller_that_hangs_up_mid_start_leaves_the_worker_to_the_next,
        runs: 20,
        worker_threads: 4,
        async fn body() {
            let m = Machine::new();
            let r = m.runner();
            m.processes.goes_silent(1000);
            let wanted = target(0);
            tokio::select! {
                _ = r.endpoint(&wanted, Patience::Brief) => panic!("it is not up yet"),
                () = m.processes.spawned.notified() => {}
            }
            m.processes.speaks_again(1000);
            r.endpoint(&wanted, Patience::Brief).await.unwrap();
            assert_eq!(m.processes.pids(), [1000], "one start for both");
            assert_eq!(m.registry().len(), 1);
        }
    );

    // Whoever asked for a worker to be killed and hung up stops nothing: the
    // kill goes on to its end, and the next call gets another worker once
    // the killed one is gone.
    weft_core::stress_test!(
        name: a_caller_that_hangs_up_mid_kill_leaves_nothing_half_killed,
        runs: 20,
        worker_threads: 4,
        async fn body() {
            let m = Machine::new();
            let r = m.runner();
            let wanted = target(0);
            drop(r.endpoint(&wanted, Patience::Brief).await.unwrap());
            m.processes.lingers(1000, 5);
            tokio::select! {
                _ = r.kill_workers(wanted.project) => panic!("the killed one is not gone yet"),
                () = m.processes.signalled.notified() => {}
            }
            r.endpoint(&wanted, Patience::Brief).await.unwrap();
            assert_eq!(m.processes.signals(), [(1000, Signal::Kill)]);
            let left: Vec<Option<u32>> = m.registry().into_iter().map(|e| e.pid).collect();
            assert_eq!(left, [Some(1001)], "the killed one is forgotten, and one other started");
        }
    );

    /// A worker of this life that is known and in no slot (its start broke
    /// off) takes no call and would never be idle: the sweep tells it to
    /// stop all the same.
    #[tokio::test]
    async fn a_worker_in_no_slot_is_still_looked_after() {
        let m = Machine::new();
        let r = m.runner();
        drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());
        r.workers.running.lock().clear();
        r.sweep_idle().await.unwrap();
        assert_eq!(m.signalled(Signal::Term), m.processes.pids());
        r.sweep_idle().await.unwrap();
        assert!(m.registry().is_empty());
    }

    /// The sweep decides on what the worker says once nobody else is
    /// working on it: a slot somebody holds is left to them.
    #[tokio::test]
    async fn the_sweep_leaves_a_worker_somebody_is_working_on() {
        let m = Machine::new();
        let r = m.runner();
        drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());
        m.clock.advance(Duration::from_secs(301));
        let asked = m.processes.questions.load(Ordering::SeqCst);
        let working = r.workers.gate(&r.workers.name_of(&target(0), None)).await;
        r.sweep_idle().await.unwrap();
        assert!(m.processes.questions.load(Ordering::SeqCst) == asked && m.processes.signals().is_empty(), "not even looked at");
        drop(working);
        r.sweep_idle().await.unwrap();
        assert_eq!(m.signalled(Signal::Term), m.processes.pids());
    }

    /// The runner hears a worker's process end, so the next call starts
    /// another with no failed call in between.
    #[tokio::test]
    async fn a_worker_whose_process_ended_is_replaced_on_the_next_call() {
        let m = Machine::new();
        let r = m.runner();
        drop(r.endpoint(&target(0), Patience::Brief).await.unwrap());
        let pid = m.processes.pids()[0];
        m.processes.signal(pid, Signal::Kill).unwrap();
        r.endpoint(&target(0), Patience::Brief).await.unwrap();
        assert_eq!(m.processes.spawns().len(), 2);
        assert_eq!(m.registry().len(), 1, "the one that ended is forgotten");
    }

    /// A program kept warm on a loopback port is no longer kept warm once
    /// it is the front, so the project never keeps two warm copies.
    #[tokio::test]
    async fn a_warm_worker_is_let_go_once_its_program_is_the_front() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let r = m.runner();
        r.prepare(&target(1)).await.unwrap();
        let loopback = m.processes.pids()[0];
        r.front(&target(1), Some(port)).await.unwrap();
        r.prepare(&target(1)).await.unwrap();
        assert_eq!(m.processes.spawns().len(), 2, "the front, beside it, and no third copy");
        m.clock.advance(Duration::from_secs(3600));
        r.sweep_idle().await.unwrap();
        assert!(m.signalled(Signal::Term).contains(&loopback));
        assert!(m.processes.is_alive(m.processes.pids()[1]), "the front stays");
    }

    /// A worker kept warm, then not (a prepare with other settings), is
    /// kept warm again by a prepare with its own settings, and the other
    /// one goes.
    #[tokio::test]
    async fn a_prepare_keeps_warm_the_worker_its_settings_name() {
        let m = Machine::new();
        let r = m.runner();
        r.prepare(&target(1)).await.unwrap();
        let mut other = target(1);
        other.settings.min_instances = 2;
        r.prepare(&other).await.unwrap();
        r.prepare(&target(1)).await.unwrap();
        let (first, second) = (m.processes.pids()[0], m.processes.pids()[1]);
        assert_eq!(m.processes.spawns().len(), 2, "the first is taken again");
        m.clock.advance(Duration::from_secs(3600));
        r.sweep_idle().await.unwrap();
        assert_eq!(m.signalled(Signal::Term), vec![second], "only the one the last prepare did not name");
        assert!(m.processes.is_alive(first));
    }

    /// A worker started for settings the project no longer has (a run of
    /// an older program resuming) is not kept warm by them: it finishes
    /// and goes once idle.
    #[tokio::test]
    async fn a_worker_for_settings_no_longer_current_starts_cold() {
        let m = Machine::new();
        let r = m.runner();
        r.prepare(&target(1)).await.unwrap();
        let mut older = target(1);
        older.settings.min_instances = 2;
        let held = r.endpoint(&older, Patience::Brief).await.unwrap();
        drop(held);
        let (current, resumed) = (m.processes.pids()[0], m.processes.pids()[1]);
        m.clock.advance(Duration::from_secs(3600));
        r.sweep_idle().await.unwrap();
        assert_eq!(m.signalled(Signal::Term), vec![resumed], "only the one the project's calls no longer go to");
        assert!(m.processes.is_alive(current));
    }

    /// A worker that cannot be stopped is named, and the sweep still tries
    /// every other one.
    #[tokio::test]
    async fn a_sweep_tries_every_worker_whatever_one_did() {
        let m = Machine::new();
        let stuck = m.earlier("weft-w-stuck", 1, target(0).project);
        let next = m.earlier("weft-w-next", 2, target(0).project);
        m.processes.refusing(stuck.pid);
        let r = m.runner();
        let e = format!("{:#}", r.sweep_idle().await.unwrap_err());
        assert!(e.contains(&stuck.name) && e.contains("kill -9 1"), "{e}");
        assert_eq!(m.signalled(Signal::Term), vec![next.pid], "the next one is told all the same");
    }

    /// A worker that cannot be written down is not started: nothing would
    /// ever stop it.
    #[tokio::test]
    async fn a_worker_that_cannot_be_written_down_is_not_started() {
        let m = Machine::new();
        let r = m.runner();
        std::fs::create_dir_all(InstallLayout::new(m.install.path()).workers().join("running.json")).unwrap();
        let e = format!("{:#}", r.endpoint(&target(0), Patience::Brief).await.unwrap_err());
        assert!(e.contains("could not write it down"), "{e}");
        assert!(m.processes.spawns().is_empty());
    }

    /// Killing a project's workers waits for a start of one in progress,
    /// so the worker it starts is killed too, never left serving after.
    #[tokio::test]
    async fn killing_a_projects_workers_waits_for_a_start_in_progress() {
        let m = Machine::new();
        let r = m.runner();
        r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let starting = r.workers.gate(&r.workers.name_of(&target(0), None)).await;
        let mut kill = Box::pin(r.kill_workers(target(0).project));
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut kill).await.is_err(), "it waits for the start");
        assert!(m.signalled(Signal::Kill).is_empty());
        drop(starting);
        kill.await.unwrap();
        assert_eq!(m.signalled(Signal::Kill), vec![m.processes.pids()[0]]);
    }

    /// The runtime restarted: the project's front from its earlier life
    /// gives the port up to the new life's front and is told to stop,
    /// which lets it finish what it runs. It is never killed.
    #[tokio::test]
    async fn a_front_an_earlier_life_left_hands_the_port_over_and_finishes_its_runs() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let earlier_life = m.runner();
        earlier_life.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        // It has a run that cannot pause: told to stop, it goes on.
        m.processes.deaf(old);
        drop(earlier_life);

        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        let new = m.processes.pids()[1];
        assert!(m.processes.holds_port(new) && !m.processes.holds_port(old), "the port moved to this life's front");
        assert_eq!(m.processes.closed_the_port(), 0, "though the runtime that opened it is gone");
        assert_eq!(m.processes.signals(), vec![(old, Signal::Term)], "told to stop, never killed");
        assert!(m.processes.is_alive(old), "it finishes what it runs");
    }

    /// A sweep that comes before this life's front is up leaves the front
    /// the earlier life started its port, so the project goes on answering.
    /// With nobody to hand it to, that front is told to stop all the same.
    #[tokio::test]
    async fn a_front_an_earlier_life_left_answers_until_this_lifes_is_up() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let earlier_life = m.runner();
        earlier_life.front(&target(0), Some(port)).await.unwrap();
        let old = m.processes.pids()[0];
        drop(earlier_life);

        let r = m.runner();
        m.clock.advance(HANDED_WITHIN - Duration::from_secs(1));
        r.sweep_idle().await.unwrap();
        assert!(m.processes.signals().is_empty() && m.processes.holds_port(old), "its callers are answered");
        m.clock.advance(Duration::from_secs(1));
        r.sweep_idle().await.unwrap();
        assert_eq!(m.signalled(Signal::Term), vec![old]);
    }

    /// A worker an earlier life left that a weft from before workers gave
    /// their port up started cannot be asked for it: it is stopped, so the
    /// project keeps its address. A pid another program took since is
    /// never signalled.
    #[tokio::test]
    async fn a_front_from_before_ports_were_handed_over_is_stopped() {
        let m = Machine::new();
        let port = m.processes.free_port().unwrap();
        let old = m.earlier("weft-w-old", 1, target(0).project);
        let other = m.earlier("weft-w-other-project", 2, uuid::Uuid::from_u128(9));
        let reused = m.earlier("weft-w-reused", 3, target(0).project);
        m.processes.running(3, "another program");
        let r = m.runner();
        r.front(&target(0), Some(port)).await.unwrap();
        assert_eq!(m.signalled(Signal::Term), vec![old.pid], "only this project's, and never a pid another program holds");
        assert!(!m.processes.is_alive(old.pid) && m.processes.spawns().len() == 1);
        let names: Vec<String> = m.registry().into_iter().map(|e| e.name).collect();
        assert!(!names.contains(&old.name) && !names.contains(&reused.name), "both gone from weft's sight: {names:?}");
        assert!(names.contains(&other.name), "another project's is left to the sweep");
    }

    /// Killing a project's workers kills every one it has, this life's and
    /// an earlier one's, and forgets them.
    #[tokio::test]
    async fn killing_a_projects_workers_kills_them_outright() {
        let m = Machine::new();
        let earlier = m.earlier("weft-w-old", 1, target(0).project);
        let r = m.runner();
        r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let mine = m.processes.pids()[0];
        r.kill_workers(target(0).project).await.unwrap();
        let mut killed = m.signalled(Signal::Kill);
        killed.sort();
        assert_eq!(killed, vec![earlier.pid, mine]);
        assert!(m.registry().is_empty());
        assert!(m.signalled(Signal::Term).is_empty(), "killed, not asked to stop");
        r.endpoint(&target(0), Patience::Brief).await.unwrap();
        assert_eq!(m.processes.spawns().len(), 2, "a call after it starts a new one");
    }

    /// A worker that ends on a taken port was given a free port another
    /// program took meanwhile: a start tried again, never a build that
    /// cannot run. The same exit without the line is the program's own.
    #[test]
    fn a_free_port_taken_meanwhile_is_a_start_tried_again() {
        let project = uuid::Uuid::from_u128(7);
        let said = format!("{WORKER_PORT_TAKEN_LINE} 127.0.0.1:40001\n");
        let e = start_failure(project, Exit::Code(WORKER_PORT_TAKEN_EXIT), &said);
        assert!(e.is::<DrawnPortTaken>() && PortTaken::of(&e).is_none() && !WorkerWontStart::is(&e), "{e:#}");
        let e = start_failure(project, Exit::Code(WORKER_PORT_TAKEN_EXIT), "something else\n");
        assert!(WorkerWontStart::is(&e), "the code alone is not the line: {e:#}");
    }

    /// A worker killed from outside says nothing of the build; one that
    /// exits of its own cannot run it.
    #[test]
    fn a_killed_worker_is_no_build_that_cannot_start() {
        let project = uuid::Uuid::from_u128(7);
        assert!(!WorkerWontStart::is(&start_failure(project, Exit::Signal(9), "")));
        let e = start_failure(project, Exit::Code(101), "thread 'main' panicked");
        assert!(WorkerWontStart::is(&e) && format!("{e:#}").contains("code 101") && format!("{e:#}").contains("panicked"), "{e:#}");
    }

    /// A worker that exits as it starts, and one whose program is gone,
    /// are told apart as workers that cannot start: what runs on that
    /// build ends rather than waits. Nothing of the one that exited is
    /// left behind.
    #[tokio::test]
    async fn a_worker_that_cannot_start_is_told_apart() {
        let m = Machine::new();
        m.processes.behave(Behaviour::Ends { printed: "thread 'main' panicked\n".into(), exit: Exit::Code(101) });
        let r = m.runner();
        let e = r.endpoint(&target(0), Patience::Brief).await.expect_err("exited");
        assert!(WorkerWontStart::is(&e) && format!("{e:#}").contains("panicked"), "{e:#}");
        assert!(m.registry().is_empty());
        assert!(!m.install.path().join(format!("workers/logs/{}.log", r.workers.name_of(&target(0), None))).exists(), "its last lines are in the error");

        let mut gone = target(0);
        gone.image = "weft-worker:fff".into();
        let e = r.endpoint(&gone, Patience::Brief).await.expect_err("no program");
        assert!(WorkerWontStart::is(&e) && format!("{e:#}").contains("weft-worker:fff"), "{e:#}");
    }

    #[tokio::test]
    async fn an_idle_worker_is_stopped_but_never_one_in_use_or_kept_warm() {
        let m = Machine::new();
        let r = m.runner();
        let held = r.endpoint(&target(0), Patience::Brief).await.unwrap();
        let pid = m.processes.pids()[0];
        let stopped = || m.signalled(Signal::Term).contains(&pid);
        m.clock.advance(Duration::from_secs(600));
        r.sweep_idle().await.unwrap();
        assert!(!stopped(), "a worker a caller holds stays up");

        drop(held);
        m.clock.advance(Duration::from_secs(299));
        r.sweep_idle().await.unwrap();
        assert!(!stopped(), "inside the idle window");
        m.clock.advance(Duration::from_secs(2));
        m.processes.driving.store(1, Ordering::SeqCst);
        r.sweep_idle().await.unwrap();
        assert!(!stopped(), "a run nobody holds a call for still goes on");
        m.processes.driving.store(0, Ordering::SeqCst);
        m.clock.advance(Duration::from_secs(301));
        r.sweep_idle().await.unwrap();
        assert!(stopped(), "past the idle window");
        assert!(m.registry().is_empty());
        assert!(!m.install.path().join(format!("workers/scratch/{}", r.workers.name_of(&target(0), None))).exists(), "its scratch folder goes with it");

        let warm = m.runner();
        warm.prepare(&target(1)).await.unwrap();
        let warm_pid = *m.processes.pids().last().unwrap();
        m.clock.advance(Duration::from_secs(3600));
        warm.sweep_idle().await.unwrap();
        assert!(!m.signalled(Signal::Term).contains(&warm_pid), "min_instances keeps it up");

        // The settings change: the warm worker is no longer kept up, and
        // stops once idle like any other.
        warm.prepare(&target(0)).await.unwrap();
        warm.sweep_idle().await.unwrap();
        assert!(m.signalled(Signal::Term).contains(&warm_pid), "a worker started with other settings goes once idle");
    }

    #[tokio::test]
    async fn a_worker_an_earlier_life_left_running_is_told_to_stop_and_forgotten_once_gone() {
        let m = Machine::new();
        let old = m.earlier("weft-w-old", 1, target(0).project);
        let done = m.earlier("weft-w-done", 2, target(0).project);
        m.processes.deaf(old.pid);
        m.processes.signal(done.pid, Signal::Kill).unwrap();
        let r = m.runner();
        r.endpoint(&target(0), Patience::Brief).await.unwrap();
        r.sweep_idle().await.unwrap();
        r.sweep_idle().await.unwrap();
        let told = m.signalled(Signal::Term);
        assert_eq!(told, vec![old.pid], "told once, and only it");
        let names: Vec<String> = m.registry().into_iter().map(|e| e.name).collect();
        assert!(names.contains(&old.name), "kept while it runs");
        assert!(!names.contains(&done.name), "one gone is forgotten");
        assert!(names.contains(&r.workers.name_of(&target(0), None)), "this life's own is never touched");
    }

    /// Forgetting an image takes every worker running the program from it,
    /// and leaves anything else.
    #[tokio::test]
    async fn forgetting_an_image_kills_the_workers_on_it() {
        let m = Machine::new();
        let old = m.earlier("weft-w-old", 1, target(0).project);
        let r = m.runner();
        r.endpoint(&target(0), Patience::Brief).await.unwrap();
        r.forget_image("weft-worker:old").await.unwrap();
        assert_eq!(m.signalled(Signal::Kill), vec![old.pid]);
        assert_eq!(m.registry().len(), 1, "the worker on another image stays");
    }

    /// A worker's environment is fixed when it starts, so other settings
    /// name another worker.
    #[test]
    fn other_settings_name_another_worker_on_the_same_image() {
        let project = uuid::Uuid::from_u128(7);
        let one = worker_name(project, "weft-worker:abc", &target(0).settings);
        let other = worker_name(project, "weft-worker:abc", &target(1).settings);
        assert_ne!(one, other);
        assert_eq!(one, worker_name(project, "weft-worker:abc", &target(0).settings), "the same three, the same name");
        let same_image = worker_image_prefix(project, "weft-worker:abc");
        assert!(one.starts_with(&same_image) && other.starts_with(&same_image));
        assert!(!worker_name(project, "weft-worker:def", &target(0).settings).starts_with(&same_image));
    }

    /// A worker runs at its install's clock factor, so its claim heartbeat
    /// keeps pace with the claim length the broker sets.
    #[test]
    fn a_worker_runs_at_its_installs_pace() {
        let mut cfg = Machine::new().cfg();
        let secret = weft_core::caller_token::ProjectSecret::of(b"s", uuid::Uuid::nil());
        assert!(!worker_env(&target(0), &cfg, &secret, "t", LISTEN, Path::new("/s"), &entry()).contains_key(weft_core::time_scale::TIME_SCALE_ENV), "real time says nothing");
        cfg.time_scale = 0.05;
        assert_eq!(worker_env(&target(0), &cfg, &secret, "t", LISTEN, Path::new("/s"), &entry())[weft_core::time_scale::TIME_SCALE_ENV], "0.05");
    }

    /// A worker runs the program's own code, so it is given its project's
    /// secret and never the install's.
    #[test]
    fn a_worker_holds_its_projects_secret_and_never_the_installs() {
        let cfg = Machine::new().cfg();
        let secret = weft_core::caller_token::ProjectSecret::of(&cfg.install_secret, target(0).project);
        let env = worker_env(&target(0), &cfg, &secret, "t", LISTEN, Path::new("/s"), &entry());
        assert_eq!(env["WEFT_PROJECT_SECRET"], secret.to_hex());
        assert!(!env.contains_key("WEFT_CALLER_TOKEN_SECRET"));
        let install = hex::encode(&cfg.install_secret);
        assert!(env.values().all(|v| !v.contains(&install)), "{env:?}");
    }
}
