//! Engine-side `ContextHandle`. Lifecycle events go straight to
//! the journal via the broker. Control-plane round-trips (a wait's
//! registration, `register_signal`) go through the dispatcher's task
//! queue (also via the broker): the worker enqueues a task row and waits
//! for completion. A firing picked up again (after a pause or a crash) is
//! handed what it carries on from by the loop driver, out of the
//! journal's fold ([`FiringResume`]): the state it saved, the waits it
//! made by number, and the wait it paused in.
//!
//! Infra-provision (the engine-side counterpart to user code's
//! `Node::provision_infra` returning an `InfraSpec`) is driven by the loop
//! driver, NOT by methods on `RunnerHandle`. The loop driver calls
//! `node.provision_infra` and hands the returned spec to
//! `apply_via_supervisor`, which enqueues an `Apply` lifecycle command
//! and waits on it. The supervisor that owns the project compiles,
//! hashes, decides skip / fresh / replace and applies. Once apply completes,
//! the loop driver runs the node's body with `Phase::InfraSetup`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use futures::TryStreamExt;
use serde_json::Value;
use tokio::sync::mpsc;

use weft_core::bus::{BusEntry, BusEntryKind, BusHandle, BusInner, BusOptions, BusRegistry};
use weft_core::cancellation::CancellationFlag;
use weft_core::liveness::{FiringLocation, WaitLiveness};
use weft_core::context::{ContextHandle, LogLevel};
use weft_core::error::{WeftError, WeftResult};
use weft_core::node::NodeOutput;
use weft_core::primitive::{AwaitEnd, RecordedWait, SignalSpec};
use weft_core::run::saved::{Counters, Positions, SavedState};
use weft_core::weft_type::WeftType;
use weft_core::RunId;

use crate::now_unix;
use crate::wait_tracker::{DeliveryGate, WaitTracker};
use weft_journal::{RunEvent, JournalClient};

use weft_task_wire::tasks as task_store;
use weft_task_wire::{InfraReader, TaskKind, TaskStoreClient};

/// How often a run that `stop_tagged` reached warns while it waits for
/// its own stop to land.
const SELF_STOP_BREADCRUMB: Duration = Duration::from_secs(60);

/// Namespace of the digest of a program call's content in its key
/// (`RunnerHandle::program_call`): generated once and frozen.
const PROGRAM_CALL_CONTENT_NAMESPACE: uuid::Uuid = uuid::Uuid::from_u128(0x2b8f_04d7_6e1c_4a93_b5f2_9d07_3c6a_e481);

/// What a program call asks, as its key carries it: the call, and the
/// project it is made on and whether it may stop its own run where they are
/// not the plain ones (the run's own project, [`weft_core::StopSelf::Keep`]).
/// Those add nothing, so the key of a plain call stays what it has always
/// been: what such a call made is named after it
/// (`weft_core::program::program_call_id`), across an update too.
fn program_call_digest(
    call: &weft_core::program::ProgramCall,
    stop_self: weft_core::StopSelf,
    project: Option<uuid::Uuid>,
) -> serde_json::Result<String> {
    let mut asked = serde_json::to_vec(call)?;
    if project.is_some() || stop_self != weft_core::StopSelf::Keep {
        asked.extend(serde_json::to_vec(&(project, stop_self))?);
    }
    Ok(uuid::Uuid::new_v5(&PROGRAM_CALL_CONTENT_NAMESPACE, &asked).simple().to_string())
}

/// Namespace of the ids of instance tokens a program mints
/// (`ctx.tokens().mint_for_instance`): generated once and frozen.
const MINTED_TOKEN_NAMESPACE: uuid::Uuid = uuid::Uuid::from_u128(0x7c3e_51a9_d2b4_4f86_a0e1_6b9d_2c4f_8e13);

/// What the firing at `at` took off its stream inputs (`feeds`) and the
/// record does not hold yet, as the row that puts it there; `None` when
/// there is nothing.
pub(crate) fn takes_to_record(feeds: &[Arc<weft_core::generator::GeneratorFeed>], run_id: RunId, at: &FiringLocation) -> Option<RunEvent> {
    let taken: Vec<String> = feeds.iter().flat_map(|feed| feed.takes_to_record()).map(|id| id.to_string()).collect();
    (!taken.is_empty()).then(|| RunEvent::PulsesConsumed {
        run_id,
        node_id: at.node_id.clone(),
        frames: at.frames.clone(),
        pulse_ids: taken,
        at_unix: now_unix(),
    })
}

/// Serialize a frame stack into the canonical string used in task dedup keys.
/// One definition so the register-signal and program-call task dedup
/// keys can't drift, and so a serialization failure is surfaced
/// (a swallowed `unwrap_or_default()` would collapse distinct firings to
/// the same empty key and silently drop a task). Frame-stack
/// serialization shouldn't fail in practice, which is exactly why a
/// failure must be loud rather than masked.
fn frames_dedup_key(frames: &weft_core::frames::LoopFrames) -> Result<String, serde_json::Error> {
    serde_json::to_string(frames)
}

/// Bundle of broker-backed clients the engine threads everywhere.
/// Each handle clones cheaply (every field is `Arc<dyn _>`).
#[derive(Clone)]
pub struct EngineClients {
    /// The runtime the worker's standing runs on ([`io_runtime`]): its line
    /// to the broker, its writer lanes and its door's ticks, which keep its
    /// lease. Apart from the threads that serve calls and run node bodies,
    /// so a body that holds a thread for long never lets the lease lapse.
    pub io: tokio::runtime::Handle,
    /// The process's writer lanes (`crate::journal_writer`): every run's
    /// record goes through them, and the clients below that name a run
    /// write its record first through them (`crate::record_first`).
    pub writer: Arc<crate::journal_writer::WorkerJournal>,
    /// The runs this worker drives, as the broker holds them: a queued run
    /// claimed, let go, its answers and its cancels.
    pub runs: Arc<dyn RunClient>,
    pub tasks: Arc<dyn TaskStoreClient>,
    pub infra: Arc<dyn InfraReader>,
    /// Broker client for infra applied-state reads + apply enqueue.
    /// Used by the loop driver during `Phase::InfraSetup` to make the
    /// skip/fresh/replace decision locally, then ship the spec to the
    /// supervisor via the `infra_lifecycle_command` table.
    pub infra_state: Arc<dyn InfraStateClient>,
    /// Broker client for fetching the project's `ProjectDefinition`
    /// at run claim time. The worker no longer carries the
    /// definition baked into the binary; it asks the broker, keyed
    /// by `(project_id, definition_hash)`. The worker caches across
    /// runs by hash so consecutive runs of the same shape pay
    /// only one round trip per shape.
    pub project: Arc<dyn ProjectClient>,
    /// Clock the engine uses for every time-related decision
    /// (deadlines, polling intervals). Production passes the
    /// real clock; layer-3 tests pass `FakeClock` so deadlines
    /// can be exercised without burning real wall-clock seconds.
    pub clock: Arc<dyn weft_process::Clock>,
    /// Worker-side storage data path (`ctx.storage(...)`): the
    /// lazily-ensured box endpoint + ensure-then-retry policy.
    /// Production: `crate::storage::WorkerStorage`; tests inject a
    /// fake.
    pub storage: Arc<dyn crate::storage::WorkerStorageOps>,
    /// The connection surface (`ctx.open` resolve/release). Production:
    /// the broker-backed client; tests inject a fake.
    pub access_broker: Arc<dyn AccessBroker>,
    /// Steering other runs (`ctx.tag_run` / `ctx.stop_tagged`).
    /// Production: the broker-backed client; tests inject a fake.
    pub steering: Arc<dyn RunSteeringClient>,
    /// Charges opened by a call whose amount only a later response
    /// states, held process-wide until that response lands.
    pub open_charges: Arc<crate::metering::OpenCharges>,
    /// What the process's line to the broker pushes, which is how a worker
    /// hears that a run it drives is asked to stop.
    pub line: Arc<dyn WorkerLine>,
    /// What the line says about the answers of the runs a worker drives,
    /// as its line watch passes it on to their drives (`crate::worker`).
    pub told: tokio::sync::broadcast::Sender<RunTold>,
    /// What the worker's door asks the broker (`crate::door`).
    pub door_broker: Arc<dyn crate::door::DoorBroker>,
    /// What the worker holds for its runs to share (`weft_core::shared`).
    pub shared: Arc<weft_core::shared::Shared>,
    /// Where the worker gets what its nodes need ([`ProcessSettings::needs_from`]).
    pub needs_from: weft_core::needs::NeedsFrom,
}

/// How this worker process runs, read from its environment
/// ([`ProcessSettings::from_env`]).
#[derive(Debug, Clone, Copy)]
pub struct ProcessSettings {
    pub writer: crate::journal_writer::WriterSettings,
    /// How long a thing its runs share (`ctx.shared`) stays once nothing
    /// uses it: the project's `shared_idle_seconds` worker lever.
    pub shared_idle: std::time::Duration,
    /// Where this worker gets what its nodes need, which a need a node
    /// finds missing is met by (`weft_core::needs::NeedsFrom`).
    pub needs_from: weft_core::needs::NeedsFrom,
}

impl ProcessSettings {
    /// The writer's settings (`WriterSettings::from_env`), the shared idle
    /// window and where the worker's needs come from, which every
    /// platform sets (`weft_core::workers::SHARED_IDLE_ENV`,
    /// `weft_core::needs::NEEDS_FROM_ENV`): a worker started without them
    /// was started wrong, and says so.
    pub fn from_env() -> anyhow::Result<Self> {
        let env = weft_core::workers::SHARED_IDLE_ENV;
        let raw = std::env::var(env).map_err(|_| anyhow::anyhow!("{env} is not set; the platform that started this worker sets it from the project's shared_idle_seconds"))?;
        let seconds: u64 = raw.trim().parse().map_err(|e| anyhow::anyhow!("{env} is not a whole number of seconds: {e}"))?;
        let env = weft_core::needs::NEEDS_FROM_ENV;
        let raw = std::env::var(env).map_err(|_| anyhow::anyhow!("{env} is not set; the platform that started this worker sets it"))?;
        let needs_from = weft_core::needs::NeedsFrom::from_env_value(&raw).map_err(anyhow::Error::msg)?;
        Ok(Self { writer: crate::journal_writer::WriterSettings::from_env()?, shared_idle: std::time::Duration::from_secs(seconds), needs_from })
    }
}

/// What a worker reads off its line to the broker besides answers: the
/// notices the broker pushes, a hold that keeps the line open while the
/// worker must hear them, and when the broker cuts the line open now
/// (`weft_broker_client::line`'s module doc).
pub trait WorkerLine: Send + Sync {
    fn subscribe(&self) -> weft_task_wire::pg_signal::Subscription;
    fn stay_open(&self) -> Box<dyn Send + Sync>;
    fn cut_at(&self) -> tokio::sync::watch::Receiver<Option<weft_broker_client::line::Cut>>;
    /// Replace the open line, missing nothing and telling nobody to look
    /// again (`weft_broker_client::BrokerLink::replace`).
    fn replace(&self) -> futures::future::BoxFuture<'_, anyhow::Result<()>>;
}

impl WorkerLine for weft_broker_client::BrokerLink {
    fn replace(&self) -> futures::future::BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(weft_broker_client::BrokerLink::replace(self))
    }

    fn subscribe(&self) -> weft_task_wire::pg_signal::Subscription {
        weft_broker_client::BrokerLink::subscribe(self)
    }

    fn stay_open(&self) -> Box<dyn Send + Sync> {
        Box::new(weft_broker_client::BrokerLink::stay_open(self))
    }

    fn cut_at(&self) -> tokio::sync::watch::Receiver<Option<weft_broker_client::line::Cut>> {
        weft_broker_client::BrokerLink::cut_at(self)
    }
}

/// A line whose notices are what a test sends into [`TestLine::pushed`],
/// and whose cut is what it sets in [`TestLine::cut`].
#[cfg(test)]
pub(crate) struct TestLine {
    pub pushed: tokio::sync::broadcast::Sender<weft_task_wire::pg_signal::Heard>,
    /// How many holds are taken right now.
    pub held: Arc<std::sync::atomic::AtomicUsize>,
    pub cut: tokio::sync::watch::Sender<Option<weft_broker_client::line::Cut>>,
    /// How many times the line was replaced, each a new line opened now
    /// and cut as the last one was; none while `refuses` is set.
    pub replaced: std::sync::atomic::AtomicUsize,
    pub refuses: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl TestLine {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            pushed: tokio::sync::broadcast::channel(64).0,
            held: Arc::default(),
            cut: tokio::sync::watch::channel(None).0,
            replaced: Default::default(),
            refuses: Default::default(),
        })
    }
}

#[cfg(test)]
impl WorkerLine for TestLine {
    fn replace(&self) -> futures::future::BoxFuture<'_, anyhow::Result<()>> {
        use std::sync::atomic::Ordering;
        Box::pin(async move {
            anyhow::ensure!(!self.refuses.load(Ordering::SeqCst), "the broker is away");
            let cut = (*self.cut.borrow()).expect("a line with a cut is replaced");
            self.replaced.fetch_add(1, Ordering::SeqCst);
            self.cut.send_replace(Some(weft_broker_client::line::Cut { opened: tokio::time::Instant::now(), ..cut }));
            Ok(())
        })
    }

    fn subscribe(&self) -> weft_task_wire::pg_signal::Subscription {
        self.pushed.subscribe().into()
    }

    fn cut_at(&self) -> tokio::sync::watch::Receiver<Option<weft_broker_client::line::Cut>> {
        self.cut.subscribe()
    }

    fn stay_open(&self) -> Box<dyn Send + Sync> {
        struct Hold(Arc<std::sync::atomic::AtomicUsize>);
        impl Drop for Hold {
            fn drop(&mut self) {
                self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        self.held.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::new(Hold(self.held.clone()))
    }
}

impl EngineClients {
    /// The production bundle: every client speaks on the process's one line
    /// to the broker at `broker_url`, and the clock is the real one. The
    /// line, the writer lanes and the door's ticks run on a runtime of their
    /// own, one thread started here ([`Self::io`]). The worker binary is
    /// GENERATED, so it cannot be typechecked with the engine; keeping the composition here means a field added or
    /// renamed on `EngineClients` is a compile error in this crate rather
    /// than a silent break in generated code.
    pub fn from_broker(
        broker_url: &str,
        token: weft_broker_client::TokenSource,
        project_id: uuid::Uuid,
        settings: ProcessSettings,
    ) -> anyhow::Result<Self> {
        let io = io_runtime()?;
        let link = weft_broker_client::BrokerLink::new(broker_url, token).on_runtime(io.clone());
        let record: Arc<dyn weft_journal::RecordClient> = weft_broker_client::BrokerRecordClient::new(link.clone());
        let writer = crate::journal_writer::WorkerJournal::start(record, settings.writer, &io);
        let tasks: Arc<dyn TaskStoreClient> = weft_broker_client::BrokerTaskStoreClient::new(link.clone());
        let broker_infra: Arc<dyn InfraReader> = weft_broker_client::BrokerInfraClient::new(link.clone());
        let broker_access: Arc<dyn AccessBroker> = weft_broker_client::BrokerAccessClient::new(link.clone());
        let broker_storage: Arc<dyn crate::storage::WorkerStorageOps> =
            crate::storage::WorkerStorage::new(link.base_url().to_string(), link.token().clone());
        let steering: Arc<dyn RunSteeringClient> = weft_broker_client::BrokerSteeringClient::new(link.clone());
        Ok(Self {
            shared: weft_core::shared::Shared::new(settings.shared_idle),
            runs: weft_broker_client::BrokerRunClient::new(link.clone()),
            tasks: crate::record_first::RecordFirst::new(tasks, writer.clone()),
            // What the run reads of its infra and its connections is kept
            // between runs, and dropped when the broker says it changed.
            infra: crate::held::HeldInfra::new(crate::record_first::RecordFirst::new(broker_infra, writer.clone()), &link),
            infra_state: weft_broker_client::BrokerInfraStateClient::new(link.clone()),
            project: weft_broker_client::BrokerProjectClient::new(link.clone()),
            clock: Arc::new(weft_process::clock::SystemClock),
            storage: crate::record_first::RecordFirst::new(broker_storage, writer.clone()),
            access_broker: crate::held::HeldAccess::new(crate::record_first::RecordFirst::new(broker_access, writer.clone()), &link),
            steering: crate::record_first::RecordFirst::new(steering, writer.clone()),
            open_charges: crate::metering::OpenCharges::new(),
            line: Arc::new(link.clone()),
            told: run_told(),
            door_broker: crate::door::HeldDoorBroker::new(
                weft_broker_client::BrokerDoorClient::new(link.clone()),
                Arc::new(link.clone()),
                project_id,
            ),
            writer,
            needs_from: settings.needs_from,
            io,
        })
    }
}

/// The process's own small runtime, one thread, for the broker lines, the
/// writer lanes and the door's ticks, started the first time it is asked
/// for. It lives as long as the process: its thread drives it until the
/// process exits. What runs on it keeps every poll short (the lanes encode
/// on the blocking pool): a long one delays the ticks.
pub(crate) fn io_runtime() -> anyhow::Result<tokio::runtime::Handle> {
    static IO: Mutex<Option<tokio::runtime::Handle>> = Mutex::new(None);
    let mut io = IO.lock().expect("the io runtime");
    if let Some(handle) = io.as_ref() {
        return Ok(handle.clone());
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| anyhow::anyhow!("start the worker's io runtime: {e}"))?;
    let handle = runtime.handle().clone();
    std::thread::Builder::new()
        .name("weft-io".into())
        .spawn(move || runtime.block_on(std::future::pending::<()>()))
        .map_err(|e| anyhow::anyhow!("start the worker's io thread: {e}"))?;
    Ok(io.insert(handle).clone())
}

/// What a worker's line says about the answers of the runs it drives, as
/// each waiting run hears it.
#[derive(Debug, Clone)]
pub enum RunTold {
    /// An answer was handed to this run: it reads its own.
    Answered(RunId),
    /// The line may have missed some, and the one read for every run the
    /// worker drives found these answers: each run takes its own.
    Rechecked(Arc<Vec<weft_broker_client::protocol::RunAnswerOf>>),
}

/// A channel for [`RunTold`], sized like the line's own notices: a run
/// that falls behind it reads its answers again.
pub fn run_told() -> tokio::sync::broadcast::Sender<RunTold> {
    tokio::sync::broadcast::channel(1024).0
}

/// The runs a worker drives, as the broker holds them
/// (`weft_broker_client::BrokerRunClient`); a trait so tests drive a
/// worker against a fake.
#[async_trait]
pub trait RunClient: Send + Sync {
    /// Claim queued run `run_id`: it is this worker's, under a
    /// raised epoch. `None` when it is not queued.
    async fn claim(&self, run_id: RunId) -> anyhow::Result<Option<weft_journal::record::Claimed>>;
    /// This worker no longer drives `run_id`, its whole record
    /// written, for `why`.
    async fn let_go(&self, run_id: RunId, why: weft_broker_client::protocol::LetGo) -> anyhow::Result<()>;
    /// The answers waiting for `run_id`'s waits, but the waits in
    /// `taken`, read once.
    async fn answers(&self, run_id: RunId, taken: &[String]) -> anyhow::Result<Vec<weft_broker_client::protocol::RunAnswer>>;
    /// The cancels and the answers waiting for every run this worker
    /// drives, in one read.
    async fn rechecked(&self) -> anyhow::Result<weft_broker_client::protocol::RunRecheckedResponse>;
}

#[async_trait]
impl RunClient for weft_broker_client::BrokerRunClient {
    async fn claim(&self, run_id: RunId) -> anyhow::Result<Option<weft_journal::record::Claimed>> {
        weft_broker_client::BrokerRunClient::claim(self, run_id).await
    }
    async fn let_go(&self, run_id: RunId, why: weft_broker_client::protocol::LetGo) -> anyhow::Result<()> {
        weft_broker_client::BrokerRunClient::let_go(self, run_id, why).await
    }
    async fn answers(&self, run_id: RunId, taken: &[String]) -> anyhow::Result<Vec<weft_broker_client::protocol::RunAnswer>> {
        weft_broker_client::BrokerRunClient::answers(self, run_id, taken).await
    }
    async fn rechecked(&self) -> anyhow::Result<weft_broker_client::protocol::RunRecheckedResponse> {
        weft_broker_client::BrokerRunClient::rechecked(self).await
    }
}

/// What a firing writes about its run: the run's one handle on its record
/// (its `crate::journal_writer::DriveJournal` on a worker, nothing around
/// a node test, which has no run), the spend still being worked out,
/// which the run waits for before it ends (`crate::metering`), and the
/// calls its firings owe when they end (`crate::end_calls`).
#[derive(Clone)]
pub struct RunRecord {
    pub journal: Arc<dyn JournalClient>,
    pub costs: Arc<crate::metering::PendingCostRecords>,
    pub owed: Arc<std::sync::Mutex<weft_journal::OwedCalls>>,
}

impl RunRecord {
    /// A run's record written through `journal`, with nothing being worked
    /// out and nothing owed yet.
    pub fn new(journal: Arc<dyn JournalClient>) -> Self {
        Self { journal, costs: crate::metering::PendingCostRecords::new(), owed: Default::default() }
    }
}

/// Trait surface over `BrokerSteeringClient` so tests can inject a
/// recording fake. Production has one impl: the broker-backed client;
/// both calls are worker-only, and the broker checks the run is the
/// asking worker's.
#[async_trait]
pub trait RunSteeringClient: Send + Sync {
    /// Tag `run_id` with `tags`, synchronously (the rows exist on
    /// return).
    async fn tag_run(&self, run_id: RunId, tags: Vec<String>) -> anyhow::Result<()>;
    /// Queue a stop of every live sibling of `run_id` carrying `tag`.
    /// `true` when the stop reaches `run_id` itself.
    async fn stop_tagged(&self, run_id: RunId, tag: String, stop_self: weft_core::StopSelf) -> anyhow::Result<bool>;
}

#[async_trait]
impl RunSteeringClient for weft_broker_client::BrokerSteeringClient {
    async fn tag_run(&self, run_id: RunId, tags: Vec<String>) -> anyhow::Result<()> {
        <weft_broker_client::BrokerSteeringClient>::tag_run(self, run_id, tags).await
    }
    async fn stop_tagged(&self, run_id: RunId, tag: String, stop_self: weft_core::StopSelf) -> anyhow::Result<bool> {
        Ok(<weft_broker_client::BrokerSteeringClient>::stop_tagged(self, run_id, tag, stop_self).await?.stops_asker)
    }
}

/// Trait surface over `BrokerProjectClient` so tests can inject a
/// hand-rolled fake. Production has one impl: the broker-backed HTTP
/// client. The trait owns the hash-gated fetch contract so the
/// engine doesn't need to know about HTTP statuses.
#[async_trait]
pub trait ProjectClient: Send + Sync {
    /// Fetch the project's `ProjectDefinition` keyed by
    /// `expected_hash`. Returns `Some(def)` on hit (the
    /// `(project_id, hash)` row exists in the broker's
    /// `project_definition` history), `None` on miss (no row for
    /// that hash, a real "not found"). Every other failure
    /// (transport, parse) is an `Err`. There is no "raced" case for
    /// this endpoint: the history table is append-only, so a hash
    /// either has a row or it doesn't.
    async fn fetch_definition(
        &self,
        project_id: uuid::Uuid,
        expected_hash: &str,
    ) -> anyhow::Result<Option<weft_core::ProjectDefinition>>;
}

#[async_trait]
impl ProjectClient for weft_broker_client::BrokerProjectClient {
    async fn fetch_definition(
        &self,
        project_id: uuid::Uuid,
        expected_hash: &str,
    ) -> anyhow::Result<Option<weft_core::ProjectDefinition>> {
        // Inherent method on the concrete type, called via
        // <BrokerProjectClient>::fetch_definition to disambiguate
        // from the trait method we're implementing.
        let resp = <weft_broker_client::BrokerProjectClient>::fetch_definition(
            self,
            project_id,
            expected_hash,
        )
        .await?;
        let Some(r) = resp else { return Ok(None); };
        let def = weft_core::ProjectDefinition::STORED
            .decode(r.project_json.as_str(), r.project_json_version)
            .map_err(|e| e.at(format_args!("program {expected_hash}")))?;
        Ok(Some(def))
    }
}

/// Trait surface over `BrokerInfraStateClient` so tests can inject a
/// no-op (or recording) implementation. Production has one impl: the
/// broker-backed HTTP client.
///
/// The trait has three operations: `enqueue_apply` (ship a fresh spec
/// to the supervisor), `wait_apply` (wait on the resulting command
/// row until it is terminal), and `save_bake` (what the setup's run of
/// the node made for its baked outputs). The supervisor owns every other concern
/// end-to-end: read prior `infra_node`, compile + hash, decide
/// skip / fresh / replace, apply to the install, update the row. The worker
/// just hands off the spec and waits.
#[async_trait]
pub trait InfraStateClient: Send + Sync {
    /// Issue the apply of `spec_json` for the copy at `node_id` that the
    /// infra setup `run_id` makes; the command's id.
    async fn enqueue_apply(
        &self,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        spec_json: serde_json::Value,
        run_id: RunId,
    ) -> anyhow::Result<i64>;

    /// The command's state, once it completed or `wait` passed.
    async fn wait_apply(
        &self,
        project_id: uuid::Uuid,
        command_id: i64,
        wait: Duration,
    ) -> anyhow::Result<weft_broker_client::protocol::InfraWaitApplyResponse>;

    /// Save `values` as what the copy of the infra node at `place`
    /// (spelled; `copy` `None` for the shared one) holds for its baked
    /// outputs (`weft_core::infra::bake`): what the infra setup
    /// `run_id` sent out on them, written over what it held port by
    /// port (a port it sent nothing on keeps its value).
    async fn save_bake(
        &self,
        run_id: RunId,
        place: &str,
        copy: Option<&weft_core::instance::InstanceId>,
        values: std::collections::BTreeMap<String, serde_json::Value>,
    ) -> anyhow::Result<()>;
}

#[async_trait]
impl InfraStateClient for weft_broker_client::client::BrokerInfraStateClient {
    async fn enqueue_apply(
        &self,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        spec_json: serde_json::Value,
        run_id: RunId,
    ) -> anyhow::Result<i64> {
        self.enqueue_apply(project_id, node_id, instance, spec_json, run_id).await
    }
    async fn wait_apply(
        &self,
        project_id: uuid::Uuid,
        command_id: i64,
        wait: Duration,
    ) -> anyhow::Result<weft_broker_client::protocol::InfraWaitApplyResponse> {
        self.wait_apply(project_id, command_id, wait).await
    }
    async fn save_bake(
        &self,
        run_id: RunId,
        place: &str,
        copy: Option<&weft_core::instance::InstanceId>,
        values: std::collections::BTreeMap<String, serde_json::Value>,
    ) -> anyhow::Result<()> {
        self.save_bake(run_id, place, copy, values).await
    }
}

/// Trait surface over `BrokerAccessClient` so tests can inject a fake.
/// The worker's whole connection desk: resolve a connection reference
/// for one firing (cost records ride the generic task rail) and
/// release it when the node finishes. Production has one impl: the
/// broker-backed HTTP client.
#[async_trait]
pub trait AccessBroker: Send + Sync {
    /// `run_instance` is the run's instance as the worker read it: the
    /// broker goes by the run's own row, and a worker keys what it keeps
    /// by it (`crate::held`).
    async fn resolve_connection(
        &self,
        req: &weft_broker_client::protocol::ResolveConnectionRequest,
        run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::ResolveConnectionResponse>;

    async fn release_connection(
        &self,
        req: &weft_broker_client::protocol::ReleaseConnectionRequest,
    ) -> anyhow::Result<weft_broker_client::protocol::ReleaseConnectionResponse>;

    async fn publish_access(
        &self,
        req: &weft_broker_client::protocol::PublishAccessRequest,
        run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::PublishAccessResponse>;

    async fn published_access(
        &self,
        req: &weft_broker_client::protocol::PublishedAccessRequest,
        run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::PublishedAccessResponse>;

    /// A token for one instance of the run's project.
    async fn mint_instance_token(
        &self,
        req: &weft_broker_client::protocol::ProgramMintInstanceTokenRequest,
    ) -> anyhow::Result<weft_core::program::MintedInstanceToken>;
}

#[async_trait]
impl AccessBroker for weft_broker_client::client::BrokerAccessClient {
    async fn resolve_connection(
        &self,
        req: &weft_broker_client::protocol::ResolveConnectionRequest,
        _run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::ResolveConnectionResponse> {
        self.resolve_connection(req).await
    }

    async fn publish_access(
        &self,
        req: &weft_broker_client::protocol::PublishAccessRequest,
        _run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::PublishAccessResponse> {
        self.publish_access(req).await
    }

    async fn published_access(
        &self,
        req: &weft_broker_client::protocol::PublishedAccessRequest,
        _run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::PublishedAccessResponse> {
        self.published_access(req).await
    }

    async fn release_connection(
        &self,
        req: &weft_broker_client::protocol::ReleaseConnectionRequest,
    ) -> anyhow::Result<weft_broker_client::protocol::ReleaseConnectionResponse> {
        self.release_connection(req).await
    }

    async fn mint_instance_token(
        &self,
        req: &weft_broker_client::protocol::ProgramMintInstanceTokenRequest,
    ) -> anyhow::Result<weft_core::program::MintedInstanceToken> {
        self.mint_instance_token(req).await
    }
}

/// Hand-rolled fake `AccessBroker`: connections in one map, every
/// resolve/release recorded in one append-only log each.
// Gated to `test`: the sole consumers are this crate's own tests.
#[cfg(test)]
pub struct FakeAccessBroker {
    /// Connections by connection id: the handoff response to answer.
    connections: std::sync::Mutex<
        HashMap<String, weft_broker_client::protocol::ResolveConnectionResponse>,
    >,
    /// Every resolve request received, in order.
    pub resolved: std::sync::Mutex<Vec<weft_broker_client::protocol::ResolveConnectionRequest>>,
    /// The value maps of every release received, in order.
    pub released:
        std::sync::Mutex<Vec<std::collections::BTreeMap<String, String>>>,
    /// How many releases landed, for a test to wait on.
    releases: tokio::sync::watch::Sender<usize>,
    /// Every publish received, in order.
    pub published: std::sync::Mutex<Vec<weft_broker_client::protocol::PublishAccessRequest>>,
}

#[cfg(test)]
impl FakeAccessBroker {
    /// Fake with no connections (resolving fails loudly).
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            connections: std::sync::Mutex::new(HashMap::new()),
            resolved: std::sync::Mutex::new(Vec::new()),
            released: std::sync::Mutex::new(Vec::new()),
            releases: tokio::sync::watch::Sender::new(0),
            published: std::sync::Mutex::new(Vec::new()),
        })
    }

    /// Until at least `count` releases landed, however late (a close
    /// spawned as a body is dropped lands after the run returns).
    pub async fn released_at_least(&self, count: usize) {
        let mut releases = self.releases.subscribe();
        tokio::time::timeout(std::time::Duration::from_secs(5), releases.wait_for(|n| *n >= count))
            .await
            .expect("the releases land")
            .expect("the fake outlives its waiters");
    }

    pub fn set_connection(
        &self,
        connection_id: &str,
        resp: weft_broker_client::protocol::ResolveConnectionResponse,
    ) {
        self.connections.lock().unwrap().insert(connection_id.to_string(), resp);
    }

    /// A one-bearer-step connection answering `key`, the common shape
    /// tests need. User-owned (`TheirOwn`).
    pub fn set_bearer_connection(&self, connection_id: &str, key: &str) {
        self.set_owned_bearer_connection(
            connection_id,
            key,
            weft_core::CredentialOwner::Author,
        );
    }

    /// The same bearer shape with an explicit owner, for pinning the
    /// owner-dependent release behavior.
    pub fn set_owned_bearer_connection(
        &self,
        connection_id: &str,
        key: &str,
        owner: weft_core::CredentialOwner,
    ) {
        let mut values = std::collections::BTreeMap::new();
        values.insert("token".to_string(), key.to_string());
        self.set_connection(connection_id, weft_broker_client::protocol::ResolveConnectionResponse {
            values,
            auth: vec![weft_core::access::spec::AuthStep::Header {
                name: "Authorization".into(),
                value: weft_core::access::spec::Template::new("Bearer {token}"),
            }],
            identity: None,
            relay_url: None,
            owner,
            keep_until_unix: None,
            published_by: None,
            way: None,
        });
    }
}

#[cfg(test)]
#[async_trait]
impl AccessBroker for FakeAccessBroker {
    async fn resolve_connection(
        &self,
        req: &weft_broker_client::protocol::ResolveConnectionRequest,
        _run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::ResolveConnectionResponse> {
        self.resolved.lock().unwrap().push(req.clone());
        match self.connections.lock().unwrap().get(&req.connection_id) {
            Some(resp) => Ok(resp.clone()),
            None => anyhow::bail!(
                "connection {} does not exist here; pick one on the access node",
                req.connection_id
            ),
        }
    }

    async fn release_connection(
        &self,
        req: &weft_broker_client::protocol::ReleaseConnectionRequest,
    ) -> anyhow::Result<weft_broker_client::protocol::ReleaseConnectionResponse> {
        self.released.lock().unwrap().push(req.values.clone());
        self.releases.send_modify(|n| *n += 1);
        Ok(weft_broker_client::protocol::ReleaseConnectionResponse {})
    }

    async fn publish_access(
        &self,
        req: &weft_broker_client::protocol::PublishAccessRequest,
        _run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::PublishAccessResponse> {
        self.published.lock().unwrap().push(req.clone());
        Ok(weft_broker_client::protocol::PublishAccessResponse {
            connection: published_connection(&req.node_id, &req.service),
        })
    }

    async fn published_access(
        &self,
        req: &weft_broker_client::protocol::PublishedAccessRequest,
        _run_instance: Option<&weft_core::instance::InstanceId>,
    ) -> anyhow::Result<weft_broker_client::protocol::PublishedAccessResponse> {
        let found = self
            .published
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.node_id == req.node_id && p.service == req.service);
        Ok(match found {
            true => weft_broker_client::protocol::PublishedAccessResponse::Published {
                connection: published_connection(&req.node_id, &req.service),
            },
            false => weft_broker_client::protocol::PublishedAccessResponse::NothingPublished,
        })
    }

    async fn mint_instance_token(
        &self,
        req: &weft_broker_client::protocol::ProgramMintInstanceTokenRequest,
    ) -> anyhow::Result<weft_core::program::MintedInstanceToken> {
        Ok(weft_core::program::MintedInstanceToken {
            id: req.id,
            token: format!("wft-fake-{}", req.instance),
            expires_at_unix: req.expires_in_secs,
        })
    }
}

/// The one connection a node publishes, as the fake answers it from
/// both verbs: publishing and reading back hand out the same value,
/// which is the property production guarantees.
#[cfg(test)]
fn published_connection(
    node_id: &str,
    service: &str,
) -> weft_core::access::wire::PublishedConnection {
    weft_core::access::wire::PublishedConnection {
        connection_id: format!("published-{node_id}-{service}"),
        identity: Some(format!("{service} run by {node_id}")),
    }
}

/// Per-run bus state: the registry that resolves markers to live
/// channels, the bus each firing created on each port, and the journal
/// pump. The dead-end policy is one line: if the loop is stuck (drained,
/// no waiters, tasks still alive, nothing outside to move it) AND any bus
/// is live, close every bus. Each closed bus wakes its parked cursors and
/// waits with Closed / None; the node tasks unwind, the loop drains them
/// and terminates. A run that pauses keeps its buses: the pump hands
/// their last rows to the record, and the worker that picks the run up
/// opens them again from it ([`Self::reopen`]).
pub struct BusCoordinator {
    /// Single source of truth for every bus minted this run.
    /// Holds the strong `Arc<BusInner>` per bus (so the pump's Weak
    /// always upgrades and the bus stays pinned long enough to be
    /// drained); doubles as the marker-lookup table. Released by
    /// `shutdown()` AFTER the final drain has been acked.
    registry: BusRegistry,
    /// The run's shared in-process wait tracker. The bus is one
    /// wait source among several (generator pulls and emission-delivery
    /// waits register here too); the tracker owns the per-node liveness
    /// map and `deadlock_provable`, so the drive loop's stuck-check has
    /// ONE picture of every parked task. See `crate::wait_tracker`.
    waits: Arc<WaitTracker>,
    /// Per-run journal-pump wake. Buses signal this after every
    /// append (via `Weak<Notify>` they hold). The pump task awaits it
    /// and drains every live bus's unjournaled tail.
    journal_pump_notify: Arc<tokio::sync::Notify>,
    /// Fired by the pump after every drain pass (whether it
    /// successfully journaled entries or not). `shutdown` awaits this
    /// in a loop checking "every bus is drained" so the wait doesn't
    /// poll.
    drain_complete_notify: Arc<tokio::sync::Notify>,
    /// Set to true by `shutdown` AFTER the final drain pass has been
    /// acked. The pump checks this every iteration; once true, the
    /// pump runs one more drain (to capture anything that landed
    /// between the shutdown check and the flag being set, which can't
    /// happen by construction but the extra pass is cheap and honest)
    /// and exits. Replaces a `Weak<BusCoordinator>::upgrade()`-vs-
    /// `drop(coordinator)` race that could leave the pump parked
    /// forever on a multi-thread runtime.
    pump_should_exit: std::sync::atomic::AtomicBool,
    /// Set as the run pauses ([`Self::shutdown`]): the pump flushes every
    /// open journal window at once, as a bus closing does, instead of on
    /// each window's timer, so the pause waits on no window.
    flush_now: std::sync::atomic::AtomicBool,
    /// Where a recorded run's bus rows go ([`Self::recorded`]); `None` for
    /// a coordinator whose pump, if any, its owner runs.
    pump: Option<BusPump>,
    /// The bus each firing created on each output port: what a resumed
    /// body creating its bus there again gets ([`Self::bus_on`]).
    created: Mutex<Created>,
    /// The buses the pump has to tell the record were created
    /// (`RunEvent::BusCreated`), before any row of their own: each with
    /// its creator and port.
    unannounced: Mutex<Vec<(std::sync::Weak<BusInner>, FiringLocation, String)>>,
}

/// The buses the run's firings created ([`BusCoordinator::bus_on`]), found
/// by where they were made (the firing and the port its marker goes out
/// on) and by bus.
#[derive(Default)]
struct Created {
    by_place: HashMap<(FiringLocation, String), uuid::Uuid>,
    by_bus: HashMap<uuid::Uuid, (FiringLocation, String)>,
}

impl Created {
    fn insert(&mut self, place: (FiringLocation, String), bus: uuid::Uuid) {
        self.by_bus.insert(bus, place.clone());
        self.by_place.insert(place, bus);
    }
}

/// A run's bus pump ([`run_bus_journal_task`]): started by the run's first
/// bus, so a run that mints none never has one.
struct BusPump {
    run_id: RunId,
    journal: Arc<dyn JournalClient>,
    replica: String,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl BusCoordinator {
    /// A coordinator whose buses nothing records (a node test's rig; a
    /// test that runs the pump itself). `waits` is the run's shared
    /// wait tracker, owned by the run (the bus is just one of its
    /// clients).
    #[cfg(any(test, feature = "node-tests"))]
    pub fn new(waits: Arc<WaitTracker>) -> Arc<Self> {
        Self::with_pump(waits, None)
    }

    /// The coordinator of a run whose buses go on its record through
    /// `journal`: the pump starts with the run's first bus.
    pub fn recorded(waits: Arc<WaitTracker>, run_id: RunId, journal: Arc<dyn JournalClient>, replica: String) -> Arc<Self> {
        Self::with_pump(waits, Some(BusPump { run_id, journal, replica, task: Mutex::new(None) }))
    }

    fn with_pump(waits: Arc<WaitTracker>, pump: Option<BusPump>) -> Arc<Self> {
        Arc::new(Self {
            registry: BusRegistry::new(),
            waits,
            journal_pump_notify: Arc::new(tokio::sync::Notify::new()),
            drain_complete_notify: Arc::new(tokio::sync::Notify::new()),
            pump_should_exit: std::sync::atomic::AtomicBool::new(false),
            flush_now: std::sync::atomic::AtomicBool::new(false),
            pump,
            created: Mutex::new(Created::default()),
            unannounced: Mutex::new(Vec::new()),
        })
    }

    /// Start the run's pump if it has not started. Its first pass drains
    /// whatever landed before it ran.
    fn start_pump(self: &Arc<Self>) {
        let Some(pump) = &self.pump else { return };
        let mut task = pump.task.lock().expect("bus pump poisoned");
        if task.is_none() {
            *task = Some(tokio::spawn(run_bus_journal_task(
                Arc::downgrade(self),
                pump.run_id,
                pump.journal.clone(),
                pump.replica.clone(),
            )));
        }
    }

    /// Handle on the per-run drain-complete notify. Cloned by
    /// the pump to fire after every drain pass.
    pub fn drain_complete_notify(&self) -> Arc<tokio::sync::Notify> {
        self.drain_complete_notify.clone()
    }

    /// The bus the firing `node` creates on its output `port`: the one
    /// it created there before (a resumed body creating its bus again),
    /// else a fresh one with `opts`, registered and announced to the
    /// record. A handle attributed to `node` and its `firing` buses
    /// either way. The registry pins the `Arc<BusInner>` (so the pump's
    /// `Weak` always upgrades while the run is live); the bus's engine
    /// hooks (the shared wait tracker + the journal-pump notify) are
    /// `Weak` on purpose so the coordinator drops naturally at run end;
    /// once gone, the bus's hooks no-op. Errors on an invalid `window`.
    ///
    /// `sent_before`: the firing put a marker on `port` before a pause.
    /// The run holds that bus, open or ended, unless its record lost it;
    /// a fresh one in its place would reach none of the readers holding
    /// the marker, so that is refused.
    pub fn bus_on(
        self: &Arc<Self>,
        opts: BusOptions,
        node: FiringLocation,
        port: &str,
        firing: Arc<weft_core::bus::FiringBuses>,
        sent_before: bool,
    ) -> Result<BusHandle, String> {
        let mut created = self.created.lock().expect("created buses poisoned");
        let key = (node.clone(), port.to_string());
        if let Some(id) = created.by_place.get(&key) {
            // Its body returning tells the bus, which may be left with
            // nobody on it.
            firing.touched(*id);
            return self.registry.handle(*id, Some(node), Some(firing)).ok_or_else(|| {
                format!("the bus this firing created on '{port}' is no longer held by the run")
            });
        }
        if sent_before {
            return Err(format!(
                "this firing sent a bus on '{port}' before it paused, and the run's record no longer holds that bus, so \
                 the readers holding its marker cannot be reached; run the program again"
            ));
        }
        let weak = Arc::downgrade(&self.waits) as std::sync::Weak<dyn WaitLiveness>;
        let pump_notify_weak = Arc::downgrade(&self.journal_pump_notify);
        let bus = BusHandle::create_with_engine(opts, weak, pump_notify_weak, Some(node.clone()), Some(firing.clone()))?;
        firing.touched(bus.id());
        // Queued for its announcement before the pump can see it: the
        // pump reads the buses it drains before it takes the ones to
        // announce, so a bus it drains is always announced first.
        self.unannounced.lock().expect("unannounced buses poisoned").push((Arc::downgrade(&bus.inner_arc()), node, port.to_string()));
        self.registry.insert(&bus);
        created.insert(key, bus.id());
        self.start_pump();
        self.journal_pump_notify.notify_waiters();
        Ok(bus)
    }

    /// Open again every bus of `buses` (a paused run's, from its record),
    /// before any body runs, with who is on it (`members`, by bus: each
    /// name, the paused firing it belongs to, its `Joined` offset). Each
    /// keeps its id, so the markers handed out still name it, and its
    /// creator's port, so a resumed creator gets it back as it is: open
    /// where it stood, or ended the way it ended.
    pub fn reopen(
        self: &Arc<Self>,
        buses: &std::collections::BTreeMap<uuid::Uuid, weft_core::primitive::RecordedBus>,
        mut members: HashMap<uuid::Uuid, Vec<(String, FiringLocation, u64)>>,
    ) -> Result<(), String> {
        for (id, bus) in buses {
            let reopened = weft_core::bus::ReopenedBus {
                id: *id,
                opts: BusOptions {
                    journal: bus.journal,
                    window: Some(bus.window),
                    payload: bus.payload,
                    meta: bus.meta.clone(),
                },
                next_offset: bus.next_offset,
                joined: bus.joined.iter().cloned().collect(),
                members: members.remove(id).unwrap_or_default(),
                retained: bus.retained.iter().cloned().collect(),
                lost_through: bus.lost_through,
                end: bus.end.clone(),
                last_left: bus.last_left.clone(),
            };
            let weak = Arc::downgrade(&self.waits) as std::sync::Weak<dyn WaitLiveness>;
            let handle = BusHandle::reopen(reopened, weak, Arc::downgrade(&self.journal_pump_notify))
                .map_err(|e| format!("open bus {id} again: {e}"))?;
            self.registry.insert(&handle);
            self.created.lock().expect("created buses poisoned").insert((bus.creator.clone(), bus.port.clone()), *id);
        }
        // An ended bus has nothing left to write.
        if buses.values().any(|bus| bus.end.is_none()) {
            self.start_pump();
        }
        Ok(())
    }

    /// The run's bus `id`, if it holds it.
    pub fn bus(&self, id: uuid::Uuid) -> Option<Arc<BusInner>> {
        self.registry.bus(id)
    }

    /// The firing that made bus `id` and the output port its marker goes
    /// out on, `None` for a bus no firing of the run made.
    pub fn maker_of(&self, id: uuid::Uuid) -> Option<(FiringLocation, String)> {
        self.created.lock().expect("created buses poisoned").by_bus.get(&id).cloned()
    }

    /// End bus `id` as `end`, whoever holds it.
    pub fn close_bus(&self, id: uuid::Uuid, end: weft_core::bus::StreamEnd) {
        if let Some(bus) = self.registry.handle(id, None, None) {
            bus.inner_arc().close(end);
        }
        self.journal_pump_notify.notify_waiters();
    }

    /// The buses created since the pump last looked, to announce before
    /// their own rows.
    fn take_unannounced(&self) -> Vec<(std::sync::Weak<BusInner>, FiringLocation, String)> {
        std::mem::take(&mut *self.unannounced.lock().expect("unannounced buses poisoned"))
    }

    /// Buses whose creation the record refused: announced again on the
    /// pump's next pass, before any row of theirs.
    fn announce_again(&self, buses: Vec<(std::sync::Weak<BusInner>, FiringLocation, String)>) {
        self.unannounced.lock().expect("unannounced buses poisoned").extend(buses);
    }

    /// Handle on the per-run journal-pump wake-up. The pump task
    /// awaits this notify; buses fire it after every append (via
    /// their `Weak<Notify>`).
    pub fn journal_pump_notify(&self) -> Arc<tokio::sync::Notify> {
        self.journal_pump_notify.clone()
    }

    /// Whether the pump should exit on its next iteration. Set by
    /// `shutdown()` after every entry has been drained; the pump
    /// reads this every iteration and exits cleanly once true.
    /// Whether the pump flushes every open window on its next pass
    /// ([`Self::flush_now`]).
    fn flush_now(&self) -> bool {
        self.flush_now.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn pump_should_exit(&self) -> bool {
        self.pump_should_exit.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Snapshot every currently-live bus's `Weak<BusInner>` so the
    /// pump can drain unjournaled tails without holding the registry
    /// lock for the duration of the journal write.
    pub fn live_bus_inners(&self) -> Vec<std::sync::Weak<BusInner>> {
        self.registry.live_bus_weaks()
    }

    /// Look up a Bus marker JSON value in this run's registry,
    /// attributed to the resolving firing `node` (whose identity
    /// keys its own bus liveness) and its `firing` buses.
    pub fn lookup_bus(
        &self,
        marker: &serde_json::Value,
        node: FiringLocation,
        firing: Arc<weft_core::bus::FiringBuses>,
    ) -> Result<BusHandle, weft_core::bus::BusLookupError> {
        self.registry.lookup(marker, Some(node), Some(firing))
    }

    /// Whether any bus is live AND not yet closed. The loop reads this
    /// when it decides it is stuck: if true, the stuck must be because
    /// of a bus, so close them.
    pub fn has_live_buses(&self) -> bool {
        self.registry.live_bus_arcs().iter().any(|b| !b.is_closed())
    }

    /// Close every live bus still open as `end` (appends a `Closed` log
    /// entry to each; a bus already ended keeps its end). Does NOT
    /// release the registry's `Arc<BusInner>` refs: the pump still
    /// needs to journal the `Closed` entries.
    pub fn close_all(&self, end: weft_core::bus::StreamEnd) {
        for b in self.registry.live_bus_arcs() {
            b.close(end.clone());
        }
        self.journal_pump_notify.notify_waiters();
    }

    /// True when the pump has handed every bus's creation and every entry
    /// on every live bus to the run's record. A `journal_degraded` bus is
    /// treated as drained: the pump can't drain it by definition, and the
    /// node author already saw the failure as `SendError::JournalDegraded`.
    fn fully_drained(&self) -> bool {
        let degraded_or_gone = |bus: &std::sync::Weak<BusInner>| bus.upgrade().is_none_or(|bus| bus.is_journal_degraded());
        self.unannounced.lock().expect("unannounced buses poisoned").iter().all(|(bus, _, _)| degraded_or_gone(bus))
            && self.registry.live_bus_arcs().iter().all(|b| b.is_journal_degraded() || b.journaled_through() >= b.log_len())
    }

    /// Run the full bus shutdown sequence:
    ///   1. Append a `Closed` entry to every live bus AND wake the
    ///      pump.
    ///   2. Wait (notify-driven, no polling) for the pump to hand every
    ///      entry on every bus to the run's record. No deadline: the
    ///      pump waits only on the record, which answers or fails each
    ///      write in bounded time, and a failed write degrades its bus.
    ///   3. Release the `Arc<BusInner>` refs the coordinator pins, so
    ///      buses whose only other Arc is gone free immediately.
    ///   4. Set the pump's exit sentinel AND wake it. The pump's next
    ///      iteration reads the flag and returns. This is the
    ///      deterministic exit path; the prior shape (rely on
    ///      `Weak::upgrade` failing after the caller drops the
    ///      coordinator) had a race where the pump could win the
    ///      upgrade, finish an empty drain, and re-park on a notify
    ///      no one will fire again.
    ///   5. For a recorded run, wait for its pump to end.
    ///
    /// A run that `paused` skips the first step: its buses stay open on
    /// its record, every row they hold handed over (its open journal
    /// windows flushed at once, [`Self::flush_now`]), for the worker that
    /// picks the run up to open them again.
    pub async fn shutdown(&self, paused: bool) {
        let pump = self.pump.as_ref().map(|pump| (pump.run_id, pump.task.lock().expect("bus pump poisoned").take()));
        if let Some((_, None)) = pump {
            // A recorded run whose pump never started minted no bus:
            // there is nothing to hand over.
            self.pump_should_exit.store(true, std::sync::atomic::Ordering::Release);
            return;
        }
        if paused {
            self.flush_now.store(true, std::sync::atomic::Ordering::Release);
            self.journal_pump_notify.notify_waiters();
        } else {
            self.close_all(run_ended_with_bus_open());
        }
        let drain = self.drain_complete_notify.clone();
        loop {
            // Arm the wake BEFORE the predicate check so a drain pass
            // that fires between the check and the await is not lost.
            let notified = drain.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.fully_drained() {
                break;
            }
            notified.await;
        }
        self.registry.clear();
        // Tell the pump to exit on its next iteration, THEN wake it.
        // Setting the flag BEFORE the wake means the pump's loop body
        // reads `true` on the iteration triggered by this notify, even
        // if the pump had already passed its previous flag-check and
        // was parked on the notify. There is no upgrade race because
        // `pump_should_exit` is a plain AtomicBool we own.
        self.pump_should_exit
            .store(true, std::sync::atomic::Ordering::Release);
        self.journal_pump_notify.notify_waiters();
        if let Some((run_id, Some(task))) = pump {
            if let Err(e) = task.await {
                tracing::error!(
                    target: "weft_engine::run_driver",
                    %run_id,
                    error = %e,
                    "bus journal task ended abnormally; the record of this run's buses is incomplete"
                );
            }
        }
    }
}

/// The end of a bus still open when its run ends. Every bus a body holds
/// ends with that body, so one left open here outlived whoever held it
/// (a body that never ended, a cancel): its stream did not complete.
fn run_ended_with_bus_open() -> weft_core::bus::StreamEnd {
    weft_core::bus::StreamEnd::Failed { error: "the run ended before this bus did".into() }
}

impl Drop for BusCoordinator {
    /// Backstop for the case where the coordinator is dropped without
    /// `shutdown()` being called first (a panic unwind, a test that
    /// forgets to shut down). Two duties:
    ///
    /// 1. Close every live bus. Cursors parked on `next().await`
    ///    return `Ok(None)` on a closed bus, so the node tasks
    ///    holding them unblock and drop instead of staying parked
    ///    until their owning JoinSet is also dropped.
    /// 2. Set the pump exit flag and notify so the journal pump
    ///    wakes from `notified.await` and exits.
    ///
    /// In the normal path (`shutdown().await; drop(coord);`), the
    /// buses are already closed and the flag is already true, so the
    /// extra `close()` calls are idempotent no-ops.
    fn drop(&mut self) {
        for b in self.registry.live_bus_arcs() {
            b.close(run_ended_with_bus_open());
        }
        self.pump_should_exit
            .store(true, std::sync::atomic::Ordering::Release);
        self.journal_pump_notify.notify_waiters();
    }
}

// The per-node wait liveness (NodeWaitState, WaitState, enter/exit/
// observed/parked, deadlock_provable) lives in `crate::wait_tracker`:
// the bus shares it with every other in-process wait source
// (generator pulls, emission-delivery waits).

/// Bus-journal pump. One task per run, started by its first bus
/// ([`BusCoordinator::recorded`]) and shut down after the drive,
/// whether the drive ended in an outcome or an error. Awaits the per-run
/// notify; on every wake, walks every live bus, drains its
/// unjournaled tail, ships the entries to the journal, and ack-bumps
/// the per-bus `journaled_through` cursor.
///
/// Failure handling: a journal write error sets the bus's
/// `journal_degraded` flag (the NEXT `send` returns
/// `SendError::JournalDegraded(reason)`). The run keeps running;
/// the in-RAM bus log is unaffected; the inspector's replay tail is
/// truncated for the lost range.
///
/// Lifecycle: `BusCoordinator::shutdown()` sets the
/// `pump_should_exit` flag AFTER closing every bus and waiting for
/// the pump to drain the close entries, then wakes the pump. The
/// pump's next iteration reads the flag and returns. The flag is a
/// plain AtomicBool the coordinator owns: no race between the pump's
/// "did the coordinator drop?" check and the caller's drop, which
/// the prior `Weak::upgrade()` shape had.
pub async fn run_bus_journal_task(
    coordinator: std::sync::Weak<BusCoordinator>,
    run_id: RunId,
    journal: Arc<dyn JournalClient>,
    replica: String,
) {
    // Hold owned Arcs on both per-run notifies so we keep
    // operating even if `coordinator.upgrade()` starts returning None
    // for a tick (a torn-down run that lost its Arc but still
    // has buses we need to drain).
    let (pump_wake, drain_done) = match coordinator.upgrade() {
        Some(c) => (c.journal_pump_notify(), c.drain_complete_notify()),
        None => return,
    };
    let mut known_buses: Vec<std::sync::Weak<BusInner>> = Vec::new();
    // The per-bus window state (open windows + buffered cursor). Lives
    // on the pump task, not the bus: the bus's own contract stays
    // "entries in order"; the windowing clock is the pump's.
    let mut windows: HashMap<uuid::Uuid, PumpBusState> = HashMap::new();
    loop {
        let notified = pump_wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        // Exit check happens INSIDE the loop body after a wake. The
        // shutdown sequence sets `pump_should_exit` BEFORE waking us,
        // so the flag we read here on a shutdown-triggered wake is
        // already true. We still run one final drain pass first so
        // any entries that landed concurrent with the shutdown flag
        // being set are journaled (and every open window flushed).
        let (should_exit, flush_now, unannounced) = match coordinator.upgrade() {
            Some(coord) => {
                known_buses = coord.live_bus_inners();
                (coord.pump_should_exit(), coord.flush_now(), coord.take_unannounced())
            }
            // Coordinator dropped before shutdown could set the flag.
            // Treat as "exit": there's nothing live to drain and no
            // one will fire pump_wake again.
            None => (true, false, Vec::new()),
        };
        // A bus's creation goes on record before any row of its own: one
        // the record refused is degraded, announced again on the next
        // pass, and none of its rows go this pass.
        let mut refused = Vec::new();
        for (weak, creator, port) in unannounced {
            let Some(bus) = weak.upgrade() else { continue };
            let created = RunEvent::BusCreated {
                run_id,
                bus_id: bus.id().to_string(),
                node_id: creator.node_id.clone(),
                frames: creator.frames.clone(),
                port: port.clone(),
                payload: bus.payload_kind(),
                meta: bus.meta().clone(),
                window: bus.window(),
                journal: bus.journal(),
                at_unix: now_unix(),
            };
            if let Err(e) = journal.record_event(&created, Some(&replica)).await {
                tracing::error!(target: "weft_engine::bus", bus = %bus.id(), error = %e, "recording a bus's creation failed; marking it degraded");
                bus.mark_journal_degraded(format!("journal write failed: {e}"));
                refused.push((weak, creator, port));
            }
        }
        let not_on_record: Vec<uuid::Uuid> = refused.iter().filter_map(|(weak, _, _)| weak.upgrade().map(|bus| bus.id())).collect();
        if let Some(coord) = coordinator.upgrade() {
            coord.announce_again(refused);
        }
        known_buses.retain(|weak| weak.upgrade().is_some_and(|bus| !not_on_record.contains(&bus.id())));
        drain_buses(
            &known_buses,
            run_id,
            journal.as_ref(),
            &replica,
            &mut windows,
            /* flush_all = */ should_exit || flush_now,
        )
        .await;
        drain_done.notify_waiters();
        if should_exit {
            return;
        }
        // Sleep until the next open window's flush is due (so a fast
        // stream's window closes on time even with no further appends),
        // or until an append wakes us, whichever first.
        let next_deadline = windows.values().map(|w| w.deadline).min();
        match next_deadline {
            Some(deadline) => {
                tokio::select! {
                    _ = notified => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
            None => notified.await,
        }
    }
}

/// The pump's per-bus windowing state: the messages of the currently
/// open window and the cursor of what has been pulled off the bus
/// (buffered here or written), so a drain never double-ingests.
struct PumpBusState {
    entries: Vec<BusEntry>,
    /// When the open window must flush.
    deadline: tokio::time::Instant,
    /// The most the messages buffered above can weigh once the journal
    /// has trimmed each of them, so a window closes on size as well as
    /// on time (see `JOURNAL_ROW_BYTES`). An upper bound rather than the
    /// real figure, because what is kept is decided at flush and this
    /// has to be known before one more message joins.
    kept_bound: usize,
    /// One past the highest offset already ingested (buffered or
    /// written). `drain_journal_tail` re-serves from the bus's own
    /// `journaled_through` (only bumped at write), so this filter is
    /// what keeps buffered entries from being ingested twice.
    buffered_through: u64,
}

/// One drain pass across every bus the pump knows about. Per bus:
/// ingest the unjournaled tail (messages into the open window,
/// membership entries written immediately, flushing the window first
/// to keep offset order), then flush any window whose deadline passed
/// (or every window, on the final drain). Acknowledge to the bus only
/// what was WRITTEN; on a write failure mark the bus degraded and keep
/// the window buffered so the next pass retries. Takes Weak refs so
/// the pump can run a final drain after the coordinator has dropped.
async fn drain_buses(
    buses: &[std::sync::Weak<BusInner>],
    run_id: RunId,
    journal: &dyn JournalClient,
    replica: &str,
    windows: &mut HashMap<uuid::Uuid, PumpBusState>,
    flush_all: bool,
) {
    for weak in buses {
        let Some(inner) = weak.upgrade() else { continue };
        let bus_id = inner.id();
        let bus_id_str = bus_id.to_string();
        let tail = inner.drain_journal_tail();
        let buffered_through =
            windows.get(&bus_id).map(|w| w.buffered_through).unwrap_or(0);

        'entries: for entry in tail {
            if entry.offset < buffered_through {
                continue;
            }
            match &entry.kind {
                BusEntryKind::Message { payload_byte_size, .. } => {
                    let policy = inner.journal();
                    let weighs = policy.kept_at_most(*payload_byte_size);
                    let state = windows.entry(bus_id).or_insert_with(|| PumpBusState {
                        entries: Vec::new(),
                        deadline: tokio::time::Instant::now() + policy.window,
                        kept_bound: 0,
                        buffered_through: entry.offset,
                    });
                    // A window closes on whichever comes first, its
                    // clock or its size. A busy second can otherwise put
                    // more into one row than the journal will accept,
                    // and a refused row is kept and retried for ever,
                    // which wedges the bus over one second of traffic.
                    // Written BEFORE this message joins, so it opens the
                    // next window rather than overflowing this one.
                    if policy.row_is_full(state.kept_bound, weighs)
                        && matches!(
                            write_open_window(&inner, run_id, &bus_id_str, journal, replica, state)
                                .await,
                            WindowWrite::Degraded
                        )
                    {
                        break 'entries;
                    }
                    if state.entries.is_empty() {
                        state.deadline =
                            tokio::time::Instant::now() + policy.window;
                    }
                    state.buffered_through = entry.offset + 1;
                    state.kept_bound += weighs;
                    state.entries.push(entry);
                }
                // Membership entries are journaled individually, in
                // offset order: flush the open window first so the row
                // stream never reorders against the bus log.
                BusEntryKind::Joined { .. }
                | BusEntryKind::Left { .. }
                | BusEntryKind::Closed { .. } => {
                    if let Some(state) = windows.get_mut(&bus_id) {
                        if matches!(
                            write_open_window(&inner, run_id, &bus_id_str, journal, replica, state)
                                .await,
                            WindowWrite::Degraded
                        ) {
                            break 'entries;
                        }
                    }
                    let ev = membership_event(run_id, &bus_id_str, &entry);
                    if let Err(e) = journal.record_event(&ev, Some(replica)).await {
                        tracing::error!(
                            target: "weft_engine::bus",
                            bus = %bus_id_str,
                            offset = entry.offset,
                            error = %e,
                            "bus journal pump failed; marking bus degraded"
                        );
                        inner.mark_journal_degraded(format!("journal write failed: {e}"));
                        break 'entries;
                    }
                    inner.acknowledge_journaled_through(entry.offset + 1);
                    if let Some(state) = windows.get_mut(&bus_id) {
                        state.buffered_through =
                            state.buffered_through.max(entry.offset + 1);
                    }
                }
            }
        }

        // Flush the open window when its time is up (or on the final
        // drain, so nothing stays buffered past shutdown/close).
        if let Some(state) = windows.get_mut(&bus_id) {
            if flush_all || state.deadline <= tokio::time::Instant::now() {
                let _ = write_open_window(&inner, run_id, &bus_id_str, journal, replica, state)
                    .await;
            }
        }
        // A bus with nothing buffered needs no window state (and no
        // timer wake). Dropping the state cannot regress the dedup
        // cursor: an empty window means everything buffered was
        // flushed, so the bus's own `journaled_through` covers it.
        if windows.get(&bus_id).is_some_and(|w| w.entries.is_empty()) {
            windows.remove(&bus_id);
        }
    }
    // Drop window state for buses that no longer exist (their entries
    // can never be written; the bus died un-drained and said so).
    windows.retain(|id, _| {
        buses.iter().any(|w| w.upgrade().is_some_and(|b| b.id() == *id))
    });
}

/// Outcome of writing a bus's open window row, named so the call sites
/// read as the contract they enforce.
enum WindowWrite {
    /// Everything buffered for this window is now in the journal (a
    /// row was written, or the window held nothing to write).
    UpToDate,
    /// The journal write failed: the bus is marked degraded and the
    /// window stays buffered so the next pass retries. The caller must
    /// stop ingesting this bus's tail for this pass.
    Degraded,
}

/// Write `state`'s open window as one `BusWindow` row for `inner`.
async fn write_open_window(
    inner: &Arc<BusInner>,
    run_id: RunId,
    bus_id_str: &str,
    journal: &dyn JournalClient,
    replica: &str,
    state: &mut PumpBusState,
) -> WindowWrite {
    let Some(aggregate) = weft_core::bus::aggregate_window(&state.entries, &inner.journal())
    else {
        return WindowWrite::UpToDate;
    };
    let ev = RunEvent::BusWindow {
        run_id,
        bus_id: bus_id_str.to_string(),
        first_offset: aggregate.first_offset,
        last_offset: aggregate.last_offset,
        messages: aggregate.messages,
        totals: aggregate.totals,
        // The row's stamp is the LAST entry's append time: the row
        // describes the bus's own appends, not the moment the pump got
        // around to flushing them.
        at_unix: aggregate.last_at_unix,
    };
    if let Err(e) = journal.record_event(&ev, Some(replica)).await {
        tracing::error!(
            target: "weft_engine::bus",
            bus = %bus_id_str,
            first_offset = aggregate.first_offset,
            error = %e,
            "bus window journal write failed; marking bus degraded"
        );
        inner.mark_journal_degraded(format!("journal write failed: {e}"));
        return WindowWrite::Degraded;
    }
    inner.acknowledge_journaled_through(aggregate.last_offset + 1);
    state.entries.clear();
    state.kept_bound = 0;
    WindowWrite::UpToDate
}

/// Project one membership `BusEntry` to its `RunEvent` shape. Message
/// entries never come through here (they ride window rows).
fn membership_event(run_id: RunId, bus_id: &str, entry: &BusEntry) -> RunEvent {
    let at_unix = entry.at_unix;
    let offset = entry.offset;
    match &entry.kind {
        BusEntryKind::Joined { name } => RunEvent::BusJoined {
            run_id,
            bus_id: bus_id.to_string(),
            offset,
            name: name.clone(),
            at_unix,
        },
        BusEntryKind::Left { name, end } => RunEvent::BusLeft {
            run_id,
            bus_id: bus_id.to_string(),
            offset,
            name: name.clone(),
            end: end.clone(),
            at_unix,
        },
        BusEntryKind::Closed { end } => RunEvent::BusClosed {
            run_id,
            bus_id: bus_id.to_string(),
            offset,
            end: end.clone(),
            at_unix,
        },
        BusEntryKind::Message { .. } => {
            unreachable!("Message entries are windowed, never journaled individually")
        }
    }
}

/// An emission a node made via `ctx.pulse_downstream` or
/// `ctx.close_port`, sent from the node task to the loop driver. The
/// loop turns it into downstream pulses at the firing's frame stack. The
/// node task keeps running after sending. Bus values are plain JSON
/// markers inside the value variant; the live channels live in the
/// per-run `BusRegistry` on `BusCoordinator` and never ride on
/// `EmitMsg`.
pub struct EmitMsg {
    /// The emitting firing's identity.
    pub loc: FiringLocation,
    /// The emission's id, derived from its place
    /// (`weft_core::run::emission`): the pulse ids and the journal
    /// rows carry it.
    pub id: uuid::Uuid,
    pub kind: EmitKind,
    /// `Some` when this emission asked to wait for delivery
    /// (`yield_downstream`): the producer's task is parked on
    /// this gate; the loop driver arms it with the pulse ids the
    /// emission created and it resolves at the existing absorb sites.
    /// `None` for the fire-and-forget default.
    pub delivery: Option<Arc<DeliveryGate>>,
    /// The producer's declared per-stream un-taken buffer caps
    /// (`set_max_buffered_items`) as snapshotted when this emission was
    /// constructed (an `Arc` bump, not a map clone, per item), keyed by
    /// output port. For a sequential body a declaration therefore
    /// governs exactly the emissions after it; ports absent here use
    /// [`weft_core::generator::DEFAULT_MAX_BUFFERED_ITEMS`].
    pub stream_caps: Arc<HashMap<String, usize>>,
}

/// The SINGLE message a node task sends to the loop driver, over ONE
/// ordered channel. A node emits zero or more `Emission`s while it runs
/// (each `pulse_downstream` / `close_port`), then sends exactly one
/// `Terminal` when `execute` returns. Putting both on one FIFO channel
/// is load-bearing: it guarantees the driver observes a node's emissions
/// BEFORE its terminal, so the close-unmentioned-ports sweep at the
/// terminal always sees the complete set of emitted ports. Two separate
/// channels left a window where the terminal could be read first and a
/// just-emitted port wrongly closed (skipping its consumer, then a
/// re-dispatch), an emit-then-immediately-return race.
pub enum TaskMsg {
    Emission(EmitMsg),
    /// A running consumer's pull took one generator item. The driver
    /// absorbs the item's pulse (the take's durability rides a
    /// `PulsesConsumed` journal row) and resolves any delivery gate
    /// waiting on it. Rides the same FIFO channel as emissions and the
    /// terminal, so a take is always applied before the consumer's own
    /// terminal.
    StreamItemTaken {
        /// The consuming firing's identity.
        loc: FiringLocation,
        pulse_id: uuid::Uuid,
    },
    Terminal {
        /// The terminating firing's identity.
        loc: FiringLocation,
        run_id: RunId,
        outcome: NodeTaskOutcome,
        /// The firing's handle, whose waits left open the terminal
        /// withdraws ([`RunnerHandle::withdraw_abandoned_waits`]). `None`
        /// only for a body the drive aborted, which it never reaps.
        runner: Option<Arc<RunnerHandle>>,
    },
}

/// How a node's `execute` ended. The driver turns each into the
/// firing's terminal lifecycle event.
pub enum NodeTaskOutcome {
    /// `execute` returned `Ok(())`. `saved` is what its copy saved for
    /// its baked outputs (`weft_core::infra::bake`), read for a node that
    /// has any: each one the body emitted nothing on carries it.
    Completed { saved: std::collections::BTreeMap<String, serde_json::Value> },
    /// The firing failed. `message` is what the run's failure reads;
    /// `catchable` is what the node's `_error` output carries if the
    /// failure is caught (`weft_core::context::catchable_message`),
    /// `None` for a failure that never is. `gave_up_wait`: the firing
    /// failed on a wait it gave up (`WeftError::WaitGaveUp`), a time
    /// limit its run's caller hears as one.
    Failed { message: String, catchable: Option<String>, gave_up_wait: bool },
    /// The firing ended skipped, for `reason`: what it waited on was
    /// skipped by a person (`WeftError::WaitSkipped`). Every output it
    /// did not emit closes, as for any skip.
    Skipped(weft_core::run::skip::SkipReason),
    /// The firing paused, its state saved: on a wait (carries its
    /// token), or inside the run while the whole run paused (no token).
    Waiting(Option<String>),
    /// A try of the firing failed, its node's `_retry` gives it another,
    /// and the wait before it (this token) was answered while its worker
    /// held it: the answer is on the run's record, and the drive runs the
    /// body again the way it resumes a paused one.
    Retrying(String),
}

/// What a firing whose body failed does next ([`RunnerHandle::after_failed_try`]).
pub enum AfterFailedTry {
    /// It fails for good. The note says where its tries stand, or why it
    /// is not tried again; `None` for a node that sets no `_retry`.
    Final(Option<String>),
    /// The run paused during the wait before the next try (its token).
    Paused(String),
    /// The wait before the next try (its token) is over.
    Again(String),
}

/// A node's `_retry`, for one firing.
struct RetryOf {
    policy: weft_core::retry::Policy,
    /// The node's metadata says doing its work twice is safe.
    safe_to_repeat: bool,
    /// How many tries of this firing failed before this one.
    failed_before: u32,
    /// Why this run cannot try the node again, if it cannot: known before
    /// the body starts, so the body fails as one without `_retry` does.
    cannot: Option<String>,
    calls: Mutex<CallsOfTries>,
    /// What this try does that a new one would do again; `None` on the
    /// last try, which nothing follows.
    effects: Option<Arc<weft_core::retry::Effects>>,
}

/// The program calls the tries of a firing made that change something.
#[derive(Default)]
struct CallsOfTries {
    /// Made by an earlier try and not yet made again by this one. This
    /// try makes the same ones, and gets their answers, before any other.
    owed: Vec<weft_core::retry::MadeCall>,
    /// Made by this one.
    made: Vec<weft_core::retry::MadeCall>,
}

/// `resp` when the server at `url` answered with a success; else the
/// failure of the read, in the server's own words.
async fn fetched(url: &str, resp: reqwest::Response) -> WeftResult<reqwest::Response> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let headers = resp.headers().clone();
    let body = resp.text().await.unwrap_or_default();
    let message = format!("fetch {url} returned {status}: {}", weft_core::truncate_user_string(&body, 512));
    Err(weft_core::retry::failed_answer(status, &headers, &body, false, message, WeftError::NodeFailed))
}

/// What the emission carries. A node either ships values on N output
/// ports (`Values`) or closes a single port (`Close`). One enum so the
/// loop driver has one channel to drain and the per-firing
/// one-mention-per-port rule applies uniformly across both shapes.
pub enum EmitKind {
    /// A `pulse_downstream` call: emit values on every port in `output`.
    Values(NodeOutput),
    /// A CLOSURE on `port`: a `close_port` call. The downstream
    /// subgraph attached to that port at this frame stack learns
    /// nothing's coming, exactly the same shape as the
    /// termination-time sweep for an unmentioned port.
    Close { port: String },
    /// No new pulse: a resumed body yielded again on `ports` what it
    /// already put on the wires before its pause (the emission's id is
    /// the message's). Only the delivery of those pulses is waited for:
    /// the driver arms the gate on the ones still waiting to be taken,
    /// and resolves it at once when none is.
    Again { ports: Vec<String> },
}

/// Round-trip timeout for control-plane tasks. Generous because
/// some involve listener spawn + process readiness wait.
pub(crate) const TASK_WAIT_TIMEOUT: Duration = Duration::from_secs(120);
/// How long one wait on an infrastructure apply lasts before the worker
/// leaves a breadcrumb and waits again. The apply has no deadline (it
/// can take minutes, or hours behind a slow pull); this only paces how
/// often a still-running one says so.
const INFRA_APPLY_REPORT_EVERY: Duration = Duration::from_secs(30);

/// Journal write for teardown paths that cannot propagate errors: a
/// failure is logged. Through a `DriveJournal` the write is only handed
/// over, so a failure here means the drive was already poisoned or its
/// sending task is gone; the run stops on the poison itself.
pub async fn record_from_replica(journal: &dyn JournalClient, event: RunEvent, replica: &str) {
    if let Err(e) = journal.record_event(&event, Some(replica)).await {
        tracing::error!(target: "weft_engine::journal", error = %e, "a journal write on a teardown path failed");
    }
}

/// What a firing sent before it paused, per output port: the value it
/// emitted there, or `None` for a port it closed.
pub type SentBeforePause = HashMap<String, Option<Arc<Value>>>;

/// What one firing has done to its output ports, under ONE lock (see
/// the `port_claims` field doc).
#[derive(Default)]
struct PortClaims {
    /// The ports this run of the body mentioned (emitted or closed).
    mentioned: HashSet<String>,
    /// The generator ports it explicitly ENDED (`close_port`, the early
    /// end-of-stream verb; a yield after the end is a node-author bug
    /// and errors loud).
    ended_streams: HashSet<String>,
    /// What the firing sent before it paused: the ordinary ports its
    /// record mentions (`NodeFiring::mentioned_ports`), each with the
    /// value the run's fold holds for it (`None` for a close). The body
    /// runs from the top again on resume, and its emission on one of
    /// these again sends nothing, the first value standing (see
    /// [`RunnerHandle::with_sent_before_pause`]).
    sent_before_pause: SentBeforePause,
    /// The stream outputs the firing closed before it paused.
    streams_closed_before: HashSet<String>,
    /// How many emissions yielded on a stream output so far: the
    /// number of the next one's id (`stream_emission`). A resumed body
    /// starts from the count it saved.
    stream_items: u64,
    /// How many of those items the run's record holds (the firing's
    /// yields before a pause or a crash): a yield numbered below it
    /// sends nothing again, the item on record standing.
    items_on_record: u64,
    /// The item a delivery-waiting yield is waiting on the take of: a
    /// pause there saves the count from before it, so the resumed body's
    /// same yield is that same item.
    yield_in_flight: Option<u64>,
    /// The body returned (it ended, or paused): the firing owns nothing
    /// done through this handle from here on.
    body_returned: bool,
    /// The body is pausing (its state saved as the pause leaves it):
    /// nothing it asks from here on is done.
    paused: bool,
}

impl PortClaims {
    /// Whether the firing is past doing anything through its handle.
    fn done(&self) -> bool {
        self.body_returned || self.paused
    }
}

/// What a firing picked up again carries on from, out of the run's fold
/// (`RunnerHandle::with_resume`). Empty for a firing's first run.
#[derive(Default)]
pub struct FiringResume {
    /// The state it saved last (`RunEvent::NodeStateSaved`): what
    /// `ctx.keep` hands back, its positions and its counters.
    pub saved: Option<SavedState>,
    /// Every wait it made, by number: its own, or, for a firing a seeded
    /// run runs again, the answers its seed was given.
    pub waits: Vec<RecordedWait>,
    /// How many items it yielded on its stream outputs on record.
    pub items_on_record: u64,
}

pub struct RunnerHandle {
    project_id: uuid::Uuid,
    run_id: RunId,
    /// How the run is kept (its `RunStarted`'s settings): whether it
    /// can pause, and how long a wait it cannot pause on holds.
    settings: weft_core::run_settings::RunSettings,
    /// The run runs no program (a node test's): no worker could pick it
    /// back up, so it never pauses and every wait holds in its call.
    without_program: bool,
    /// Whether this node exists once per instance at the place it fires:
    /// its infra is then the run instance's own copy, never the shared one.
    per_instance: Option<weft_core::instance::PerInstance>,
    /// The instance the run is for, as its journal says. The broker never
    /// takes it from here (it reads the run's own row); the worker keys
    /// the answers it keeps by it (`crate::held`).
    run_instance: Option<weft_core::instance::InstanceId>,
    /// Which copies of its infra the run's program declares: an `Infra`
    /// handle another node shared resolves only to one of these.
    declared_infra: Arc<weft_core::project::DeclaredInfra>,
    /// The run's program, when the run is an instance's, and the addresses
    /// of the infra this firing was handed: what tells the hosts the
    /// author wrote on the signals it registers ([`Self::noted`]).
    program: Option<Arc<weft_core::ProjectDefinition>>,
    infra_reached: std::sync::Mutex<Vec<String>>,
    /// This firing's side of every bus it touches
    /// (`weft_core::bus::FiringBuses`): the buses its names leave when its
    /// body returns ([`Self::end_body`]), and where it stands on each,
    /// saved with its state. Shared with every bus handle it gets.
    buses: Arc<weft_core::bus::FiringBuses>,
    /// The node's baked outputs (`weft_core::infra::bake`), and what the
    /// body emitted on them this firing: what an infra setup saves.
    baked_outputs: std::collections::BTreeSet<String>,
    baked_emitted: std::sync::Mutex<std::collections::BTreeMap<String, serde_json::Value>>,
    /// The infra nodes whose infra setup made a connection this firing
    /// opened (`ResolveConnectionResponse::published_by`): what a failure
    /// of the firing names the way out for.
    infra_made: std::sync::Mutex<std::collections::BTreeSet<String>>,
    node_id: String,
    /// The PLACE this firing runs at, spelled the way a person writes
    /// the node (`store`, or `one.store` inside the file the site `one`
    /// includes): the node under the call sites on its frames. Two
    /// things read it. Every message this handle writes for a person
    /// names the node by it, because the id itself is internal and a
    /// node inside an included file has one no person would write. And
    /// the infra row of an infra node is keyed by it, because a file
    /// included twice provisions twice, so `endpoint_url` asks for the
    /// instance at THIS place.
    place: String,
    /// The node's catalog type, sent with runtime-key / cost-provision
    /// requests so the runtime's policy + audit trail name the exact
    /// node kind asking.
    node_type: String,
    node_frames: weft_core::frames::LoopFrames,
    /// Broker-backed clients: task enqueue, infra reads (infra endpoint
    /// lookup), connections, storage.
    clients: EngineClients,
    /// What this firing writes about its run (see [`RunRecord`]).
    record: RunRecord,
    /// The recipe for the service THIS node publishes a connection to,
    /// resolved by the compiler and carried on the node's definition.
    /// `None` for the overwhelming majority of nodes, which publish
    /// nothing.
    published_service: Option<weft_core::AccessSpec>,
    /// This worker's replica id, stamped on every journal write; the
    /// broker takes a write only from the replica that owns the
    /// run's claim.
    worker_replica: String,
    /// Tenant id stamped on every task this handle enqueues.
    tenant_id: String,
    cancellation: Arc<CancellationFlag>,
    /// The state the firing saved before, until `ctx.keep` takes it.
    saved: Mutex<Option<SavedState>>,
    /// The waiting helper the firing paused in and where it stood, from
    /// its saved state, handed once to the helper it comes back into
    /// (`weft_core::context::Kept::follow`).
    resumed_helper: Mutex<Option<weft_core::run::saved::PausedHelper>>,
    /// `ctx.keep` was called: a second call in the firing is refused.
    kept: AtomicBool,
    /// Every wait the firing made before, by number ([`FiringResume::waits`]).
    recorded_waits: Vec<RecordedWait>,
    /// What this run of the body reached among the places it can pause
    /// (`weft_core::context::Places`).
    places: weft_core::context::Places,
    /// The number of the wait the body is inside right now: a pause in
    /// it saves the counters from before it, so the resumed body's same
    /// wait takes the same number.
    wait_in_flight: Mutex<Option<u32>>,
    /// The waits this firing's calls are inside, by token: from the call's
    /// wait until it is answered or given up. One left when the firing
    /// ends for good was abandoned (a call dropped, a body that went on
    /// without it, or one that panicked) and is withdrawn
    /// ([`Self::withdraw_abandoned_waits`]).
    open_waits: Mutex<std::collections::HashSet<String>>,
    /// The numbers the firing's next wait and next program call take
    /// (`weft_core::run::saved::Counters`): from where the firing saved
    /// them, else 0. They are the last part of a wait's identity (run,
    /// node, frames, wait number) and of a program call's key, so two
    /// waits (or calls) that share the rest never share them. A live
    /// node test, which fires its node once per `rig.run` under one run
    /// and one node id, hands every handle it mints the same counters
    /// ([`Self::with_counters`]).
    counters: Arc<Mutex<Counters>>,
    /// The firing's stream inputs: how many items each took is saved
    /// with its state.
    feeds: Vec<Arc<weft_core::generator::GeneratorFeed>>,
    /// How many items each of `feeds` had handed over when this run of the
    /// body started: a try that took one more is not tried again.
    feeds_taken_at_start: Vec<u64>,
    /// The node's `_retry`; `None` for every node that sets none.
    retry: Option<RetryOf>,
    /// The try that just failed and waits for the next one, for the
    /// drive's own copy of the firing's record.
    failed_try: Mutex<Option<weft_core::retry::FailedTry>>,
    /// Whether this run of the body was on a bus when it returned
    /// ([`Self::end_body`]).
    used_a_bus: AtomicBool,
    /// 0-based ordinal of the NEXT log line within this (node, frames):
    /// its place among its firing's lines (`RunEvent::LogLine::seq`).
    next_side_effect_index: AtomicU32,
    /// Number of `register_signal` (entry trigger) calls this node
    /// has made on this invocation. Entry triggers are a one-shot
    /// thing per node per TriggerSetup; we fail loudly on a second
    /// call rather than silently colliding on the dedup key.
    entry_register_count: AtomicU32,
    /// Channel to the loop driver for `pulse_downstream` emissions. The
    /// node task sends `TaskMsg::Emission`s here (the same channel its
    /// terminal `TaskMsg::Terminal` rides, so the loop sees emissions
    /// before the terminal); the loop applies them to the pulse table
    /// while the task keeps running. `None` only in unit tests that
    /// never emit.
    emit_tx: Option<mpsc::UnboundedSender<TaskMsg>>,
    /// Output ports this firing has already emitted on. A second
    /// `pulse_downstream` mentioning a port that's already in here is
    /// a node-author bug (each port can be emitted AT MOST ONCE per
    /// firing) and errors loud. Multiple `pulse_downstream` calls on
    /// DISJOINT ports are fine: that's the "release early then
    /// finalize" pattern (bus marker out, then `done` at the end), and
    /// it holds across a pause: a port sent before it sends nothing
    /// again. `Generator[T]` ports are EXEMPT from the once-only claim
    /// (each emission is one item of the stream) but still recorded
    /// here. The once-only rule is not weakened by the exemption: it
    /// exists because a second pulse at one `(run_id, frames)` key has
    /// no identity a waiting consumer could reconcile, and a generator
    /// consumer never reconciles: it fires once and pulls items in
    /// arrival order.
    ///
    /// ONE lock for both sets: they answer the one question "what has
    /// this firing done to port P", and every check reads both, so a
    /// single lock makes the check-and-record atomic AND makes a
    /// lock-order inversion between them unspellable (a cloned ctx used
    /// from two spawned tasks could otherwise deadlock `close_port`
    /// against `pulse_downstream`, invisibly to the stuck-detector).
    port_claims: Mutex<PortClaims>,
    /// Per-stream un-taken buffer caps this body declared
    /// (`set_max_buffered_items`), keyed by output port. Each emission
    /// carries the `Arc` snapshot current when the message was
    /// CONSTRUCTED (a refcount bump, not a map clone, on the per-item
    /// hot path), so for a sequential body a declaration governs
    /// exactly the emissions after it; absent ports use
    /// [`weft_core::generator::DEFAULT_MAX_BUFFERED_ITEMS`]. Declaring
    /// caps concurrently with emitting from another task off a cloned
    /// ctx has no ordering guarantee (the snapshot is
    /// construction-time, not channel-time).
    stream_caps: Mutex<Arc<HashMap<String, usize>>>,
    /// The run's shared wait tracker: this firing's delivery
    /// waits register here (its bus waits and generator pulls reach
    /// the same tracker through their own sources).
    waits: Arc<WaitTracker>,
    /// Per-run bus coordinator. Owns the `BusRegistry`, the
    /// source of truth for which buses are live this run.
    bus_coordinator: Arc<BusCoordinator>,
    /// Output ports this node declares in its metadata, name -> declared
    /// type. Used by `pulse_downstream` / `close_port` to reject emits on
    /// undeclared ports loudly at the API boundary (before the bad-shape
    /// value reaches the loop driver and silently routes through the
    /// (post)process layer's no-such-port fallthrough), AND to validate
    /// the TYPE of each emitted value against the port's declared type
    /// (an incompatible value fails the call, which fails the firing
    /// unless the node's code catches it).
    declared_outputs: Arc<HashMap<String, WeftType>>,
    declared_inputs: Arc<HashMap<String, WeftType>>,
    /// The output ports with at least one wire out of them in this
    /// run, read off the compiled graph (`ctx.is_output_wired`).
    wired_outputs: std::collections::HashSet<String>,
    /// Wake event payload for this firing. `Some` only when this
    /// dispatch is the consumption of a `NodeKicked` for a firing
    /// trigger; `None` for every other dispatch (regular pulse-driven
    /// firings, manual-run roots without a payload, setup-phase runs).
    wake_payload: Option<Value>,
    /// Live caller connection for this RUN. A cheap `Arc` clone of
    /// the one connection the loop driver holds for the run, threaded
    /// into every firing's handle so any node can reach the caller via
    /// `ctx.caller()`. `None` for durable runs and for any worker that
    /// did not receive a `live_connection` request. Per-run, not
    /// per-firing: all firings of one run share the one caller.
    caller_connection: Option<Arc<dyn weft_core::caller::CallerConnection>>,
    /// The grant id and resolved value map of the RUNTIME-OWNED (`Ours`)
    /// connections this firing opened (`ctx.open`), released by the
    /// loop driver when the node's body finishes (see
    /// [`Self::close_opened_accesses`]); nothing node-facing releases
    /// one. A their-own connection is never tracked: there is nothing
    /// of the runtime's to retire, and the user's own secrets must
    /// not travel back on a release.
    opened_accesses: Mutex<Vec<(String, std::collections::BTreeMap<String, String>)>>,
    /// What this firing was last handed for each connection it opened,
    /// by connection id, as [`weft_core::access::handed_digest`]. A
    /// renewal (`ctx.renew`) carries it as the values that stopped
    /// working, so the store renews only while the connection still
    /// hands them and otherwise hands what replaced them. The LAST open
    /// counts: those are the values the node is using.
    handed: Mutex<HashMap<String, String>>,
}

impl RunnerHandle {
    /// One resolve of `access` for this firing, opened: the lease
    /// remembered, what it handed recorded ([`Self::handed`]), the
    /// signed-in client built. `stale` makes it a renewal
    /// ([`weft_core::context::RunHandle::renew_connection`]).
    async fn resolve_and_open(
        &self,
        access: &weft_core::access::Access,
        window: std::time::Duration,
        stale: Option<String>,
    ) -> WeftResult<weft_core::access::OpenedConnection> {
        let renewing = stale.is_some();
        let service = access.service().to_string();
        let req = weft_broker_client::protocol::ResolveConnectionRequest {
            run_id: self.run_id,
            node_id: self.node_id.clone(),
            frames: self.node_frames.clone(),
            node_type: self.node_type.clone(),
            connection_id: access.access_id().to_string(),
            service: service.clone(),
            required_permissions: access.required_permissions().to_vec(),
            required_values: access.required_values().to_vec(),
            expected_duration_secs: window.as_secs(),
            stale,
        };
        let resp = self.clients.access_broker.resolve_connection(&req, self.run_instance.as_ref()).await.map_err(|e| {
            WeftError::NodeFailed(format!("{} the '{service}' connection: {e:#}", if renewing { "renew" } else { "open" }))
        })?;
        // Remember the lease so the loop driver releases it when this
        // node's body finishes (`close_opened_accesses`). Only an
        // Ours-owned connection is remembered: a release retires a
        // runtime-supplied credential, and a their-own connection's
        // stored values are the user's own and never travel back.
        if let Some(node) = &resp.published_by {
            self.infra_made.lock().expect("infra connections poisoned").insert(node.clone());
        }
        self.handed.lock().unwrap().insert(access.access_id().to_string(), weft_core::access::handed_digest(&resp.values));
        if resp.owner.is_platform() {
            self.opened_accesses
                .lock()
                .unwrap()
                .push((access.access_id().to_string(), resp.values.clone()));
        }

        let steps = weft_core::access::client::resolve_steps(&resp.auth, &resp.values)
            .map_err(|e| {
                WeftError::NodeFailed(format!(
                    "the '{service}' connection's auth steps do not resolve: {e}"
                ))
            })?;
        let sink = Arc::new(crate::metering::CostSink {
            journal: self.record.journal.clone(),
            writer: self.clients.writer.clone(),
            replica: self.worker_replica.clone(),
            pending: self.record.costs.clone(),
            open_charges: self.clients.open_charges.clone(),
            run_id: self.run_id,
            node_id: self.node_id.clone(),
            frames: self.node_frames.clone(),
            service: service.clone(),
            origin: resp.owner.clone(),
            cancellation: self.cancellation.clone(),
        });
        let client = crate::metering::connection_client(
            &service,
            steps.clone(),
            resp.relay_url.as_deref(),
            sink.clone(),
            self.clients.shared.clone(),
        )?;
        let dialer = Arc::new(crate::socket::ConnectionSocketDial::new(
            steps,
            resp.relay_url.clone(),
            sink,
        ));
        Ok(weft_core::access::OpenedConnection::assemble(
            service,
            resp.values,
            resp.auth,
            resp.identity,
            resp.owner,
            resp.way,
            client,
            dialer,
        ))
    }

    /// This firing's wait-liveness identity: the node id plus its loop
    /// frame stack. A loop running the same body N times in parallel has
    /// N distinct firings (one per frame), so their wait liveness never
    /// conflates.
    fn firing_location(&self) -> FiringLocation {
        FiringLocation::new(self.node_id.clone(), self.node_frames.clone())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        project_id: uuid::Uuid,
        run_id: RunId,
        node_id: String,
        place: String,
        node_type: String,
        node_frames: weft_core::frames::LoopFrames,
        clients: EngineClients,
        record: RunRecord,
        published_service: Option<weft_core::AccessSpec>,
        worker_replica: String,
        tenant_id: String,
        cancellation: Arc<CancellationFlag>,
        waits: Arc<WaitTracker>,
        bus_coordinator: Arc<BusCoordinator>,
        declared_outputs: Arc<HashMap<String, WeftType>>,
        declared_inputs: Arc<HashMap<String, WeftType>>,
        wired_outputs: std::collections::HashSet<String>,
    ) -> Self {
        let places = weft_core::context::Places::new(place.clone());
        Self {
            project_id,
            run_id,
            settings: weft_core::run_settings::RunSettings::default(),
            without_program: false,
            per_instance: None,
            run_instance: None,
            declared_infra: Arc::new(weft_core::project::DeclaredInfra::default()),
            program: None,
            infra_reached: Default::default(),
            buses: Arc::new(weft_core::bus::FiringBuses::default().cancelled_by(cancellation.clone())),
            baked_outputs: Default::default(),
            baked_emitted: Default::default(),
            infra_made: Default::default(),
            place,
            node_id,
            node_type,
            node_frames,
            clients,
            record,
            published_service,
            worker_replica,
            tenant_id,
            cancellation,
            saved: Mutex::new(None),
            resumed_helper: Mutex::new(None),
            kept: AtomicBool::new(false),
            recorded_waits: Vec::new(),
            places,
            wait_in_flight: Mutex::new(None),
            open_waits: Mutex::new(std::collections::HashSet::new()),
            counters: Arc::new(Mutex::new(Counters::default())),
            feeds: Vec::new(),
            feeds_taken_at_start: Vec::new(),
            retry: None,
            failed_try: Mutex::new(None),
            used_a_bus: AtomicBool::new(false),
            next_side_effect_index: AtomicU32::new(0),
            entry_register_count: AtomicU32::new(0),
            emit_tx: None,
            port_claims: Mutex::new(PortClaims::default()),
            stream_caps: Mutex::new(Arc::new(HashMap::new())),
            waits,
            bus_coordinator,
            declared_outputs,
            declared_inputs,
            wired_outputs,
            wake_payload: None,
            caller_connection: None,
            opened_accesses: Mutex::new(Vec::new()),
            handed: Mutex::new(HashMap::new()),
        }
    }

    /// The recipe this node publishes against, from its own metadata
    /// (resolved by the compiler). The service is not something the
    /// body says: it is declared once, in `publishes`, and read from
    /// here, so a body and its metadata cannot disagree about it.
    /// Wait for an address to answer, saying where the wait has got
    /// to on THIS node's own output.
    ///
    /// The breadcrumb goes through the journal like any other node
    /// log, so a run that is waiting on a slow workload says so where
    /// the person watching it is already looking.
    async fn wait_until_routable_logging(&self, url: &str, name: &str) -> WeftResult<()> {
        let lines = std::sync::Mutex::new(Vec::<String>::new());
        let outcome = wait_until_routable(
            url,
            name,
            self.clients.clock.as_ref(),
            self.cancellation.as_ref(),
            &|line: String| lines.lock().expect("breadcrumbs").push(line),
        )
        .await;
        // Shipped after the wait rather than inside it: the sink is
        // called from a plain closure, and journaling is async.
        for line in lines.into_inner().expect("breadcrumbs") {
            self.log(LogLevel::Info, line).await?;
        }
        outcome
    }

    fn published_spec(&self) -> WeftResult<weft_core::AccessSpec> {
        self.published_service.clone().ok_or_else(|| {
            WeftError::Config(
                "this node hands out a connection to a service it runs, but its metadata \
                 does not say which: add `\"publishes\": \"<service>\"` to it"
                    .to_string(),
            )
        })
    }

    /// `ctx.after_node(call, access)`: the node owes `call` when it
    /// ends, sent through `access` (`None`: plain) as the call's `when`
    /// says (`weft_core::signal::cancel_call`). On the run's record before
    /// it answers, so a worker that picks the run up after a crash still
    /// owes it. A body run again that registers the same call again owes
    /// it once.
    pub async fn after_node(
        &self,
        call: weft_core::signal::CancelCall,
        access: Option<weft_core::primitive::AccessRef>,
    ) -> WeftResult<()> {
        call.validate().map_err(|why| WeftError::Input(format!("node '{}': {why}", self.place)))?;
        let owes = |owed: &weft_journal::OwedCalls| owed.owes(&self.node_id, &self.node_frames, &call, &access);
        if owes(&self.record.owed.lock().expect("owed calls poisoned")) {
            return Ok(());
        }
        let event = RunEvent::EndCallOwed {
            run_id: self.run_id,
            node_id: self.node_id.clone(),
            frames: self.node_frames.clone(),
            call: call.clone(),
            access: access.clone(),
            at_unix: now_unix(),
        };
        self.record
            .journal
            .record_event(&event, Some(&self.worker_replica))
            .await
            .map_err(|e| WeftError::NodeFailed(format!("put the call this node owes when it ends on the run's record: {e:#}")))?;
        self.record.owed.lock().expect("owed calls poisoned").owe(&self.node_id, &self.node_frames, &call, &access);
        Ok(())
    }

    /// The firing ended: send the calls it owed that go out for how it
    /// ended (a cancel when the run's cancel is tripped, any other end
    /// otherwise), before its ending is written (`crate::end_calls`).
    pub(crate) async fn settle_end_calls(&self) {
        let owed = self.record.owed.lock().expect("owed calls poisoned").take(&self.node_id, &self.node_frames);
        if owed.is_empty() {
            return;
        }
        let sender = crate::end_calls::Sender {
            clients: &self.clients,
            journal: &self.record.journal,
            replica: &self.worker_replica,
            run_id: self.run_id,
            instance: self.run_instance.as_ref(),
        };
        sender.send(owed, self.cancellation.is_cancelled(), |_| self.node_type.clone()).await;
    }

    /// Release every runtime-owned connection this firing opened (the
    /// only kind tracked; see `opened_accesses`). The loop driver
    /// calls this once the node's body has finished (any outcome); a
    /// release that fails is logged loudly rather than failing the
    /// node, because a runtime-supplied credential's own window is the
    /// backstop. Returns one entry per failed release (empty = all
    /// released), so callers that must surface a leak can.
    pub async fn close_opened_accesses(&self) -> Vec<String> {
        let opened: Vec<(String, std::collections::BTreeMap<String, String>)> =
            std::mem::take(&mut *self.opened_accesses.lock().unwrap());
        let mut failures = Vec::new();
        for (grant, values) in opened {
            let req = weft_broker_client::protocol::ReleaseConnectionRequest {
                run_id: self.run_id,
                values,
            };
            if let Err(e) = self.clients.access_broker.release_connection(&req).await {
                tracing::error!(
                    target: "weft_engine::metering",
                    node = %self.node_id,
                    grant = %grant,
                    "releasing a connection failed (its window remains the backstop): {e:#}"
                );
                failures.push(format!("grant {grant}: {e:#}"));
            }
        }
        failures
    }

    /// Wire the emission channel. Called by the loop driver before
    /// dispatching the node so `pulse_downstream` can reach the loop.
    pub fn with_emit_channel(
        mut self,
        emit_tx: mpsc::UnboundedSender<TaskMsg>,
    ) -> Self {
        self.emit_tx = Some(emit_tx);
        self
    }

    /// Wire the wake payload for this dispatch. Called by the loop
    /// driver only when consuming a `NodeKicked` for a firing trigger;
    /// every other dispatch leaves `wake_payload` as None.
    pub fn with_wake_payload(mut self, payload: Value) -> Self {
        self.wake_payload = Some(payload);
        self
    }

    /// Wire the run's live caller connection. Called by the loop
    /// driver for every firing of a run that has a caller attached, so
    /// `ctx.caller()` resolves on any node. Left `None` otherwise.
    pub fn with_caller_connection(
        mut self,
        conn: Option<Arc<dyn weft_core::caller::CallerConnection>>,
    ) -> Self {
        self.caller_connection = conn;
        self
    }

    /// How the run this firing belongs to is kept, stamped by the loop
    /// driver from the run's `RunStarted`.
    pub fn with_settings(mut self, settings: weft_core::run_settings::RunSettings) -> Self {
        self.settings = settings;
        self
    }

    /// The run this firing belongs to runs no program (a node test's).
    #[cfg(any(test, feature = "node-tests"))]
    pub fn without_program(mut self) -> Self {
        self.without_program = true;
        self
    }

    /// Number this handle's waits and program calls on `counters`,
    /// shared with the other handles of a live node test (see
    /// `counters`): each `rig.run` is a firing of the same node under the
    /// same run, so a second run's first wait carries on from the first
    /// run's numbering instead of taking its identity, and with it its
    /// answer.
    #[cfg(feature = "node-tests")]
    pub fn with_counters(mut self, counters: Arc<Mutex<Counters>>) -> Self {
        self.counters = counters;
        self
    }

    /// Whether this node exists once per instance at the place it fires
    /// (from its definition, `NodeDefinition::per_instance_at`).
    pub fn with_per_instance(mut self, per_instance: Option<weft_core::instance::PerInstance>) -> Self {
        self.per_instance = per_instance;
        self
    }

    /// The instance the run is for (see `run_instance`).
    pub fn with_run_instance(mut self, run_instance: Option<weft_core::instance::InstanceId>) -> Self {
        self.run_instance = run_instance;
        self
    }

    /// Which copies of its infra the run's program declares, computed
    /// once per run. Without it the handle resolves only the node's own
    /// infra, never one another node shared.
    pub fn with_declared_infra(mut self, declared_infra: Arc<weft_core::project::DeclaredInfra>) -> Self {
        self.declared_infra = declared_infra;
        self
    }

    /// The program an instance's run runs; none for the owner's, whose
    /// signals reach what they reach without it.
    pub fn with_program(mut self, program: Option<Arc<weft_core::ProjectDefinition>>) -> Self {
        self.program = program;
        self
    }

    /// `spec` with the hosts the author wrote noted on it: on this node,
    /// or as the infra it was handed the address of.
    fn noted(&self, mut spec: SignalSpec) -> SignalSpec {
        let node = self.program.as_ref().and_then(|program| Some((program, program.nodes.iter().find(|node| node.id == self.node_id)?)));
        if let Some((program, node)) = node {
            let mut written = weft_core::outside::written::Written::of_node(program, node);
            self.infra_reached.lock().expect("infra addresses poisoned").iter().for_each(|url| written.add_url(url));
            spec.note_written(&written);
        }
        spec
    }

    pub fn with_baked_outputs(mut self, baked_outputs: std::collections::BTreeSet<String>) -> Self {
        self.baked_outputs = baked_outputs;
        self
    }

    /// What the firing emitted on its baked outputs: in this run of the
    /// body, and before it paused (the value downstream received, which
    /// the body run again never sends again).
    pub fn baked_emitted(&self) -> std::collections::BTreeMap<String, serde_json::Value> {
        let mut baked = self.baked_emitted.lock().expect("baked emissions poisoned").clone();
        for (port, value) in &self.lock_port_claims().sent_before_pause {
            if let Some(value) = value.as_deref().filter(|_| self.baked_outputs.contains(port)) {
                baked.insert(port.clone(), value.clone());
            }
        }
        baked
    }

    /// `failure`, and when the firing used a connection an infra node's
    /// setup made, the way out if that connection's values went stale: a
    /// change the infra never reported is nothing weft saw, and running the
    /// node's setup again makes the connection again.
    pub fn with_infra_hint(&self, failure: String) -> String {
        let made = self.infra_made.lock().expect("infra connections poisoned");
        if made.is_empty() {
            return failure;
        }
        let nodes: Vec<&str> = made.iter().map(String::as_str).collect();
        format!(
            "{failure}\n(this node used a connection the infra of {} made; if its values changed where weft could not see, \
             such as a password reset whose report never arrived, `weft infra rebake {}` makes it again)",
            nodes.join(", "),
            nodes[0],
        )
    }

    /// Wait for this run's own cancel, which something this run asked for
    /// (`what`) already issued, warning every [`SELF_STOP_BREADCRUMB`] so a
    /// stop that never lands reads as stuck in the logs (`weft stop` ends
    /// it). Answers the cancel.
    async fn wait_for_own_stop(&self, what: &str) -> WeftError {
        let cancelled = self.cancellation.cancelled_err();
        tokio::pin!(cancelled);
        let mut breadcrumb = tokio::time::interval(SELF_STOP_BREADCRUMB);
        breadcrumb.tick().await;
        loop {
            tokio::select! {
                err = &mut cancelled => return err,
                _ = breadcrumb.tick() => tracing::warn!(
                    target: "weft_engine::context",
                    run_id = %self.run_id,
                    node = %self.node_id,
                    what,
                    "this run asked to be stopped with the rest and is waiting for its own stop to \
                     land; if it never does, `weft stop` ends the run"
                ),
            }
        }
    }

    fn next_side_effect_index(&self) -> u32 {
        self.next_side_effect_index.fetch_add(1, Ordering::SeqCst)
    }

    /// What the firing carries on from ([`FiringResume`]): its saved
    /// state (and with it its counters, its yield count and where it
    /// stands on its buses), and the waits it made.
    pub fn with_resume(mut self, resume: FiringResume) -> Self {
        if let Some(saved) = &resume.saved {
            *self.counters.lock().expect("counters poisoned") = saved.counters;
            *self.resumed_helper.lock().expect("resumed helper poisoned") = saved.helper.clone();
            self.buses = Arc::new(weft_core::bus::FiringBuses::resumed(saved.positions.buses.clone()).cancelled_by(self.cancellation.clone()));
            self.buses.used_before_its_pause(&self.firing_location(), |id| self.bus_coordinator.bus(id));
            self.lock_port_claims().stream_items = saved.positions.yielded;
        }
        self.lock_port_claims().items_on_record = resume.items_on_record;
        *self.saved.lock().expect("saved state poisoned") = resume.saved;
        self.recorded_waits = resume.waits;
        self
    }

    /// Put on record what the firing took off its streams since it last
    /// did (`weft_core::generator::GeneratorFeed::takes_to_record`): with
    /// each save of its state, and at its end. A firing run again after a
    /// crash from its last save is then handed again what it took since.
    pub async fn record_takes(&self) -> WeftResult<()> {
        let at = FiringLocation::new(self.node_id.clone(), self.node_frames.clone());
        let Some(taken) = takes_to_record(&self.feeds, self.run_id, &at) else {
            return Ok(());
        };
        self.record
            .journal
            .record_event(&taken, Some(&self.worker_replica))
            .await
            .map_err(|e| WeftError::NodeFailed(format!("node '{}' could not record what it took off its streams: {e:#}", self.place)))
    }

    /// The firing's stream inputs, whose takes its saved state carries.
    pub fn with_feeds(mut self, feeds: Vec<Arc<weft_core::generator::GeneratorFeed>>) -> Self {
        self.feeds_taken_at_start = feeds.iter().map(|feed| feed.taken_so_far()).collect();
        self.feeds = feeds;
        self
    }

    /// The node's `_retry` for this firing: its policy, what its metadata
    /// says about doing its work twice, and the tries of the firing that
    /// failed before this one. Set after everything that says whether the
    /// run can pause, and after the saved state.
    pub fn with_retry(
        mut self,
        policy: weft_core::retry::Policy,
        features: &weft_core::node::NodeFeatures,
        before: &[weft_core::retry::FailedTry],
    ) -> Self {
        let failed_before = u32::try_from(before.len()).unwrap_or(u32::MAX);
        let cannot = self.cannot_retry_here();
        let effects = (failed_before < policy.times && cannot.is_none())
            .then(|| weft_core::retry::Effects::of_try(features.declares_outside_work));
        // A call numbered before where the body's saved state carries on is
        // behind it: the body does not come to it again.
        let first = self.counters.lock().expect("counters poisoned").program_calls;
        let owed = before.last().map_or_else(Vec::new, |last| last.calls.iter().filter(|call| call.number >= first).cloned().collect());
        self.retry = Some(RetryOf {
            policy,
            safe_to_repeat: features.safe_to_repeat,
            failed_before,
            cannot,
            calls: Mutex::new(CallsOfTries { owed, made: Vec::new() }),
            effects,
        });
        self
    }

    /// The body is about to make program call `number`, one that changes
    /// something, asking `content`. A try after a failed one makes the
    /// calls the earlier ones made that name their result, under the same
    /// numbers, and finds what those made. One that asks something else
    /// there, or anything else while some are still owed, could be the
    /// earlier call in other words: it is refused, unless the node says
    /// doing its work twice is safe. `named`: this one names its result, so
    /// the next try will be held to it.
    fn held_to_earlier_tries(&self, number: u32, name: &str, content: String, named: bool) -> WeftResult<()> {
        let Some(retry) = &self.retry else { return Ok(()) };
        let call = weft_core::retry::MadeCall { number, name: name.to_string(), content };
        let mut calls = retry.calls.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let same = calls.owed.iter().position(|owed| *owed == call);
        match (same, calls.owed.first()) {
            (Some(at), _) => {
                calls.owed.remove(at);
            }
            (None, Some(owed)) if !retry.safe_to_repeat => {
                return Err(WeftError::NodeFailed(format!(
                    "an earlier try of this node made the call '{}', and this one asks for '{name}' without having made \
                     that same call again, so weft cannot tell whether it would do the same thing twice. The node's \
                     author can keep the call's result (`once` on what `ctx.keep` gives), so a new try carries on after \
                     it, make it ask the same thing every time, or say that doing its work twice is safe \
                     (`features.safeToRepeat` in its metadata.json)",
                    owed.name
                )))
            }
            _ => {}
        }
        if named {
            calls.made.push(call);
        }
        Ok(())
    }

    /// The try that failed and waits for the next one, if this run of the
    /// body ended that way.
    pub fn failed_try(&self) -> Option<weft_core::retry::FailedTry> {
        self.failed_try.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    /// What this run of the body left outside itself that running it again
    /// would do twice, said so it finishes "this try had already ...".
    /// What it sent before an earlier pause does not count: the body run
    /// again sends that as nothing.
    fn left_behind(&self) -> Option<&'static str> {
        {
            let claims = self.lock_port_claims();
            let new_output = claims.mentioned.iter().any(|port| {
                if self.is_generator_output(port) {
                    claims.stream_items > claims.items_on_record
                        || (claims.ended_streams.contains(port) && !claims.streams_closed_before.contains(port))
                } else {
                    !claims.sent_before_pause.contains_key(port)
                }
            });
            if new_output {
                return Some("sent on an output, and a node downstream may have run on it");
            }
        }
        if self.used_a_bus.load(Ordering::SeqCst) {
            return Some("used a bus, and what it sent or read there cannot be taken back");
        }
        if self.feeds.iter().zip(&self.feeds_taken_at_start).any(|(feed, at_start)| feed.taken_so_far() > *at_start) {
            return Some("taken items off a stream, which are not handed out twice");
        }
        None
    }

    /// Why this run cannot wait for another try, if it cannot. The body is
    /// run again from the run's record, so a run that keeps none has
    /// nothing to run it from.
    fn cannot_retry_here(&self) -> Option<String> {
        if self.without_program {
            return Some("a node test runs one try (read `error.temporary()` to check what the node reports)".into());
        }
        if !self.settings.recorded() {
            return Some(format!(
                "this run keeps no record (`{}: false` on its trigger), and a try starts again from the record; \
                 turn `{}` back on for this trigger to have the node tried again",
                weft_core::run_settings::RECORDED_FIELD,
                weft_core::run_settings::RECORDED_FIELD,
            ));
        }
        match (self.unsuspendable(), self.settings.hold_secs()) {
            (Some(why), 0) => Some(format!("the run cannot wait here: {}", crate::held_waits::gave_up_because(why, 0))),
            _ => None,
        }
    }

    /// The body failed with `error` (`message` is what its failure reads).
    /// A node with a `_retry` whose failure may pass by itself, with tries
    /// left, and whose try did nothing a new one would do again, waits
    /// and is run again:
    /// the wait is a timer like any wait of the run (registered, on its
    /// record, held here while the run stays on its worker, paused with
    /// it), under a number no wait of the body takes
    /// (`weft_core::retry::wait_index`). The wait and the failed try go on
    /// record in one write, so the record never says the firing waits for
    /// a try without the wait it waits on.
    pub async fn after_failed_try(&self, error: &WeftError, message: &str) -> AfterFailedTry {
        use weft_core::retry::{decide, FailedTry, Tried, Verdict};
        let Some(retry) = &self.retry else { return AfterFailedTry::Final(None) };
        if let Some(why) = retry.cannot.as_ref().filter(|_| retry.failed_before < retry.policy.times) {
            return AfterFailedTry::Final(Some(format!("not tried again: {why}")));
        }
        // The random part of the wait, rolled once: the wait it gives is
        // what goes on record.
        let roll = (uuid::Uuid::new_v4().as_u128() >> 75) as f64 / (1u64 << 53) as f64;
        let did = retry.effects.as_ref().and_then(|effects| effects.first());
        let tried = Tried {
            failed_before: retry.failed_before,
            fact: error.temporary(),
            safe_to_repeat: retry.safe_to_repeat,
            left_behind: self.left_behind(),
            did: did.as_deref(),
        };
        let wait = match decide(&retry.policy, &tried, roll) {
            Verdict::Final { note } => return AfterFailedTry::Final(Some(note)),
            Verdict::Again { wait } => wait,
        };
        if let Some(why) = self.cannot_retry_here() {
            return AfterFailedTry::Final(Some(format!("not tried again: {why}")));
        }
        let attempt = retry.failed_before + 1;
        let n = weft_core::retry::wait_index(attempt);
        let wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        let spec = weft_core::signal::to_spec(weft_core::signal::Timer { spec: weft_core::signal::TimerSpec::After { duration_ms: wait_ms } });
        let registered = enqueue_register_signal_task(
            self.clients.tasks.as_ref(),
            self.run_id,
            &self.node_id,
            &self.node_frames,
            &spec,
            true,
            &self.tenant_id,
            n,
            None,
        )
        .await;
        let token = match registered {
            Ok(weft_core::primitive::RegisterSignalResult::Registered { token }) => token,
            Ok(_) => return AfterFailedTry::Final(Some("not tried again: the wait before the next try was captured instead of registered".into())),
            Err(e) => return AfterFailedTry::Final(Some(format!("not tried again: the wait before the next try could not be set up: {e:#}"))),
        };
        let at_unix = now_unix();
        let calls = {
            let calls = retry.calls.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            calls.made.iter().chain(&calls.owed).cloned().collect()
        };
        let tried = FailedTry { attempt, tries: retry.policy.tries(), error: message.to_string(), wait_ms, at_unix, calls };
        let rows = [
            RunEvent::SuspensionRegistered {
                run_id: self.run_id,
                node_id: self.node_id.clone(),
                frames: self.node_frames.clone(),
                token: token.clone(),
                spec,
                wait_index: n,
                at_unix,
            },
            RunEvent::NodeTryFailed {
                run_id: self.run_id,
                node_id: self.node_id.clone(),
                frames: self.node_frames.clone(),
                attempt,
                tries: tried.tries,
                error: tried.error.clone(),
                wait_ms,
                token: token.clone(),
                at_unix,
                calls: tried.calls.clone(),
            },
        ];
        if let Err(e) = self.record.journal.record_events(&rows, Some(&self.worker_replica)).await {
            let withdrawn = self.withdraw(token).await.err().map_or_else(String::new, |e| format!("; and {e}"));
            return AfterFailedTry::Final(Some(format!("not tried again: the failed try could not be put on the run's record: {e:#}{withdrawn}")));
        }
        tracing::info!(
            target: "weft_engine::retry",
            node = %self.node_id, run_id = %self.run_id, attempt, tries = tried.tries, wait_ms, token = %token,
            "a try failed; waiting for the next one",
        );
        *self.failed_try.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(tried);
        match self.wait_in_call(token.clone()).await {
            Ok(_) => AfterFailedTry::Again(token),
            Err(WeftError::Suspended { .. }) => AfterFailedTry::Paused(token),
            Err(e) => {
                *self.failed_try.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                AfterFailedTry::Final(Some(format!("not tried again: {e}")))
            }
        }
    }

    /// What the firing being resumed sent or closed before it paused:
    /// the body run again sends nothing on those ports, and
    /// the values stand for them (an infra setup bakes them).
    ///
    /// A stream output is not one of those: its items are numbered
    /// ([`FiringResume::items_on_record`]), and only a stream it closed
    /// before the pause is kept, which a close again leaves closed and a
    /// yield after is refused.
    pub fn with_sent_before_pause(self, sent: SentBeforePause) -> Self {
        {
            let mut claims = self.lock_port_claims();
            for (port, value) in sent {
                match (self.is_generator_output(&port), value) {
                    (true, None) => {
                        claims.streams_closed_before.insert(port);
                    }
                    (true, Some(_)) => {}
                    (false, value) => {
                        claims.sent_before_pause.insert(port, value);
                    }
                }
            }
        }
        self
    }

    /// The body returned (ended or paused): from here on an emission, a
    /// wait or a save through this handle (from a task the body spawned
    /// with a clone of its ctx) is refused, because the firing it would
    /// belong to is no longer running. Taken under the claims lock every
    /// emission sends under, so an emission is either on the channel
    /// before the firing's terminal or refused. Every name the firing has
    /// on a bus leaves with `end`, how it returned
    /// (`weft_core::bus::body_end`), the ones it took this run of its body
    /// and the ones it held over an earlier pause alike, and a bus left
    /// with nobody on it ends that way; a body that paused (`None`) leaves
    /// nothing, and carries on from its state, a member still.
    pub fn end_body(&self, end: Option<weft_core::bus::StreamEnd>) {
        // Read before the body's names leave its buses: a try that used
        // one is not tried again. Only a node with a `_retry` reads it.
        if self.retry.is_some() {
            self.used_a_bus.store(!self.buses.positions().is_empty(), Ordering::SeqCst);
        }
        self.lock_port_claims().body_returned = true;
        match end {
            Some(end) => self.leave_buses(end),
            // Paused: what it used, its saved positions say from here on.
            None => self.buses.paused(&self.firing_location(), |id| self.bus_coordinator.bus(id)),
        }
    }

    /// The refusal for anything done through this handle after its body
    /// returned or paused (see [`Self::end_body`]).
    fn outlived(&self, what: &str) -> WeftError {
        WeftError::NodeFailed(format!(
            "node '{}' {what} after its body returned or paused; a firing owns only what is done \
             while its body runs, so a task spawned with a clone of ctx has to finish before the \
             body returns, and a body that paused hands the pause back with `?` rather than going on",
            self.place
        ))
    }

    /// Reject any port name the node didn't declare in its metadata.
    /// Runs BEFORE the one-emission-per-port gate so a typo'd port is
    /// surfaced as the actual bug (undeclared) rather than as a misleading
    /// "already emitted" error after a second misspelled emit. Without
    /// this, the loop driver's postprocess layer would route through its
    /// undeclared-port fallthrough and silently drop the emit, leaving
    /// a downstream Gather hanging.
    fn check_declared_outputs(&self, ports: &[String]) -> WeftResult<()> {
        for port_name in ports {
            if !self.declared_outputs.contains_key(port_name) {
                return Err(WeftError::NodeFailed(format!(
                    "node '{}' tried to emit on undeclared output port '{}'. \
                     Declare it in metadata.json's outputs list, or correct \
                     the port name in the node body.",
                    self.place, port_name
                )));
            }
        }
        Ok(())
    }

    /// Whether this node declares `port` as a `Generator[T]` output
    /// (a user alias whose body is one included).
    fn is_generator_output(&self, port: &str) -> bool {
        self.declared_outputs
            .get(port)
            .is_some_and(|t| t.as_generator().is_some())
    }

    /// Claim a set of output ports for this firing under the
    /// one-emission-per-port rule. Errors loud the first time any port
    /// would be claimed twice (whether by `pulse_downstream` re-emit or
    /// a `close_port` after an emit, in either order). `Generator[T]`
    /// ports are exempt from the once-only claim (every emission is one
    /// item of the stream) but are refused after their explicit close
    /// (a yield past the end). The check is transactional: if any port
    /// in `ports` collides, NONE is recorded, so the caller sees a
    /// clean "this attempt failed" instead of a partial mention that
    /// would poison later legitimate emissions.
    fn claim(&self, claims: &mut PortClaims, ports: &[String]) -> WeftResult<()> {
        for port_name in ports {
            if claims.ended_streams.contains(port_name) || claims.streams_closed_before.contains(port_name) {
                return Err(WeftError::NodeFailed(format!(
                    "node '{}' yielded on stream port '{}' after closing it; a close \
                     ends the stream, nothing can follow it.",
                    self.place, port_name
                )));
            }
            if claims.mentioned.contains(port_name) && !self.is_generator_output(port_name) {
                return Err(WeftError::NodeFailed(format!(
                    "node '{}' touched port '{}' twice in one firing. \
                     Each output port can be emitted or closed AT MOST ONCE per \
                     firing; release ports incrementally (e.g. a bus marker early, \
                     a `done` flag at the end) but never re-emit or re-close a port.",
                    self.place, port_name
                )));
            }
        }
        for port_name in ports {
            claims.mentioned.insert(port_name.clone());
        }
        Ok(())
    }

    /// Claim what `kind` touches and send it to the loop driver, in ONE
    /// hold of the claims lock: refused once the body returned (see
    /// [`Self::end_body`]); a port the firing sent before it paused is
    /// claimed for this run of the body and sends nothing (it went out
    /// before the pause);
    /// the rest goes out under the id its place derives. Answers whether
    /// anything was sent.
    fn claim_and_send(&self, kind: EmitKind, delivery: Option<Arc<DeliveryGate>>) -> WeftResult<bool> {
        let mut claims = self.lock_port_claims();
        let kind = match kind {
            EmitKind::Values(mut output) => {
                let ports: Vec<String> = output.outputs.keys().cloned().collect();
                if claims.done() {
                    return Err(self.outlived(&format!("emitted on '{}'", ports.join("', '"))));
                }
                self.claim(&mut claims, &ports)?;
                // A stream item numbered below what the record holds was
                // yielded before a pause: it stands, and this yield sends
                // nothing, waiting (when asked) for that item's take.
                if output.outputs.keys().any(|port| self.is_generator_output(port)) && claims.stream_items < claims.items_on_record {
                    let item = claims.stream_items;
                    claims.stream_items += 1;
                    if delivery.is_none() {
                        return Ok(false);
                    }
                    claims.yield_in_flight = Some(item);
                    let id = weft_core::run::emission::stream_emission(&self.node_id, &self.node_frames, item);
                    self.send_emission(id, EmitKind::Again { ports }, delivery)?;
                    return Ok(true);
                }
                output.outputs.retain(|port, _| !claims.sent_before_pause.contains_key(port));
                if output.outputs.is_empty() {
                    return Ok(false);
                }
                if !self.baked_outputs.is_empty() {
                    let mut baked = self.baked_emitted.lock().expect("baked emissions poisoned");
                    for (port, value) in output.outputs.iter().filter(|(port, _)| self.baked_outputs.contains(*port)) {
                        baked.insert(port.clone(), value.clone());
                    }
                }
                EmitKind::Values(output)
            }
            EmitKind::Close { port } => {
                if claims.done() {
                    return Err(self.outlived(&format!("closed '{port}'")));
                }
                if self.is_generator_output(&port) {
                    if !claims.ended_streams.insert(port.clone()) {
                        return Err(WeftError::NodeFailed(format!(
                            "node '{}' closed stream port '{}' twice; a stream ends once.",
                            self.place, port
                        )));
                    }
                    claims.mentioned.insert(port.clone());
                    // Closed before the pause already: it stays closed.
                    if claims.streams_closed_before.contains(&port) {
                        return Ok(false);
                    }
                } else {
                    self.claim(&mut claims, std::slice::from_ref(&port))?;
                }
                if claims.sent_before_pause.contains_key(&port) {
                    return Ok(false);
                }
                EmitKind::Close { port }
            }
            EmitKind::Again { .. } => unreachable!("a body's emission is never an `Again`: the claim makes one"),
        };
        // One id per firing for its ordinary ports, one per item for a
        // yield: what the fold re-derives from the row, and what a body
        // run again that sent a port again would land on.
        let id = match &kind {
            EmitKind::Values(output) if output.outputs.keys().any(|port| self.is_generator_output(port)) => {
                let item = claims.stream_items;
                claims.stream_items += 1;
                if delivery.is_some() {
                    claims.yield_in_flight = Some(item);
                }
                weft_core::run::emission::stream_emission(&self.node_id, &self.node_frames, item)
            }
            _ => weft_core::run::emission::body_emission(&self.node_id, &self.node_frames),
        };
        self.send_emission(id, kind, delivery)?;
        Ok(true)
    }

    fn lock_port_claims(&self) -> std::sync::MutexGuard<'_, PortClaims> {
        self.port_claims
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Why the run cannot pause right now, if it cannot.
    fn unsuspendable(&self) -> Option<crate::held_waits::Unsuspendable> {
        if self.without_program {
            return Some(crate::held_waits::Unsuspendable::NoProgram);
        }
        if self.places.holding() {
            return Some(crate::held_waits::Unsuspendable::Holding);
        }
        crate::held_waits::unsuspendable(self.caller_connection.as_ref(), self.settings)
    }

    /// Take the firing's next wait number.
    fn next_wait(&self) -> u32 {
        let mut counters = self.counters.lock().expect("counters poisoned");
        let n = counters.waits;
        counters.waits += 1;
        n
    }

    /// Take the firing's next program-call number.
    fn next_program_call(&self) -> u32 {
        let mut counters = self.counters.lock().expect("counters poisoned");
        let n = counters.program_calls;
        counters.program_calls += 1;
        n
    }

    /// [`Self::wait_in_call`] for the wait numbered `n`: a pause in it
    /// saves the counters from before it.
    async fn wait_numbered(&self, n: u32, token: String) -> WeftResult<Value> {
        *self.wait_in_flight.lock().expect("wait in flight poisoned") = Some(n);
        let ended = self.wait_in_call(token).await;
        if !matches!(ended, Err(WeftError::Suspended { .. })) {
            *self.wait_in_flight.lock().expect("wait in flight poisoned") = None;
        }
        ended
    }

    /// Where the firing stands, for its saved state: its positions and
    /// counters now, or, `pausing` inside a call, from before that call
    /// (the wait it pauses in takes the same number again, the item it
    /// pauses yielding is the same item). `streams`: where it stands on its
    /// streams, read for this save
    /// (`weft_core::generator::GeneratorFeed::saved_of`).
    fn standing(&self, pausing: bool, streams: weft_core::generator::StreamsSaved) -> (Positions, Counters) {
        let claims = self.lock_port_claims();
        let yielded = match (pausing, claims.yield_in_flight) {
            (true, Some(item)) => item,
            _ => claims.stream_items,
        };
        drop(claims);
        let positions = Positions {
            buses: self.buses.positions(),
            taken: streams.taken,
            ended: streams.ended,
            drained: streams.drained,
            yielded,
        };
        let mut counters = *self.counters.lock().expect("counters poisoned");
        if pausing {
            if let Some(n) = *self.wait_in_flight.lock().expect("wait in flight poisoned") {
                counters.waits = n;
            }
        }
        (positions, counters)
    }

    /// The error a wait of this node given up for `why` fails its call with.
    fn gave_up(&self, why: &str) -> WeftError {
        WeftError::WaitGaveUp(format!("node '{}' gave up its wait: {why}", self.place))
    }

    /// [`Self::hold_or_suspend`], with the wait counted open while the
    /// call is inside it: until it is answered or given up. One the call
    /// suspends on stays open, since the firing pauses on it.
    async fn wait_in_call(&self, token: String) -> WeftResult<Value> {
        self.lock_open_waits().insert(token.clone());
        let ended = self.hold_or_suspend(token.clone()).await;
        if !matches!(ended, Err(WeftError::Suspended { .. })) {
            self.lock_open_waits().remove(&token);
        }
        ended
    }

    fn lock_open_waits(&self) -> std::sync::MutexGuard<'_, std::collections::HashSet<String>> {
        self.open_waits.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Withdraw every wait this firing left open, once it ended for good
    /// (the drive calls this as it applies the firing's terminal, a panic's
    /// included): no call is left to take an answer, so nobody is asked
    /// for one any more (a polling kind stops polling, a holder lets go),
    /// and one that comes anyway is dropped. A firing that paused keeps
    /// its waits: it carries on from them.
    pub async fn withdraw_abandoned_waits(&self) -> WeftResult<()> {
        let abandoned: Vec<String> = self.lock_open_waits().drain().collect();
        for token in abandoned {
            self.waits.held().gave_up(&token);
            self.withdraw(token).await?;
        }
        Ok(())
    }

    /// Ask for the signal of wait `token` to be withdrawn.
    async fn withdraw(&self, token: String) -> WeftResult<()> {
        let payload = serde_json::to_value(weft_task_wire::WithdrawSignalPayload { run_id: self.run_id, token: token.clone() })
            .map_err(|e| WeftError::Suspension(format!("withdrawing wait {token} failed: {e}")))?;
        self.clients
            .tasks
            .enqueue_dedup(task_store::NewTask {
                kind: TaskKind::WithdrawSignal,
                project_id: None,
                dedup_key: Some(format!("withdraw/{token}")),
                run_id: Some(self.run_id),
                tenant_id: self.tenant_id.clone(),
                payload,
            })
            .await
            .map_err(|e| WeftError::Suspension(format!("withdrawing wait {token} failed: {e:#}")))?;
        Ok(())
    }

    /// Hold the wait `token` in this call until the drive ends it
    /// (`crate::held_waits`): its answer goes on the run's record and is
    /// the call's value, the run pausing (every node it runs waits, and
    /// its `pauseAfterSecs` ran out, or a hand-back) suspends it, and a
    /// wait given up fails the call. A wait never suspends on its own, so
    /// a run pauses in one way only: all its waits together. A run that
    /// cannot pause and holds for no time (`holdSecs: 0`) gives the wait
    /// up at once. A wait given up goes on the run's record, so this body
    /// run again fails the same wait the same way, and is withdrawn, so
    /// nobody is still asked to answer it.
    async fn hold_or_suspend(&self, token: String) -> WeftResult<Value> {
        use crate::held_waits::HeldEnd;
        let unsuspendable = self.unsuspendable();
        let end = match (unsuspendable, self.settings.hold_secs()) {
            (Some(why), 0) => {
                self.waits.held().gave_up(&token);
                HeldEnd::GaveUp(crate::held_waits::gave_up_because(why, 0))
            }
            _ => {
                let liveness = Arc::downgrade(&self.waits) as std::sync::Weak<dyn WaitLiveness>;
                // A firing holding its run waits until answered or given up.
                let pausable = unsuspendable != Some(crate::held_waits::Unsuspendable::Holding);
                self.waits.held().hold(&liveness, self.firing_location(), &token, pausable).await
            }
        };
        let why = match end {
            HeldEnd::Answered(answer) => {
                self.record
                    .journal
                    .record_event(
                        &RunEvent::wait_answered(self.run_id, token, answer.clone(), now_unix()),
                        Some(&self.worker_replica),
                    )
                    .await
                    .map_err(|e| WeftError::Suspension(format!("recording the answer to a held wait failed: {e:#}")))?;
                return match answer {
                    weft_core::primitive::WaitAnswer::Given { value } => Ok(value),
                    weft_core::primitive::WaitAnswer::Skipped => Err(weft_core::primitive::wait_skipped()),
                };
            }
            HeldEnd::Pause => return Err(WeftError::Suspended { token: Some(token) }),
            // Over already: the wait is withdrawn, and the body gets the
            // firing's failure.
            HeldEnd::FiringFailed(failure) => {
                self.withdraw(token).await.map_err(|e| WeftError::NodeFailed(format!("{failure}; and {e}")))?;
                return Err(WeftError::NodeFailed(failure));
            }
            HeldEnd::GaveUp(why) => why,
        };
        let error = self.gave_up(&why);
        self.record
            .journal
            .record_event(
                &RunEvent::SuspensionGaveUp {
                    run_id: self.run_id,
                    token: token.clone(),
                    error: error.to_string(),
                    at_unix: now_unix(),
                },
                Some(&self.worker_replica),
            )
            .await
            .map_err(|e| WeftError::Suspension(format!("{error}; and recording that failed: {e:#}")))?;
        self.withdraw(token).await.map_err(|e| WeftError::Suspension(format!("{error}; and {e}")))?;
        Err(error)
    }

    /// Ship an `EmitMsg` to the loop driver. Errors loud if the handle
    /// has no emit channel (runtime wiring bug) or the loop receiver is
    /// closed (loop dropped while the node task was still running).
    fn send_emission(
        &self,
        id: uuid::Uuid,
        kind: EmitKind,
        delivery: Option<Arc<DeliveryGate>>,
    ) -> WeftResult<()> {
        let Some(tx) = self.emit_tx.as_ref() else {
            return Err(WeftError::Config(
                "emission called on a handle with no emit channel \
                 (this is a runtime wiring bug)"
                    .into(),
            ));
        };
        // Snapshot bound to a local so no lock is held across the send.
        let stream_caps = self
            .stream_caps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        tx.send(TaskMsg::Emission(EmitMsg {
            loc: self.firing_location(),
            id,
            kind,
            delivery,
            stream_caps,
        }))
        .map_err(|_| {
            WeftError::Runtime(anyhow::anyhow!(
                "emission: loop driver receiver closed"
            ))
        })?;
        Ok(())
    }
}

/// Ship the lifecycle event for a fresh dispatch of (node, frames):
/// `NodeResumed` if this dispatch is resuming a prior firing (either
/// suspension-resolved with a token, or a group boundary re-fired after
/// a refold, with none), otherwise `NodeStarted`. The row's load-bearing
/// job in both cases is marking the point at which the fold absorbs
/// every pulse pending at the location, so a later re-fire's un-absorb
/// sees every pulse this dispatch consumed.
///
/// Invalid combo (is_resume=false AND resume_token=Some) panics in
/// debug: a caller flipping one but not the other would silently
/// write a NodeStarted while discarding a resume token.
pub async fn ship_node_lifecycle(
    journal: &dyn JournalClient,
    replica: &str,
    run_id: RunId,
    node_id: &str,
    frames: &weft_core::frames::LoopFrames,
    resume_token: Option<&str>,
    is_resume: bool,
) {
    debug_assert!(
        is_resume || resume_token.is_none(),
        "ship_node_lifecycle: resume_token passed with is_resume=false"
    );
    let event = if is_resume {
        RunEvent::NodeResumed {
            run_id,
            node_id: node_id.to_string(),
            frames: frames.clone(),
            token: resume_token.map(str::to_string),
            at_unix: now_unix(),
        }
    } else {
        RunEvent::NodeStarted {
            run_id,
            node_id: node_id.to_string(),
            frames: frames.clone(),
            at_unix: now_unix(),
        }
    };
    record_from_replica(journal, event, replica).await;
}

/// Ship a firing's pause: on the wait `token`, or inside the run (`None`).
pub async fn ship_node_suspended(
    journal: &dyn JournalClient,
    replica: &str,
    run_id: RunId,
    node_id: &str,
    frames: &weft_core::frames::LoopFrames,
    token: Option<&str>,
) {
    record_from_replica(
        journal,
        RunEvent::NodeSuspended {
            run_id,
            node_id: node_id.to_string(),
            frames: frames.clone(),
            token: token.map(str::to_string),
            at_unix: now_unix(),
        },
        replica,
    )
    .await;
}

/// Ship a firing's terminal row. The closures it implies (every
/// output port it never mentioned) are not on the row: the fold
/// derives them from the program, exactly as the live sweep did.
pub async fn ship_node_completed(
    journal: &dyn JournalClient,
    replica: &str,
    run_id: RunId,
    node_id: &str,
    frames: &weft_core::frames::LoopFrames,
) {
    record_from_replica(
        journal,
        RunEvent::NodeCompleted {
            run_id,
            node_id: node_id.to_string(),
            frames: frames.clone(),
            at_unix: now_unix(),
        },
        replica,
    )
    .await;
}

pub async fn ship_node_failed(
    journal: &dyn JournalClient,
    replica: &str,
    run_id: RunId,
    node_id: &str,
    frames: &weft_core::frames::LoopFrames,
    error: &str,
    gave_up_wait: bool,
    at_unix: u64,
) {
    record_from_replica(
        journal,
        RunEvent::NodeFailed {
            run_id,
            node_id: node_id.to_string(),
            frames: frames.clone(),
            error: error.to_string(),
            gave_up_wait,
            at_unix,
        },
        replica,
    )
    .await;
}

pub async fn ship_node_skipped(
    journal: &dyn JournalClient,
    replica: &str,
    run_id: RunId,
    node_id: &str,
    frames: &weft_core::frames::LoopFrames,
    reason: &weft_core::run::skip::SkipReason,
) {
    record_from_replica(
        journal,
        RunEvent::NodeSkipped {
            run_id,
            node_id: node_id.to_string(),
            frames: frames.clone(),
            reason: reason.clone(),
            at_unix: now_unix(),
        },
        replica,
    )
    .await;
}

/// Ship what one `pulse_downstream` call handed out: one `PortEmitted`
/// row per port, all under the emission's id, each carrying the port's
/// shared value (the row and the pulses point at one allocation). The
/// fold fans each row out over the program.
pub async fn ship_port_emissions(
    journal: &dyn JournalClient,
    replica: &str,
    run_id: RunId,
    emission_id: uuid::Uuid,
    node_id: &str,
    frames: &weft_core::frames::LoopFrames,
    bag: &weft_core::run::OutputBag,
) {
    for (port, value) in bag {
        record_from_replica(
            journal,
            RunEvent::PortEmitted {
                run_id,
                emission_id,
                node_id: node_id.to_string(),
                frames: frames.clone(),
                port: port.clone(),
                value: value.clone(),
                at_unix: now_unix(),
            },
            replica,
        )
        .await;
    }
}

/// Ship a port a running firing closed with its own `close_port`.
#[allow(clippy::too_many_arguments)]
pub async fn ship_port_closed(
    journal: &dyn JournalClient,
    replica: &str,
    run_id: RunId,
    emission_id: uuid::Uuid,
    node_id: &str,
    frames: &weft_core::frames::LoopFrames,
    port: &str,
) {
    let event = RunEvent::PortClosed {
        run_id,
        emission_id,
        node_id: node_id.to_string(),
        frames: frames.clone(),
        port: port.to_string(),
        at_unix: now_unix(),
    };
    record_from_replica(journal, event, replica).await;
}

#[async_trait]
impl ContextHandle for RunnerHandle {
    fn effects(&self) -> Option<Arc<weft_core::retry::Effects>> {
        self.retry.as_ref()?.effects.clone()
    }

    async fn keep_state(&self, initial: Value) -> WeftResult<Value> {
        if self.kept.swap(true, Ordering::SeqCst) {
            return Err(weft_core::context::kept_twice());
        }
        let saved = self.saved.lock().expect("saved state poisoned").take();
        Ok(saved.map_or(initial, |saved| saved.state))
    }

    /// The row goes to the run's record in the firing's own order, so a
    /// pause's save is on record before the firing's suspension row.
    async fn save_state(&self, state: Value, at: weft_core::context::SaveAt) -> WeftResult<()> {
        let pausing = match at {
            weft_core::context::SaveAt::Here => None,
            weft_core::context::SaveAt::Pausing { helper } => Some(helper),
        };
        {
            let mut claims = self.lock_port_claims();
            if claims.done() {
                return Err(self.outlived("saved its state"));
            }
            if pausing.is_some() {
                claims.paused = true;
            }
        }
        // A pausing feed takes no stream end from here on: one the driver
        // routes meanwhile stays on its wire for the resumed feed, instead
        // of going on record without this save to account for it.
        if pausing.is_some() {
            self.feeds.iter().for_each(|feed| feed.pause());
        }
        // What it took goes on record in the same write as the state that
        // accounts for it, read together with where it stands on each
        // stream, so the record never holds one without the other.
        let mut streams = weft_core::generator::GeneratorFeed::saved_of(&self.feeds);
        let taken = (!streams.takes.is_empty()).then(|| RunEvent::PulsesConsumed {
            run_id: self.run_id,
            node_id: self.node_id.clone(),
            frames: self.node_frames.clone(),
            pulse_ids: std::mem::take(&mut streams.takes).iter().map(|id| id.to_string()).collect(),
            at_unix: now_unix(),
        });
        let (positions, counters) = self.standing(pausing.is_some(), streams);
        let saved = RunEvent::NodeStateSaved {
            run_id: self.run_id,
            node_id: self.node_id.clone(),
            frames: self.node_frames.clone(),
            saved: SavedState { state, positions, counters, helper: pausing.flatten() },
            at_unix: now_unix(),
        };
        let rows: Vec<RunEvent> = taken.into_iter().chain(std::iter::once(saved)).collect();
        self.record
            .journal
            .record_events(&rows, Some(&self.worker_replica))
            .await
            .map_err(|e| WeftError::NodeFailed(format!("node '{}' could not save its state: {e:#}", self.place)))
    }

    fn resumed_helper(&self) -> Option<weft_core::run::saved::PausedHelper> {
        self.resumed_helper.lock().expect("resumed helper poisoned").take()
    }

    /// A wait, under the firing's next number. One the record holds under
    /// that number (made before a pause or a crash, or answered in the run
    /// this one was seeded from) is that wait: its ending, or, still open,
    /// a wait on it again. A new one is registered (a `register_signal`
    /// task with `is_resume` and the number, then its
    /// `SuspensionRegistered`), and then pauses the run, or holds in this
    /// call while the run cannot pause ([`Self::hold_or_suspend`]).
    async fn wait(&self, spec: SignalSpec) -> WeftResult<Value> {
        if self.lock_port_claims().done() {
            return Err(self.outlived("waited"));
        }
        // A firing the engine failed while its body ran waits on nothing.
        if let Some(failure) = self.waits.held().failure_of(&self.firing_location()) {
            return Err(WeftError::NodeFailed(failure));
        }
        let n = self.next_wait();
        if let Some(recorded) = self.recorded_waits.iter().find(|recorded| recorded.wait_index == n) {
            weft_core::primitive::check_wait_kind(recorded, &spec, &self.place)?;
            return match &recorded.ended {
                Some(AwaitEnd::Answered { value }) => Ok(value.clone()),
                Some(AwaitEnd::GaveUp { error }) => Err(WeftError::WaitGaveUp(error.clone())),
                Some(AwaitEnd::Skipped) => Err(weft_core::primitive::wait_skipped()),
                None => self.wait_numbered(n, recorded.token.clone()).await,
            };
        }
        let spec = self.noted(spec);
        let reply = enqueue_register_signal_task(
            self.clients.tasks.as_ref(),
            self.run_id,
            &self.node_id,
            &self.node_frames,
            &spec,
            true,
            &self.tenant_id,
            n,
            // A resume registration wakes THIS paused firing; ports are
            // live in the body, nothing to hand over at a fire.
            None,
        )
        .await
        .map_err(|e| WeftError::Suspension(format!("request token: {e}")))?;
        let weft_core::primitive::RegisterSignalResult::Registered { token } = reply else {
            return Err(WeftError::Suspension("a wait was captured instead of registered".into()));
        };
        // The wait is the run's to record: a fold rebuilds the firing's
        // waits from it.
        self.record
            .journal
            .record_event(
                &RunEvent::SuspensionRegistered {
                    run_id: self.run_id,
                    node_id: self.node_id.clone(),
                    frames: self.node_frames.clone(),
                    token: token.clone(),
                    spec,
                    wait_index: n,
                    at_unix: now_unix(),
                },
                Some(&self.worker_replica),
            )
            .await
            .map_err(|e| WeftError::Suspension(format!("record the wait: {e:#}")))?;
        tracing::info!(
            target: "weft_engine::suspend",
            node = %self.node_id,
            run_id = %self.run_id,
            wait = n,
            token = %token,
            "wait registered",
        );
        self.wait_numbered(n, token).await
    }

    fn places(&self) -> &weft_core::context::Places {
        &self.places
    }

    async fn storage_put(
        &self,
        scope: &weft_core::storage::StorageScope,
        identity: Option<&str>,
        data: weft_core::storage::ByteStream,
        mime_type: &str,
        filename: &str,
        keep: Option<weft_core::storage::KeepTtl>,
        declared_size: Option<u64>,
    ) -> WeftResult<Value> {
        self.clients
            .storage
            .put(self.run_id, scope, identity, mime_type, filename, keep, declared_size, data)
            .await
    }

    async fn storage_put_from_url(
        &self,
        scope: &weft_core::storage::StorageScope,
        identity: Option<&str>,
        url: &str,
        mime: Option<&str>,
        filename: Option<&str>,
        keep: Option<weft_core::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        // An identified fetch asks the store first: a source already
        // stored costs no request at all (the server behind `url` may
        // do real work to answer one, a bridge pulling a clip out of
        // WhatsApp, say). The begin's already-stored answer remains the
        // race-safe backstop for two fetches landing at once.
        if let Some(identity) = identity {
            if let Some(meta) = self.clients.storage.find(self.run_id, scope, identity).await? {
                return Ok(weft_core::storage::StoredFile::from(&meta).to_value());
            }
        }
        // Reuse the process-wide pooled client (a fresh Client::new()
        // per fetch rebuilds the connection pool; see http_client).
        let resp = http_client()
            .get(url)
            .send()
            .await
            .map_err(|e| weft_core::retry::failed_call(&e, false, format!("fetch {url}: {e}"), WeftError::NodeFailed))?;
        let resp = fetched(url, resp).await?;
        // The caller's stated type wins over what the server says.
        let mime = match mime {
            Some(mime) => mime.to_string(),
            None => weft_core::storage::normalize_content_type(
                resp.headers().get("content-type").and_then(|v| v.to_str().ok()),
            ),
        };
        // The caller's name wins; then whatever the server calls the
        // file (a media route serving `/media/<id>` still says
        // `voice.ogg` in its Content-Disposition); the URL last.
        let name = filename
            .filter(|f| !f.is_empty())
            .map(String::from)
            .or_else(|| {
                resp.headers()
                    .get(reqwest::header::CONTENT_DISPOSITION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(weft_core::storage::filename_from_disposition)
            })
            .unwrap_or_else(|| weft_core::storage::filename_from_url(url));
        // A sized response body (Content-Length) is declared up front so the
        // whole quota charge happens before the first byte moves.
        let declared_size = resp.content_length();
        // Stream the body straight through (never buffer the whole
        // file), so a multi-gigabyte download stays bounded-memory.
        let stream: weft_core::storage::ByteStream = Box::pin(
            resp.bytes_stream()
                .map_err(|e| weft_core::retry::Lost::fetching("fetch stream", e)),
        );
        self.clients
            .storage
            .put(self.run_id, scope, identity, &mime, &name, keep, declared_size, stream)
            .await
    }

    async fn storage_get(
        &self,
        key: &str,
        range: Option<weft_core::storage::ByteRange>,
    ) -> WeftResult<(weft_core::storage::StoredFileMeta, weft_core::storage::ByteStream)> {
        self.clients.storage.get(self.run_id, key, range).await
    }

    async fn storage_get_url(
        &self,
        url: &str,
        declared_mime: &str,
        declared_filename: &str,
        declared_size: u64,
        range: Option<weft_core::storage::ByteRange>,
    ) -> WeftResult<(weft_core::storage::StoredFileMeta, weft_core::storage::ByteStream)> {
        // Fetch the external URL directly, from the worker. A byte range
        // is passed through as a Range header so a piecewise read never buffers
        // the whole resource; a server that ignores Range answers 200 with the
        // full body, and that body is sliced here (`slice_to_range`).
        let mut req = http_client().get(url);
        if let Some(r) = range {
            let header = match r.end {
                Some(e) if e < r.start => {
                    return Err(WeftError::NodeFailed(format!(
                        "invalid byte range: end {e} precedes start {}",
                        r.start
                    )));
                }
                // Nothing to read, so nothing is asked: the size is the
                // declared one, the only one known without a request.
                Some(e) if e == r.start => {
                    let meta = weft_core::storage::StoredFileMeta {
                        key: String::new(),
                        mime_type: declared_mime.to_string(),
                        size_bytes: declared_size,
                        filename: declared_filename.to_string(),
                        expires_at_unix: None,
                        keep_ttl_secs: None,
                        created_at_unix: 0,
                        // A file at a URL is not in storage: nothing
                        // versions it, and nothing edits it.
                        version: weft_core::storage::FIRST_FILE_VERSION,
                    };
                    return Ok((meta, weft_core::storage::bytes_stream(bytes::Bytes::new())));
                }
                Some(e) => format!("bytes={}-{}", r.start, e - 1),
                None => format!("bytes={}-", r.start),
            };
            req = req.header("range", header);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| weft_core::retry::failed_call(&e, false, format!("fetch {url}: {e}"), WeftError::NodeFailed))?;
        let resp = fetched(url, resp).await?;
        // The response's own Content-Type is authoritative for the bytes; fall
        // back to the marker's declared mime when the server omits one (rather
        // than the generic octet-stream `normalize_content_type` would give).
        let ct = resp.headers().get("content-type").and_then(|v| v.to_str().ok());
        let mime = match ct {
            Some(ct) => weft_core::storage::normalize_content_type(Some(ct)),
            None => declared_mime.to_string(),
        };
        // The size is the whole file's, as a stored file's range read
        // answers, read off the answer (a URL's declared size is often 0):
        // a whole body's Content-Length, or a part's Content-Range total;
        // the declared one only when the server says neither. A part is
        // read from where it starts: a server may answer more than was
        // asked (rounded to its blocks), never a later start.
        let (size, body_starts_at) = match resp.status() {
            reqwest::StatusCode::PARTIAL_CONTENT => {
                let Some((starts_at, total)) =
                    resp.headers().get("content-range").and_then(|v| v.to_str().ok()).and_then(content_range)
                else {
                    return Err(WeftError::NodeFailed(format!(
                        "fetch {url}: a partial answer with no readable Content-Range"
                    )));
                };
                (total.unwrap_or(declared_size), starts_at)
            }
            _ => (resp.content_length().unwrap_or(declared_size), 0),
        };
        let range = match range {
            Some(r) if body_starts_at > r.start => {
                return Err(WeftError::NodeFailed(format!(
                    "fetch {url}: asked for bytes from {}, the server answered from {body_starts_at}",
                    r.start
                )));
            }
            Some(r) => Some(weft_core::storage::ByteRange {
                start: r.start - body_starts_at,
                end: r.end.map(|e| e - body_starts_at),
            }),
            None => None,
        };
        let meta = weft_core::storage::StoredFileMeta {
            key: String::new(),
            mime_type: mime,
            size_bytes: size,
            filename: declared_filename.to_string(),
            expires_at_unix: None,
            keep_ttl_secs: None,
            created_at_unix: 0,
            version: weft_core::storage::FIRST_FILE_VERSION,
        };
        let stream: weft_core::storage::ByteStream = Box::pin(
            resp.bytes_stream()
                .map_err(|e| weft_core::retry::Lost::fetching("fetch stream", e)),
        );
        match range {
            Some(range) => Ok((meta, slice_to_range(stream, range))),
            None => Ok((meta, stream)),
        }
    }

    async fn storage_delete(&self, key: &str) -> WeftResult<()> {
        self.clients.storage.delete(self.run_id, key).await
    }

    async fn storage_list(
        &self,
        scope: &weft_core::storage::StorageScope,
    ) -> WeftResult<Vec<weft_core::storage::StoredFileMeta>> {
        self.clients.storage.list(self.run_id, scope).await
    }

    async fn storage_replace(
        &self,
        key: &str,
        expected_version: Option<u64>,
        data: weft_core::storage::ByteStream,
        declared_size: Option<u64>,
    ) -> WeftResult<weft_core::storage::ReplaceOutcome> {
        self.clients.storage.replace(self.run_id, key, expected_version, declared_size, data).await
    }

    async fn record_file_edit(&self, edit: weft_core::storage::FileEdit) -> WeftResult<()> {
        if !self.settings.recorded() {
            return Ok(());
        }
        record_from_replica(
            self.record.journal.as_ref(),
            RunEvent::FileEdited {
                run_id: self.run_id,
                node_id: self.node_id.clone(),
                frames: self.node_frames.clone(),
                edit,
                at_unix: crate::now_unix(),
            },
            &self.worker_replica,
        )
        .await;
        Ok(())
    }

    async fn storage_keep(
        &self,
        key: &str,
        ttl: weft_core::storage::KeepTtl,
    ) -> WeftResult<()> {
        self.clients.storage.keep(self.run_id, key, ttl).await
    }

    async fn storage_link(
        &self,
        key: &str,
        ttl_secs: Option<u64>,
        reach: weft_core::storage::LinkReach,
    ) -> WeftResult<weft_core::storage::LinkAnswer> {
        self.clients.storage.link(self.run_id, key, ttl_secs, reach).await
    }

    async fn storage_copy(
        &self,
        scope: &weft_core::storage::StorageScope,
        identity: Option<&str>,
        key: &str,
        keep: Option<weft_core::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        self.clients.storage.copy(self.run_id, key, scope, identity, keep).await
    }

    async fn storage_upload_slot(&self, request: &weft_core::storage::slot::UploadSlotRequest) -> WeftResult<String> {
        self.clients.storage.upload_slot(self.run_id, request).await
    }

    async fn storage_claim_uploads(&self, claims: &[(&str, &weft_core::weft_type::WeftType)]) -> WeftResult<Vec<Value>> {
        self.clients.storage.claim_uploads(self.run_id, claims).await
    }

    fn own_infra(
        &self,
        name: &str,
        instance: Option<&weft_core::instance::InstanceId>,
    ) -> WeftResult<weft_core::infra::InfraHandle> {
        // By place (see `place`): the placement provisioned for THIS call
        // of the file, never another call's. A node that exists once per
        // instance reaches the run instance's copy, so a run for no
        // instance has no copy to reach.
        let instance = match (self.per_instance, instance) {
            (None, _) => None,
            (Some(_), Some(instance)) => Some(instance.clone()),
            (Some(_), None) => {
                return Err(WeftError::Config(format!(
                    "'{}' exists once per instance, but this run is for no instance; \
                     start it from an instance's door",
                    self.place
                )))
            }
        };
        Ok(weft_core::infra::InfraHandle::new(self.place.clone(), name, instance))
    }

    fn shared(&self) -> Arc<weft_core::shared::Shared> {
        self.clients.shared.clone()
    }

    async fn endpoint_address(
        &self,
        infra: &weft_core::infra::InfraHandle,
    ) -> WeftResult<weft_core::infra::EndpointAddress> {
        // A handle names a copy the program must still declare: a removed
        // node's infra may still be running, and a handle minted before a
        // node changed sides (shared vs per instance) names a copy it no
        // longer has. Reaching either would act on something the program
        // no longer has, so the node's own place is checked too.
        if !self.declared_infra.declares(infra.place(), infra.instance().is_some()) {
            return Err(WeftError::Config(format!(
                "{infra} is not infra this program declares{}; wire the input to an infra \
                 node's handle output in this program",
                if infra.instance().is_some() { " once per instance" } else { " with one shared copy" },
            )));
        }
        let endpoint = self
            .clients
            .infra
            .endpoint_address(self.run_id, self.run_instance.as_ref(), infra)
            .await
            .map_err(|e| WeftError::Config(format!("infra_node lookup: {e}")))?;
        let address = endpoint.ok_or_else(|| {
            WeftError::Config(format!(
                "{infra} is not available; either the infra isn't running or the endpoint \
                 name is not declared. Check `weft infra status` and the node's \
                 InfraSpec.endpoints list."
            ))
        })?;
        self.wait_until_routable_logging(&address.url, &infra.to_string()).await?;
        self.infra_reached.lock().expect("infra addresses poisoned").push(address.url.clone());
        Ok(address)
    }

    async fn endpoint_call(
        &self,
        base: &str,
        method: weft_core::EndpointMethod,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> WeftResult<serde_json::Value> {
        use weft_core::retry::{failed_call, with_hops};
        let runtime = |message: String| WeftError::Runtime(anyhow::anyhow!(message));
        let url = format!("{}{}", base.trim_end_matches('/'), path);
        let client = http_client();
        let req = match method {
            weft_core::EndpointMethod::Get => client.get(&url),
            weft_core::EndpointMethod::Post => {
                let mut r = client.post(&url);
                if let Some(b) = &body {
                    r = r.json(b);
                }
                r
            }
        };
        let Some(first) = req.try_clone() else {
            return Err(WeftError::Runtime(anyhow::anyhow!(
                "endpoint_call {url}: the request body cannot be retried"
            )));
        };
        let (sent, followed) = with_hops(first.send()).await;
        let resp = match sent {
            Ok(resp) => resp,
            // A CONNECT failure means the address stopped answering
            // between being resolved and being called, which is the
            // same routing gap `ctx.endpoint` waits out and the same
            // way out: wait for it to come back, then ask once more.
            // A handle is resolved once and used across several
            // calls, so the workload restarting mid-run lands here
            // rather than at resolution.
            //
            // Only a connect failure of the service itself. A refusal
            // from it, a timeout, a TLS failure: those are ANSWERS, and
            // they surface immediately. So does a redirect whose next
            // address refused the connection, unless it was a GET: the
            // service got the request, and a POST sent again could do it
            // twice.
            Err(e) if e.is_connect() && (!followed || matches!(method, weft_core::EndpointMethod::Get)) => {
                self.wait_until_routable_logging(base, "the endpoint's service").await?;
                let (sent, followed) = with_hops(req.send()).await;
                sent.map_err(|e| failed_call(&e, followed, format!("endpoint_call {url}: {e}"), runtime))?
            }
            Err(e) => return Err(failed_call(&e, followed, format!("endpoint_call {url}: {e}"), runtime)),
        };
        let status = resp.status();
        if !status.is_success() {
            let headers = resp.headers().clone();
            let body = resp.text().await.unwrap_or_default();
            let message = format!("endpoint_call {url} returned {status}: {body}");
            return Err(weft_core::retry::failed_answer(status, &headers, &body, followed, message, runtime));
        }
        resp.json::<serde_json::Value>()
            .await
            .map_err(|e| failed_call(&e, followed, format!("endpoint_call {url} response not JSON: {e}"), runtime))
    }

    /// Entry-trigger registration. Synchronous: enqueues the
    /// register_signal task and waits for the dispatcher to ack.
    /// Worker keeps executing; the signal stays armed and
    /// persistent until the project is deactivated. Each external
    /// fire spawns a fresh run at the worker's door instead of
    /// resuming this firing.
    /// Distinct from a wait (`state.wait`): no pause-then-resume cycle.
    async fn register_signal(&self, spec: SignalSpec, port_snapshot: Value) -> WeftResult<()> {
        // Entry triggers are one-shot per node per TriggerSetup.
        // The dedup key for this enqueue is `(run, node, frames,
        // is_resume=false, wait_index=0)`; a second call from the
        // same node body would collide and silently drop the
        // second trigger. Catch that loudly here so the offending
        // node fails instead of a trigger going missing.
        let prev = self.entry_register_count.fetch_add(1, Ordering::SeqCst);
        if prev > 0 {
            return Err(WeftError::Config(format!(
                "node '{}' called ctx.register_signal more than once; \
                 entry triggers are one-per-node-per-TriggerSetup",
                self.place
            )));
        }
        let spec = self.noted(spec);
        let reply = enqueue_register_signal_task(
            self.clients.tasks.as_ref(),
            self.run_id,
            &self.node_id,
            &self.node_frames,
            &spec,
            false,
            &self.tenant_id,
            0,
            Some(port_snapshot.clone()),
        )
        .await
        .map_err(|e| WeftError::Suspension(format!("register_signal: {e}")))?;
        let weft_core::primitive::RegisterSignalResult::Captured { node_id } = reply else {
            return Err(WeftError::Suspension("trigger setup armed a listener instead of capturing its parameters".into()));
        };
        // The capture is the run's to record: its setup's ending reads it.
        self.record
            .journal
            .record_event(
                &RunEvent::TriggerCaptured { run_id: self.run_id, node_id, spec, port_snapshot, at_unix: now_unix() },
                Some(&self.worker_replica),
            )
            .await
            .map_err(|e| WeftError::Suspension(format!("register_signal: record the capture: {e:#}")))?;
        tracing::info!(
            target: "weft_engine::register",
            node = %self.node_id,
            run_id = %self.run_id,
            "register_signal: captured"
        );
        Ok(())
    }

    async fn publish_access(
        &self,
        values: std::collections::BTreeMap<String, String>,
    ) -> WeftResult<weft_core::access::Access> {
        let spec = self.published_spec()?;
        let service = spec.service.clone();
        // Keyed and labelled by PLACE (see `name`): a node inside a file
        // included twice publishes one connection per call, each the
        // placement that call brought up, and the connection list names
        // it the way a person writes that call.
        let req = weft_broker_client::protocol::PublishAccessRequest {
            run_id: self.run_id,
            node_id: self.place.clone(),
            service: service.clone(),
            spec,
            values,
            label: Some(self.place.clone()),
            per_instance: self.per_instance.is_some(),
        };
        let resp = self.clients.access_broker.publish_access(&req, self.run_instance.as_ref()).await.map_err(|e| {
            WeftError::NodeFailed(format!("publish the '{service}' connection: {e:#}"))
        })?;
        Ok(weft_core::access::Access::new(
            resp.connection.connection_id,
            service,
            resp.connection.identity,
        ))
    }

    fn keep_secret(&self, value: serde_json::Value) -> WeftResult<weft_core::secret::SecretId> {
        Ok(self.record.journal.keep_secret(value))
    }

    async fn reveal_secret(&self, id: weft_core::secret::SecretId) -> WeftResult<serde_json::Value> {
        self.record.journal.reveal_secret(id).await.map_err(|e| WeftError::NodeFailed(format!("{e:#}")))
    }

    async fn after_node(
        &self,
        call: weft_core::signal::CancelCall,
        access: Option<weft_core::primitive::AccessRef>,
    ) -> WeftResult<()> {
        RunnerHandle::after_node(self, call, access).await
    }

    async fn published_access(&self) -> WeftResult<Option<weft_core::access::Access>> {
        let service = self.published_spec()?.service.clone();
        let req = weft_broker_client::protocol::PublishedAccessRequest {
            run_id: self.run_id,
            // By place, the key `publish_access` wrote under.
            node_id: self.place.clone(),
            service: service.clone(),
            per_instance: self.per_instance.is_some(),
        };
        let resp = self.clients.access_broker.published_access(&req, self.run_instance.as_ref()).await.map_err(|e| {
            WeftError::NodeFailed(format!(
                "look up the '{service}' connection this node published: {e:#}"
            ))
        })?;
        Ok(resp
            .connection()
            .map(|c| weft_core::access::Access::new(c.connection_id, service, c.identity)))
    }

    async fn open_connection(
        &self,
        access: &weft_core::access::Access,
        window: std::time::Duration,
    ) -> WeftResult<weft_core::access::OpenedConnection> {
        self.resolve_and_open(access, window, None).await
    }

    async fn renew_connection(
        &self,
        access: &weft_core::access::Access,
        window: std::time::Duration,
    ) -> WeftResult<weft_core::access::OpenedConnection> {
        let Some(stale) = self.handed.lock().unwrap().get(access.access_id()).cloned() else {
            return Err(WeftError::NodeFailed(weft_core::access::renew_without_open(access.service())));
        };
        self.resolve_and_open(access, window, Some(stale)).await
    }

    async fn log(&self, level: LogLevel, message: String) -> WeftResult<()> {
        let level_str = match level {
            LogLevel::Trace => "trace",
            LogLevel::Debug => "debug",
            LogLevel::Info => "info",
            LogLevel::Warn => "warn",
            LogLevel::Error => "error",
        };
        tracing::info!(
            target: "weft_engine::node",
            run_id = %self.run_id,
            level = level_str,
            "{message}"
        );
        let at_unix_ms = crate::now_unix_ms();
        self.record
            .journal
            .record_event(
                &RunEvent::LogLine {
                    run_id: self.run_id,
                    node_id: self.node_id.clone(),
                    frames: self.node_frames.clone(),
                    level: level_str.to_string(),
                    message,
                    at_unix_ms: Some(at_unix_ms),
                    seq: Some(u64::from(self.next_side_effect_index())),
                    at_unix: at_unix_ms / 1000,
                },
                Some(&self.worker_replica),
            )
            .await
            .map_err(|e| WeftError::Config(format!("log: {e:#}")))
    }

    /// Synchronous through the broker (the tag rows exist on return),
    /// and safe to re-run: the broker's insert keeps an existing
    /// (run, tag) row, so a body run again after a pause or a crash
    /// re-tags onto the same state.
    async fn tag_run(&self, tags: Vec<String>) -> WeftResult<()> {
        // The act goes on the run's record first: the broker's call below
        // names the run, so the record so far (this row with it) is
        // written before the call goes out (`crate::record_first`), and the
        // tag rows it writes never exist without the act they select by.
        // An unrecorded run drops the row and writes its birth instead
        // (`weft_journal::unrecorded`): its run row is what a stop by tag
        // selects it through, and its tag rows go when that row goes.
        self.record
            .journal
            .record_event(
                &RunEvent::RunTagged { run_id: self.run_id, tags: tags.clone(), at_unix: now_unix() },
                Some(&self.worker_replica),
            )
            .await
            .map_err(|e| WeftError::Config(format!("tag_run: record the tag: {e:#}")))?;
        self.clients
            .steering
            .tag_run(self.run_id, tags)
            .await
            .map_err(|e| WeftError::Config(format!("tag_run: {e}")))
    }

    /// Queues the stop through the broker, which anchors the ordering
    /// at this instant. A body run again after a pause asks again for
    /// the same set (anything it already stopped is terminal and skipped).
    /// A stop that reaches this run too never returns: the body waits
    /// for its own cancel, which the dispatcher carries out a moment
    /// later, so nothing after the stop runs. While it waits, a warning
    /// every [`SELF_STOP_BREADCRUMB`] says so, so a stop that never
    /// lands reads as stuck in the logs (`weft stop` ends it).
    async fn stop_tagged(&self, tag: String, stop_self: weft_core::StopSelf) -> WeftResult<()> {
        let stops_self = self
            .clients
            .steering
            .stop_tagged(self.run_id, tag, stop_self)
            .await
            .map_err(|e| WeftError::Config(format!("stop_tagged: {e}")))?;
        if !stops_self {
            return Ok(());
        }
        Err(self.wait_for_own_stop("stop_tagged").await)
    }

    /// Carried as a durable `program_call` task for the dispatcher, keyed
    /// to the call's number in the firing (which a body run again from
    /// its saved counters reaches again) and what it asks of which project
    /// ([`program_call_digest`]), so a retried
    /// enqueue while the task lives is one task; the install names the
    /// call after that key
    /// (`weft_core::program::program_call_id`), so a call issued again
    /// once that task ended finds what the first made. The answer is waited for with no
    /// deadline (an infra start can wait out a drain the person chose),
    /// saying so every [`SELF_STOP_BREADCRUMB`]. A call that stops this
    /// run too never returns: the run waits for its own cancel, which the
    /// dispatcher already issued.
    async fn program_call(
        &self,
        call: weft_core::program::ProgramCall,
        stop_self: weft_core::StopSelf,
        project: Option<uuid::Uuid>,
    ) -> WeftResult<Value> {
        let name = call.name();
        if self.lock_port_claims().done() {
            return Err(self.outlived(&format!("called {name}")));
        }
        let number = self.next_program_call();
        let frames = frames_dedup_key(&self.node_frames)
            .map_err(|e| WeftError::NodeFailed(format!("{name}: frames: {e}")))?;
        // What the call asks is part of its key: a call carried again
        // under its number while its task lives (its answer lost on the
        // way) is the same call and gets its first answer, and a different
        // call that lands on the same number (a body run again after a
        // crash that went another way) is a call of its own, never handed
        // another's answer.
        let digest = program_call_digest(&call, stop_self, project).map_err(|e| WeftError::NodeFailed(format!("{name}: {e}")))?;
        if !call.only_reads() {
            self.held_to_earlier_tries(number, name, digest.clone(), call.names_its_result())?;
        }
        // SYNC: the step's spelling <-> crates/weft-broker/src/handlers.rs (the program call's key check)
        let step = format!("program_call/{}/{}/{frames}/{number}/{digest}", self.run_id, self.node_id);
        let payload = weft_core::program::ProgramCallPayload { by: self.run_id, stop_self, project, call };
        let id = self
            .clients
            .tasks
            .enqueue_dedup(task_store::NewTask {
                kind: TaskKind::ProgramCall,
                project_id: Some(self.project_id),
                dedup_key: Some(step),
                run_id: Some(self.run_id),
                tenant_id: self.tenant_id.clone(),
                payload: serde_json::to_value(&payload)
                    .map_err(|e| WeftError::NodeFailed(format!("{name}: {e}")))?,
            })
            .await
            .map_err(|e| WeftError::NodeFailed(format!("{name}: {e:#}")))?
            .id();
        let cancelled = self.cancellation.cancelled_err();
        tokio::pin!(cancelled);
        loop {
            let outcome = tokio::select! {
                err = &mut cancelled => return Err(err),
                outcome = self.clients.tasks.wait_for_terminal(id, TASK_WAIT_TIMEOUT) => outcome
                    .map_err(|e| WeftError::NodeFailed(format!("{name}: {e:#}")))?,
            };
            match outcome.status {
                task_store::TaskStatus::Complete => {
                    let answer: weft_core::program::ProgramCallOutcome = serde_json::from_value(
                        outcome.result.unwrap_or(Value::Null),
                    )
                    .map_err(|e| WeftError::NodeFailed(format!("{name}: unreadable answer: {e}")))?;
                    if answer.stops_asker {
                        return Err(self.wait_for_own_stop(name).await);
                    }
                    return Ok(answer.value);
                }
                task_store::TaskStatus::Failed => {
                    return Err(WeftError::NodeFailed(format!(
                        "{name}: {}",
                        outcome.error.unwrap_or_else(|| "the call failed".into())
                    )))
                }
                task_store::TaskStatus::Pending | task_store::TaskStatus::Claimed => tracing::info!(
                    target: "weft_engine::context",
                    run_id = %self.run_id,
                    node = %self.node_id,
                    call = name,
                    "still waiting for the program call's answer"
                ),
            }
        }
    }

    async fn mint_instance_token(
        &self,
        instance: &weft_core::instance::InstanceId,
        expires_in_secs: u64,
        displays: bool,
        project: Option<uuid::Uuid>,
    ) -> WeftResult<weft_core::program::MintedInstanceToken> {
        if self.lock_port_claims().done() {
            return Err(self.outlived("minted an instance token"));
        }
        let number = self.next_program_call();
        let frames = frames_dedup_key(&self.node_frames)
            .map_err(|e| WeftError::NodeFailed(format!("mint an instance token: frames: {e}")))?;
        self.held_to_earlier_tries(
            number,
            "mint an instance token",
            format!("{instance:?}/{expires_in_secs}/{displays}/{project:?}"),
            false,
        )?;
        let id = uuid::Uuid::new_v5(&MINTED_TOKEN_NAMESPACE, format!("{}/{}/{frames}/{number}", self.run_id, self.node_id).as_bytes());
        self.clients
            .access_broker
            .mint_instance_token(&weft_broker_client::protocol::ProgramMintInstanceTokenRequest {
                id,
                run_id: self.run_id,
                project,
                instance: instance.clone(),
                expires_in_secs,
                displays,
                name: Some(format!("minted by {}", self.place)),
            })
            .await
            .map_err(|e| WeftError::NodeFailed(format!("mint an instance token: {e:#}")))
    }

    fn cancellation(&self) -> Arc<CancellationFlag> {
        self.cancellation.clone()
    }

    fn declared_output_ports(&self) -> &HashMap<String, WeftType> {
        &self.declared_outputs
    }

    fn declared_input_ports(&self) -> &HashMap<String, WeftType> {
        &self.declared_inputs
    }

    fn wired_output_ports(&self) -> &std::collections::HashSet<String> {
        &self.wired_outputs
    }

    fn leave_buses(&self, end: weft_core::bus::StreamEnd) {
        self.buses.leave(&self.firing_location(), end, |id| self.bus_coordinator.bus(id));
    }

    /// Fire downstream. Each output port the node mentions in
    /// `output` becomes a pulse on its outgoing edges; mentioned-but-
    /// already-emitted ports error loud (one-emission-per-port rule;
    /// `Generator[T]` ports accept repeats, each emission one item).
    /// Calling `pulse_downstream` multiple times with DISJOINT ports
    /// is fine (release early then finalize); calling it twice with
    /// OVERLAPPING non-generator ports is a node-author bug.
    /// [`weft_core::context::Delivery::Taken`] parks this body until
    /// every pulse the call created has been absorbed (the consumer
    /// dispatched / the item pulled), failing loudly when that can never
    /// happen.
    async fn pulse_downstream(&self, output: NodeOutput, delivery: weft_core::context::Delivery) -> WeftResult<()> {
        let ports: Vec<String> = output.outputs.keys().cloned().collect();
        self.check_declared_outputs(&ports)?;

        // Runtime output-type check, classification FIRST with no
        // claims, no journaling, no sends: an error below must leave
        // the call a clean no-op (a partial mention would refuse a
        // later legitimate re-attempt as "touched twice"). Each value
        // must be one its port's DECLARED type accepts (the type
        // already reflects any narrowing the author applied in the
        // node header), and a value that is not FAILS the call: what
        // this firing sent before stays sent, this call sends nothing,
        // and the node's code either catches the error or fails with
        // it, which closes every port it never mentioned. The port is
        // deliberately left OPEN by the failed call, for two reasons.
        // Recovery: a node that catches this can try the port again
        // with something else, and a port closed underneath it could
        // not be retried. And closing it quietly instead used to read
        // downstream as "nothing came", a node marked completed, and a
        // caller with no answer and no error naming the cause. The
        // close happens when the node finishes, not here.
        //
        // A GENERATOR port (asked via `as_generator`, so a nominal
        // alias behaves identically) checks each emission against the
        // ELEMENT type.
        let mut kept = NodeOutput::new();
        for (port, value) in output.outputs {
            // A wire carries values, never bytes: a value over the cap
            // fails the call outright, naming where the bytes belong.
            weft_core::storage::check_wire_value(&self.place, &port, &value)
                .map_err(WeftError::NodeFailed)?;
            let (declared, what) = match self.declared_outputs.get(&port) {
                Some(declared) => match declared.as_generator() {
                    Some(element) => (element, "yielded a value on stream port"),
                    None => (declared, "emitted a value on port"),
                },
                None => {
                    kept.outputs.insert(port, value);
                    continue;
                }
            };
            // An open record drops the keys it does not declare here, so
            // what flows on carries only what the port says it holds.
            let value = declared.conform_value(value).map_err(|why| {
                WeftError::NodeFailed(format!(
                    "node '{}' {what} '{port}' that its declared type '{declared}' does not \
                     accept: {why}",
                    self.place,
                ))
            })?;
            kept.outputs.insert(port, value);
        }

        // The call is now known to proceed: claim every touched port
        // (the one-emission-per-port rule) and send.
        let weft_core::context::Delivery::Taken { pausable } = delivery else {
            if !kept.outputs.is_empty() {
                self.claim_and_send(EmitKind::Values(kept), None)?;
            }
            return Ok(());
        };
        // Delivery-waiting emission that keeps no ports: NOTHING was
        // emitted (an empty output). The caller's contract is "block
        // until this was taken"; reporting success over a handoff that
        // never happened would be a silent no-op, so fail loud instead.
        if kept.outputs.is_empty() {
            return Err(WeftError::NodeFailed(format!(
                "node '{}' called yield_downstream but nothing was emitted (the output \
                 was empty); there is nothing whose delivery could be awaited",
                self.place
            )));
        }
        let gate = DeliveryGate::new();
        // An ordinary port sent before a pause carries nothing again, and
        // its delivery is that earlier emission's, behind the body.
        if !self.claim_and_send(EmitKind::Values(kept), Some(gate.clone()))? {
            return Ok(());
        }
        let liveness = Arc::downgrade(&self.waits) as std::sync::Weak<dyn WaitLiveness>;
        let delivered = gate.wait_delivered(&liveness, self.firing_location(), pausable).await;
        if !matches!(delivered, Err(WeftError::Suspended { .. })) {
            self.lock_port_claims().yield_in_flight = None;
        }
        delivered
    }

    fn set_max_buffered_items(&self, port: &str, items: usize) -> WeftResult<()> {
        if !self.is_generator_output(port) {
            return Err(WeftError::NodeFailed(format!(
                "node '{}' called set_max_buffered_items on '{port}', which is not a \
                 Generator output it declares",
                self.place
            )));
        }
        if items == 0 {
            return Err(WeftError::NodeFailed(format!(
                "node '{}': set_max_buffered_items(0) on '{port}'; a cap of 0 could never \
                 accept even the first item",
                self.place
            )));
        }
        // Clone-on-write into a fresh Arc: emissions snapshot the Arc
        // (cheap), so the map is never mutated behind a snapshot.
        let mut caps = self
            .stream_caps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut next = (**caps).clone();
        next.insert(port.to_string(), items);
        *caps = Arc::new(next);
        Ok(())
    }

    /// Close a single output port mid-firing. Goes through the same
    /// one-emission-per-port gate as `pulse_downstream`, then ships an
    /// `EmitKind::Close` so the loop driver emits a closure pulse on
    /// every outgoing edge of that port at this firing's frame stack, the
    /// same shape the termination-time sweep would produce. On a
    /// `Generator[T]` port this is the EARLY end-of-stream verb: legal
    /// after any number of yields, once.
    async fn close_port(&self, port: &str) -> WeftResult<()> {
        let port = port.to_string();
        self.check_declared_outputs(std::slice::from_ref(&port))?;
        self.claim_and_send(EmitKind::Close { port }, None).map(|_| ())
    }

    /// The firing's bus on `port`: the one it created there before a
    /// pause, open still or opened again, else a new one.
    fn create_bus(&self, port: &str, opts: BusOptions) -> WeftResult<(BusHandle, Value)> {
        if self.lock_port_claims().done() {
            return Err(self.outlived(&format!("created a bus on '{port}'")));
        }
        let sent_before = self.lock_port_claims().sent_before_pause.contains_key(port);
        let handle = self
            .bus_coordinator
            .bus_on(opts, self.firing_location(), port, self.buses.clone(), sent_before)
            .map_err(|e| WeftError::Input(format!("ctx.create_bus on node '{}': {e}", self.place)))?;
        let marker = handle.marker();
        Ok((handle, marker))
    }

    fn bus(&self, marker: &Value) -> WeftResult<BusHandle> {
        self.bus_coordinator
            .lookup_bus(marker, self.firing_location(), self.buses.clone())
            .map_err(|e| {
                WeftError::Input(format!(
                    "ctx.bus on node '{}': {e}",
                    self.place
                ))
            })
    }

    fn wake_payload(&self) -> Option<&Value> {
        self.wake_payload.as_ref()
    }

    fn caller_connection(&self) -> Option<Arc<dyn weft_core::caller::CallerConnection>> {
        self.caller_connection.clone()
    }

    fn waits_here(&self) -> Option<(std::sync::Weak<dyn WaitLiveness>, FiringLocation)> {
        Some((Arc::downgrade(&self.waits) as std::sync::Weak<dyn WaitLiveness>, self.firing_location()))
    }
}

async fn enqueue_register_signal_task(
    tasks: &dyn TaskStoreClient,
    run_id: RunId,
    node_id: &str,
    frames: &weft_core::frames::LoopFrames,
    spec: &SignalSpec,
    is_resume: bool,
    tenant_id: &str,
    wait_index: u32,
    port_snapshot: Option<Value>,
) -> anyhow::Result<weft_core::primitive::RegisterSignalResult> {
    // Task-level dedup so retries (network blip, supervisor
    // reconnect) converge on the same token. `is_resume` is in the
    // key because the same (run, node, frames, wait number) tuple can
    // be reused across a resume + an entry-trigger registration on
    // the same node body (e.g. a node that awaits its own webhook).
    // Separate from the journal-level dedup the dispatcher's
    // executor uses for SuspensionRegistered: that one omits
    // `is_resume` because only resume registrations journal a
    // SuspensionRegistered event.
    let frames_key = frames_dedup_key(frames)?;
    let dedup_key = format!(
        "{}/{}/{}/{}/{}",
        run_id, node_id, frames_key, is_resume, wait_index,
    );
    let payload = serde_json::to_value(weft_task_wire::RegisterSignalPayload {
        run_id,
        node_id: node_id.to_string(),
        frames: frames.clone(),
        spec: spec.clone(),
        is_resume,
        wait_index,
        port_snapshot,
        // Stamped here, where the node asked: a relative wait counts
        // from this moment, not from whenever the listener hears of it.
        asked_at_unix_ms: crate::now_unix_ms() as i64,
    })?;
    let id = tasks
        .enqueue_dedup(task_store::NewTask {
            kind: TaskKind::RegisterSignal,
            project_id: None,
            dedup_key: Some(dedup_key),
            run_id: Some(run_id),
            tenant_id: tenant_id.to_string(),
            payload,
        })
        .await?
        .id();
    // A held wait can answer before its time is up (a broker copy that
    // starts stopping answers "not done yet" at once): asked again, on a
    // running copy, for what is left of the one budget.
    let until = tokio::time::Instant::now() + TASK_WAIT_TIMEOUT;
    loop {
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        let outcome = tasks.wait_for_terminal(id, left).await?;
        match outcome.status {
            task_store::TaskStatus::Complete => {
                let result = outcome
                    .result
                    .ok_or_else(|| anyhow::anyhow!("register_signal returned no result"))?;
                return Ok(serde_json::from_value(result)?);
            }
            task_store::TaskStatus::Failed => {
                anyhow::bail!("{}", outcome.error.unwrap_or_else(|| "register_signal failed".into()))
            }
            other if tokio::time::Instant::now() >= until => anyhow::bail!("register_signal status: {other:?}"),
            _ => {}
        }
    }
}

/// Gap between connection attempts while waiting for an endpoint's
/// address to start answering.
const ENDPOINT_ROUTABLE_RETRY: std::time::Duration = std::time::Duration::from_millis(250);
/// How often a wait that is still going says so. Long enough not to
/// fill the log, short enough that a stuck endpoint is visible in the
/// node's own output rather than guessed at.
const ENDPOINT_WAITING_BREADCRUMB: std::time::Duration = std::time::Duration::from_secs(15);

/// Hold an endpoint's address back until something is actually
/// answering on it, then hand it over.
///
/// A workload is marked ready BEFORE the install writes the routing
/// rules that make its address answer, so anything that dials the
/// instant weft reports the infra running lands in that gap and gets
/// its connection refused. Waiting where a node RESOLVES an address
/// means the guarantee holds for whatever it speaks next: HTTP, a
/// database protocol, a raw socket. A node author never sees this,
/// which is the point.
///
/// Only the reachability of the address is waited on, by opening a TCP
/// connection and dropping it: nothing is sent, so this says nothing
/// about the service being READY, which is what its own readiness
/// probe is for. A UDP endpoint is handed over unchecked, having
/// nothing to connect to; an address that is not a URL with a host
/// and a port is refused.
///
/// NO deadline. An address is handed out as soon as the infra is
/// APPLIED, which is before the container has finished booting, so
/// what this waits on is the user's own workload starting: an image
/// pull, a database initialising its files. Putting a bound on that
/// would fail somebody's node for having a slow first boot. The wait
/// says where it has got to every so often, and ends the moment the
/// run is cancelled, which is what `weft stop` and Ctrl+C do.
async fn wait_until_routable(
    url: &str,
    name: &str,
    clock: &dyn weft_process::clock::Clock,
    cancel: &CancellationFlag,
    say: &(dyn Fn(String) + Send + Sync),
) -> WeftResult<()> {
    let Some(address) = weft_core::context::endpoint_socket_address(url)? else {
        return Ok(());
    };
    wait_until_answering(&address, clock, cancel, name, say, |address| async move {
        // A blackholed address (SYNs dropped rather than refused)
        // would otherwise sit in one connect for the kernel's whole
        // retry schedule.
        match tokio::time::timeout(
            ENDPOINT_ROUTABLE_RETRY * 4,
            tokio::net::TcpStream::connect(address),
        )
        .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("the address accepted no connection in time".to_string()),
        }
    })
    .await
    .map_err(|last| {
        // The only way out of this wait is cancellation, and the
        // engine already has one word for that. Reporting it as a
        // runtime failure would make a stopped run look like a broken
        // one.
        tracing::info!(
            target: "weft_engine::endpoint",
            endpoint = %name,
            address = %address,
            last_error = %last,
            "gave up waiting for this node's own service: the run was cancelled"
        );
        WeftError::Cancelled
    })
}

/// Try `dial` until it succeeds or the run is cancelled,
/// resting on the clock in between and saying where it has got to
/// every so often.
///
/// The dialling is a parameter so the waiting can be tested for what
/// it promises (it returns the instant the address answers, it keeps
/// going for as long as the workload takes, it ends on cancellation)
/// without opening a socket, which would put the test back at the
/// mercy of whether the host refuses a dead port or silently drops
/// it.
async fn wait_until_answering<F, Fut>(
    address: &str,
    clock: &dyn weft_process::clock::Clock,
    cancel: &CancellationFlag,
    name: &str,
    say: &(dyn Fn(String) + Send + Sync),
    dial: F,
) -> Result<(), String>
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    let started = clock.now();
    let mut said = started;
    let mut last;
    loop {
        match dial(address.to_string()).await {
            Ok(()) => return Ok(()),
            Err(e) => last = e,
        }
        if cancel.is_cancelled() {
            return Err(last);
        }
        // Waiting silently for a workload that never comes up is the
        // shape that leaves someone staring at a stalled run with
        // nothing to go on. Said on the NODE's own output, which is
        // where they are already looking, not only in a process log they
        // would have to know to go and find.
        if clock.now().duration_since(said) >= ENDPOINT_WAITING_BREADCRUMB {
            said = clock.now();
            let waited = clock.now().duration_since(started).as_secs();
            say(format!(
                "waiting for {name} at {address} to start answering ({waited}s so far; last \
                 attempt: {last}). It answers once the workload has finished starting. \
                 `weft stop` ends the run."
            ));
        }
        clock.sleep(ENDPOINT_ROUTABLE_RETRY).await;
    }
}

/// Process-wide `reqwest::Client` for the engine's outbound HTTP
/// (endpoint calls + storage put_from_url fetches). One per worker
/// process so the connection pool stays warm across calls inside a
/// loop body (the anti-pattern is `Client::new()` per request: every
/// call rebuilds the pool).
fn http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        weft_core::net::http_client()
            .build()
            .expect("an HTTP client with no custom settings always builds")
    })
}

/// Where a partial answer's body starts in the whole resource, and the
/// whole resource's size when the server knows it, read off its
/// `Content-Range` (`bytes 6-11/40`, `bytes 6-11/*`).
fn content_range(header: &str) -> Option<(u64, Option<u64>)> {
    let (unit, rest) = header.trim().split_once(' ')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (span, total) = rest.split_once('/')?;
    let (start, _) = span.split_once('-')?;
    let total = match total.trim() {
        "*" => None,
        total => Some(total.parse().ok()?),
    };
    Some((start.trim().parse().ok()?, total))
}

/// Only `range` out of a stream of the resource from its first byte, for a
/// server that ignored the Range header or answered more than was asked
/// (the range is then counted from where the answer starts). Chunks before
/// the range are dropped, the edge chunks trimmed, and the stream ends at
/// the range's end without downloading the rest.
fn slice_to_range(
    stream: weft_core::storage::ByteStream,
    range: weft_core::storage::ByteRange,
) -> weft_core::storage::ByteStream {
    let end = range.end.unwrap_or(u64::MAX);
    let sliced = futures::StreamExt::scan(stream, 0u64, move |at, chunk| {
        std::future::ready(match chunk {
            Err(e) => Some(Err(e)),
            Ok(_) if *at >= end => None,
            Ok(chunk) => {
                let chunk_start = *at;
                *at += chunk.len() as u64;
                let len = chunk.len() as u64;
                let from = range.start.saturating_sub(chunk_start).min(len);
                let to = end.saturating_sub(chunk_start).min(len).max(from);
                Some(Ok(chunk.slice(from as usize..to as usize)))
            }
        })
    });
    Box::pin(sliced.try_filter(|chunk| std::future::ready(!chunk.is_empty())))
}

#[cfg(test)]
mod type_check_tests {
    use serde_json::Value;
    use weft_core::storage::StoredFile;
    use weft_core::weft_type::{FileKind, WeftType};

    fn image_value() -> serde_json::Value {
        StoredFile {
            key: "run/c/img".into(),
            mime_type: "image/png".into(),
            size_bytes: 10,
            filename: "x.png".into(),
            version: weft_core::storage::FIRST_FILE_VERSION,
            link_secs: None,
        }
        .to_value()
    }

    fn video_value() -> serde_json::Value {
        StoredFile {
            key: "run/c/vid".into(),
            mime_type: "video/mp4".into(),
            size_bytes: 10,
            filename: "x.mp4".into(),
            version: weft_core::storage::FIRST_FILE_VERSION,
            link_secs: None,
        }
        .to_value()
    }

    fn accepts(declared: &WeftType, value: Value) -> bool {
        declared.conform_value(value).is_ok()
    }

    #[test]
    fn declared_file_accepts_any_stored_file() {
        let file = WeftType::file();
        assert!(accepts(&file, image_value()));
        assert!(accepts(&file, video_value()));
    }

    #[test]
    fn narrowed_image_accepts_image_rejects_video() {
        // The File port narrowed to Image: an image flows, a video does not.
        let image = WeftType::primitive(weft_core::weft_type::WeftPrimitive::Image);
        assert!(accepts(&image, image_value()));
        assert!(!accepts(&image, video_value()), "a video on an Image port is refused");
    }

    #[test]
    fn primitive_mismatch_is_rejected() {
        let number = WeftType::primitive(weft_core::weft_type::WeftPrimitive::Number);
        assert!(accepts(&number, serde_json::json!(42)));
        assert!(!accepts(&number, serde_json::json!("not a number")));
    }

    #[test]
    fn unresolved_declared_accepts_anything() {
        // A TypeVar port has no concrete contract yet, so the gate must
        // not reject (is_compatible short-circuits on unresolved).
        assert!(accepts(&WeftType::type_var("T"), video_value()));
        assert!(accepts(&WeftType::type_var("T"), serde_json::json!("anything")));
    }

    /// A narrowed output holds the value to the declared shape: a
    /// missing field fails naming it, an open record's extra key is
    /// dropped on the way out.
    #[test]
    fn a_declared_record_names_the_missing_field_and_an_open_one_drops_extras() {
        let verdict = WeftType::parse("{ label: String, score: Number }").expect("type");
        let why = verdict.conform_value(serde_json::json!({ "label": "ok" })).unwrap_err();
        assert!(why.contains("missing required field 'score'"), "{why}");
        let open = WeftType::parse("{ label: String, .. }").expect("type");
        assert_eq!(
            open.conform_value(serde_json::json!({ "label": "ok", "extra": 1 })),
            Ok(serde_json::json!({ "label": "ok" })),
        );
    }

    // Touch FileKind so the import is used even if the helpers change.
    #[test]
    fn image_value_infers_as_image_marker() {
        assert_eq!(FileKind::from_mime("image/png"), FileKind::Image);
    }
}

#[cfg(test)]
mod runner_tests {
    use super::*;
    use super::test_journal::{test_clients, test_record, CaptureJournal};
    use weft_core::context::ContextHandle;

    /// A handle for `node-x` carrying on from `resume`. The no-op clients
    /// let the trait objects exist without any IO.
    fn handle_with(resume: FiringResume) -> RunnerHandle {
        let clients = test_clients(FakeAccessBroker::new());
        RunnerHandle::new(
            uuid::Uuid::nil(),
            uuid::Uuid::nil(),
            "node-x".into(),
            "node-x".into(),
            "TestNode".into(),
            weft_core::frames::LoopFrames::default(),
            clients,
            test_record(Arc::new(CaptureJournal::default())),
            None,
            "instance-1".into(),
            "tenant-1".into(),
            std::sync::Arc::new(CancellationFlag::new()),
            crate::wait_tracker::WaitTracker::new(),
            BusCoordinator::new(crate::wait_tracker::WaitTracker::new()),
            Default::default(),
            Default::default(),
            std::collections::HashSet::new(),
        )
        .with_resume(resume)
    }

    fn fresh() -> RunnerHandle {
        handle_with(FiringResume::default())
    }

    /// The infra endpoint got the POST and redirected it to an address that
    /// refuses the connection: the request arrived, so it is not sent again.
    #[tokio::test]
    async fn a_redirected_post_whose_next_address_refuses_is_sent_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for moved in [302, 303, 307] {
            // Held and not listening: every connection to it is refused.
            let held = tokio::net::TcpSocket::new_v4().unwrap();
            held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let to = held.local_addr().unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let posts = Arc::new(std::sync::atomic::AtomicU32::new(0));
            let seen = posts.clone();
            tokio::spawn(async move {
                loop {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut asked = [0u8; 8192];
                    let read = sock.read(&mut asked).await.unwrap_or(0);
                    if asked[..read].starts_with(b"POST") {
                        seen.fetch_add(1, Ordering::SeqCst);
                    }
                    let answer = format!("HTTP/1.1 {moved} X\r\nlocation: http://{to}/next\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                    let _ = sock.write_all(answer.as_bytes()).await;
                }
            });
            fresh().endpoint_call(&base, weft_core::EndpointMethod::Post, "/order", None).await.expect_err("nobody answers");
            assert_eq!(posts.load(Ordering::SeqCst), 1, "{moved}");
        }
    }

    /// A GET is harmless to send again, so one whose redirect led to an
    /// address that refused the connection waits and asks once more.
    #[tokio::test]
    async fn a_redirected_get_whose_next_address_refuses_is_sent_again() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let held = tokio::net::TcpSocket::new_v4().unwrap();
        held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let to = held.local_addr().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut gets = 0;
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut asked = [0u8; 8192];
                let read = sock.read(&mut asked).await.unwrap_or(0);
                if !asked[..read].starts_with(b"GET") {
                    continue;
                }
                gets += 1;
                let answer = if gets == 1 {
                    format!("HTTP/1.1 302 X\r\nlocation: http://{to}/next\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                } else {
                    "HTTP/1.1 200 X\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}".to_string()
                };
                let _ = sock.write_all(answer.as_bytes()).await;
            }
        });
        let answer = fresh().endpoint_call(&base, weft_core::EndpointMethod::Get, "/status", None).await;
        assert_eq!(answer.expect("asked again"), serde_json::json!({}));
    }

    /// Two calls that ask the same thing of two projects, or that differ in
    /// whether they may stop their own run, are two calls. A plain call's
    /// digest is that of the call alone, as it was before those counted.
    #[test]
    fn a_program_call_is_keyed_by_its_project_and_whether_it_stops_itself() {
        use weft_core::program::{infra::InfraCall, ProgramCall};
        use weft_core::StopSelf::{Include, Keep};
        let call = ProgramCall::Infra(InfraCall::Look);
        let digest = |stop_self, project: Option<u128>| program_call_digest(&call, stop_self, project.map(uuid::Uuid::from_u128)).unwrap();
        let all = [digest(Keep, None), digest(Include, None), digest(Keep, Some(1)), digest(Keep, Some(2)), digest(Include, Some(1))];
        assert_eq!(all.iter().collect::<std::collections::HashSet<_>>().len(), all.len(), "{all:?}");
        let alone = uuid::Uuid::new_v5(&PROGRAM_CALL_CONTENT_NAMESPACE, &serde_json::to_vec(&call).unwrap());
        assert_eq!(all[0], alone.simple().to_string());
    }

    /// A signal an instance's run registers carries the hosts the author
    /// wrote on the node, and the infra the firing was handed, each branch
    /// of a wait on two its own; never one an instance's value could have
    /// set, and nothing where no connection signs in.
    #[test]
    fn an_instances_signal_says_which_hosts_the_author_wrote() {
        let program: weft_core::ProjectDefinition = serde_json::from_value(serde_json::json!({
            "id": uuid::Uuid::nil(), "edges": [], "groups": [],
            "nodes": [{
                "id": "node-x", "nodeType": "TestNode", "label": null, "config": {}, "position": { "x": 0.0, "y": 0.0 },
                "inputs": [], "outputs": [],
                "portLiterals": {
                    "feed": "http://10.0.0.5:8080/feed",
                    "theirs": weft_core::instance::instance_filled_literal(None),
                }
            }]
        }))
        .unwrap();
        let handle = fresh().with_program(Some(Arc::new(program)));
        handle.infra_reached.lock().unwrap().push("http://10.10.0.7:3000".into());
        let poll = |url: &str| {
            let mut spec = weft_core::signal::to_spec(weft_core::signal::PollEndpoint { url: url.into(), interval_secs: 60, ..Default::default() });
            spec.access = Some(weft_core::primitive::AccessRef { id: "a1".into(), service: "feeds".into(), required_values: vec![] });
            spec
        };
        let hosts = |spec: &SignalSpec| spec.written_hosts.iter().map(ToString::to_string).collect::<Vec<_>>();
        for (url, noted) in [
            ("http://10.0.0.5:8080/feed?since=1", vec!["10.0.0.5:8080"]),
            ("http://10.10.0.7:3000/events", vec!["10.10.0.7:3000"]),
            ("http://10.0.0.9:8080/feed", vec![]),
        ] {
            assert_eq!(hosts(&handle.noted(poll(url))), noted, "{url}");
            assert!(hosts(&fresh().noted(poll(url))).is_empty(), "the owner's run notes none");
        }
        let plain = SignalSpec { access: None, ..poll("http://10.0.0.5:8080/feed") };
        assert!(hosts(&handle.noted(plain)).is_empty());
        let config = serde_json::json!({ "branches": [poll("http://10.0.0.5:8080/feed"), poll("http://10.0.0.9/feed")] });
        let both = handle.noted(SignalSpec::of_kind(weft_core::signal::first_of::TAG, config));
        let first = weft_core::signal::FirstOf::read(&both).unwrap();
        assert_eq!(first.branches.iter().map(hosts).collect::<Vec<_>>(), [vec!["10.0.0.5:8080".to_string()], vec![]]);
    }

    /// A recorded wait #`n` on a timer, ended as `ended`.
    fn recorded(n: u32, ended: Option<AwaitEnd>) -> RecordedWait {
        RecordedWait { wait_index: n, token: format!("tok-{n}"), kind: "timer".into(), ended }
    }

    fn answered(n: u32, value: serde_json::Value) -> RecordedWait {
        recorded(n, Some(AwaitEnd::Answered { value }))
    }

    #[derive(Default, serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Step {
        id: Option<serde_json::Value>,
        answer: Option<serde_json::Value>,
    }

    /// The saved states a capture journal holds, in order.
    fn saves(journal: &CaptureJournal) -> Vec<SavedState> {
        journal
            .events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                RunEvent::NodeStateSaved { saved, .. } => Some(saved.clone()),
                _ => None,
            })
            .collect()
    }

    /// A `once` whose save does not land fails before the body can act on
    /// its result.
    #[tokio::test]
    async fn a_once_refuses_to_return_an_unsaved_result() {
        let journal = Arc::new(CaptureJournal::default());
        *journal.fail_count.lock().unwrap() = 1;
        let mut handle = fresh();
        handle.record = test_record(journal.clone());
        let ctx = ctx_over(handle);
        let mut reached_followup = false;
        let result: WeftResult<()> = async {
            let mut state = ctx.keep(Step::default()).await?;
            state.once(|s| &mut s.id, async |_| { Ok(serde_json::json!("saved-id")) }).await?;
            reached_followup = true;
            Ok(())
        }
        .await;
        assert!(!reached_followup, "a caller must not act on an unsaved result");
        let error = result.unwrap_err().to_string();
        assert!(error.contains("could not save its state"), "{error}");
        assert!(error.contains("simulated journal failure"), "{error}");
    }

    /// A `once` puts its result in the state and saves it, with the
    /// counters as they stand.
    #[tokio::test]
    async fn a_once_saves_its_result() {
        let journal = Arc::new(CaptureJournal::default());
        let mut handle = fresh();
        handle.record = test_record(journal.clone());
        let ctx = ctx_over(handle);
        let mut state = ctx.keep(Step::default()).await.unwrap();
        let id = state.once(|s| &mut s.id, async |_| { Ok(serde_json::json!("saved-id")) }).await.unwrap();
        assert_eq!(id, serde_json::json!("saved-id"));
        let again = state.once(|s| &mut s.id, async |_| { panic!("a filled field runs nothing") }).await.unwrap();
        assert_eq!(again, id);
        assert_eq!(
            saves(&journal),
            vec![SavedState { state: serde_json::json!({"id": "saved-id", "answer": null}), positions: Default::default(), counters: Counters::default(), helper: None }]
        );
    }

    /// `keep` hands back what the firing saved before, its counters with
    /// it, and refuses a second call.
    #[tokio::test]
    async fn keep_hands_back_the_saved_state_once() {
        let saved = SavedState {
            state: serde_json::json!({"id": "earlier", "answer": null}),
            positions: Default::default(),
            counters: Counters { waits: 3, program_calls: 2 },
            helper: None,
        };
        let ctx = ctx_over(handle_with(FiringResume { saved: Some(saved), ..Default::default() }));
        let state = ctx.keep(Step::default()).await.unwrap();
        assert_eq!(state.id, Some(serde_json::json!("earlier")));
        assert_eq!(ctx.keep(Step::default()).await.err().map(|e| e.to_string()), Some(weft_core::context::kept_twice().to_string()));
    }

    /// A wait under a number the record holds is that wait: its answer,
    /// or the way it was given up, comes back at once, and one of another
    /// kind there is a body that lost its place.
    #[tokio::test]
    async fn a_wait_under_a_recorded_number_is_that_wait() {
        let given_up = recorded(1, Some(AwaitEnd::GaveUp { error: "node 'node-x' gave up its wait: quiet".into() }));
        let handle = handle_with(FiringResume { waits: vec![answered(0, serde_json::json!("yes")), given_up], ..Default::default() });
        assert_eq!(handle.wait(timer()).await.expect("answered"), serde_json::json!("yes"));
        let err = handle.wait(timer()).await.expect_err("given up");
        assert!(matches!(&err, WeftError::WaitGaveUp(error) if error.contains("quiet")), "{err:?}");
        assert!(weft_core::context::catchable_message(&err).is_some(), "a node may catch it");

        let drifted = handle_with(FiringResume { waits: vec![answered(0, serde_json::json!("yes"))], ..Default::default() });
        let err = drifted.wait(form()).await.expect_err("a form where a timer was waited on").to_string();
        assert!(err.contains("its record holds wait #0 as a 'timer' signal"), "{err}");
    }

    fn timer() -> SignalSpec {
        weft_core::signal::to_spec(weft_core::signal::Timer { spec: weft_core::signal::TimerSpec::After { duration_ms: 1000 } })
    }

    fn form() -> SignalSpec {
        use weft_core::signal::{to_spec, Form, FormSchema};
        to_spec(Form { form_type: "human-query".into(), schema: FormSchema { fields: Vec::new() }, title: None, description: None, consumer_kind: None })
    }

    /// Same rig as `handle_with` but with a caller-supplied
    /// `PaidCallClient` fake, for the access/provision/settle tests.
    fn handle_with_access_broker(access_broker: Arc<FakeAccessBroker>) -> RunnerHandle {
        let clients = test_clients(access_broker);
        RunnerHandle::new(
            uuid::Uuid::nil(),
            uuid::Uuid::nil(),
            "node-x".into(),
            "node-x".into(),
            "TestNode".into(),
            weft_core::frames::LoopFrames::default(),
            clients,
            test_record(Arc::new(CaptureJournal::default())),
            None,
            "instance-1".into(),
            "tenant-1".into(),
            std::sync::Arc::new(CancellationFlag::new()),
            crate::wait_tracker::WaitTracker::new(),
            BusCoordinator::new(crate::wait_tracker::WaitTracker::new()),
            Default::default(),
            Default::default(),
            std::collections::HashSet::new(),
        )
    }

    /// Program calls answered with `answer`, each call's payload kept.
    struct ProgramTasks {
        answer: serde_json::Value,
        calls: std::sync::Mutex<Vec<serde_json::Value>>,
    }
    #[async_trait]
    impl weft_task_wire::TaskStoreClient for ProgramTasks {
        async fn enqueue_dedup(&self, t: task_store::NewTask) -> anyhow::Result<task_store::DedupOutcome> {
            assert_eq!(t.kind, TaskKind::ProgramCall, "only program calls here");
            self.calls.lock().unwrap().push(t.payload);
            Ok(task_store::DedupOutcome::Inserted(uuid::Uuid::new_v4()))
        }
        async fn wait_for_terminal(&self, _: uuid::Uuid, _: std::time::Duration) -> anyhow::Result<task_store::TaskOutcome> {
            Ok(task_store::TaskOutcome {
                status: task_store::TaskStatus::Complete,
                result: Some(serde_json::json!({ "value": self.answer })),
                error: None,
            })
        }
    }

    /// A firing resumed in the look-again wait of `helper` following
    /// command `command` of its own project (wait #0, a timer, answered),
    /// its program calls answered `done`.
    fn resumed_in_helper(helper: &str, command: i64) -> (RunnerHandle, Arc<ProgramTasks>) {
        let call = weft_core::run::saved::PausedHelper::digest(&(None::<uuid::Uuid>, command)).unwrap();
        let tasks = Arc::new(ProgramTasks { answer: serde_json::json!({ "done": true }), calls: std::sync::Mutex::new(Vec::new()) });
        let mut handle = handle_with(FiringResume {
            saved: Some(SavedState {
                state: serde_json::json!(null),
                positions: Default::default(),
                counters: Counters { waits: 0, program_calls: 1 },
                helper: Some(weft_core::run::saved::PausedHelper { helper: helper.into(), call, place: serde_json::json!(null) }),
                }),
            waits: vec![answered(0, serde_json::json!({}))],
            ..Default::default()
        });
        handle.clients.tasks = tasks.clone();
        (handle, tasks)
    }

    /// A body resumed in a helper's look-again wait comes back to that
    /// wait from where the helper stood, making none of the calls it made
    /// before again (a read made again would answer what stands now), and
    /// looks on from there.
    #[tokio::test]
    async fn a_helper_resumed_in_its_wait_makes_none_of_its_calls_again() {
        let (handle, tasks) = resumed_in_helper("infra.follow_command", 7);
        let ctx = ctx_over(handle);
        let mut state = ctx.keep(()).await.unwrap();
        let status = ctx.all_infra().follow_command(7, &mut state).await.expect("the command ended");
        assert!(status.done);
        assert_eq!(tasks.calls.lock().unwrap().len(), 1, "one look after the wait, none before it");
    }

    /// A body that paused inside one helper and comes to another first did
    /// not come back to where it was: refused before any call.
    #[tokio::test]
    async fn a_body_coming_back_into_another_helper_is_refused() {
        let (handle, tasks) = resumed_in_helper("infra.rebake", 7);
        let ctx = ctx_over(handle);
        let mut state = ctx.keep(()).await.unwrap();
        let refused = ctx.all_infra().follow_command(7, &mut state).await.unwrap_err().to_string();
        assert!(refused.contains("paused inside 'infra.rebake'"), "{refused}");
        assert!(tasks.calls.lock().unwrap().is_empty());
    }

    /// The same helper asking for something else (a loop that did not
    /// keep where it was, following another command first) did not come
    /// back to where it was: refused before any call.
    #[tokio::test]
    async fn the_same_helper_asking_for_something_else_is_refused() {
        let (handle, tasks) = resumed_in_helper("infra.follow_command", 7);
        let ctx = ctx_over(handle);
        let mut state = ctx.keep(()).await.unwrap();
        let refused = ctx.all_infra().follow_command(8, &mut state).await.unwrap_err().to_string();
        assert!(refused.contains("asking for something else"), "{refused}");
        assert!(tasks.calls.lock().unwrap().is_empty());
    }

    fn ctx_over(handle: RunnerHandle) -> weft_core::RunContext {
        ctx_over_arc(Arc::new(handle))
    }

    /// `ctx_over` with the caller keeping a concrete `Arc<RunnerHandle>`
    /// (the same shape the loop driver uses to call
    /// `close_opened_accesses` after the body).
    fn ctx_over_arc(handle: Arc<RunnerHandle>) -> weft_core::RunContext {
        weft_core::RunContext::new(
            uuid::Uuid::nil(),
            "node-x".into(),
            "TestNode".into(),
            None,
            uuid::Uuid::nil(),
            weft_core::frames::LoopFrames::default(),
            None,
            weft_core::context::ValueBag::inputs(Default::default(), Default::default(), Vec::new()),
            weft_core::context::Phase::Fire,
            handle,
        )
    }

    /// How long the paid call may run: the connection's window (a
    /// runtime-supplied credential's guaranteed-usable life).
    const CALL_WINDOW: std::time::Duration = std::time::Duration::from_secs(600);

    // Layer 3: the ctx.open surface over the fake access broker: one
    // resolve per open, the lease released by the RUNTIME (never node
    // code, and only for a runtime-owned credential), the window
    // threaded through, and the derived credential.
    #[tokio::test]
    async fn open_resolves_once_and_the_runtime_releases_the_lease() {
        let fake = FakeAccessBroker::new();
        fake.set_owned_bearer_connection("conn-1", "sk-1", weft_core::CredentialOwner::Platform);
        let handle = Arc::new(handle_with_access_broker(fake.clone()));
        let ctx = ctx_over_arc(handle.clone());

        let access = weft_core::Access::new("conn-1", "openrouter", None);
        let conn = ctx.open_within(&access, CALL_WINDOW).await.unwrap();
        assert_eq!(conn.credential().unwrap(), "sk-1", "one bearer step derives the string");
        assert_eq!(conn.owner(), &weft_core::CredentialOwner::Platform);

        let resolved = fake.resolved.lock().unwrap().clone();
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].connection_id, "conn-1");
        assert_eq!(resolved[0].service, "openrouter");
        assert_eq!(resolved[0].node_type, "TestNode");
        assert_eq!(
            resolved[0].expected_duration_secs,
            CALL_WINDOW.as_secs(),
            "the credential's life is the window the node declared, declared once"
        );

        // Nothing node-facing releases; the loop driver releases every
        // runtime-owned connection once the body finished.
        assert!(fake.released.lock().unwrap().is_empty());
        handle.close_opened_accesses().await;
        let released = fake.released.lock().unwrap().clone();
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].get("token").map(String::as_str), Some("sk-1"));
        // Idempotent: a second sweep has nothing left to release.
        handle.close_opened_accesses().await;
        assert_eq!(fake.released.lock().unwrap().len(), 1);
    }

    /// A renewal names what the firing was last handed, which the store
    /// renews only while the row still hands it, and a renewal of a
    /// connection never opened in the firing is refused before any call.
    #[tokio::test]
    async fn a_renewal_names_what_the_last_open_handed() {
        let fake = FakeAccessBroker::new();
        fake.set_bearer_connection("conn-1", "sk-r0");
        let ctx = ctx_over(handle_with_access_broker(fake.clone()));
        let access = weft_core::Access::new("conn-1", "openrouter", None);

        let never = ctx.renew(&access).await.map(|_| ()).expect_err("a renewal with no open is refused").to_string();
        assert!(never.contains("has not opened it in this firing"), "{never}");
        assert!(fake.resolved.lock().unwrap().is_empty(), "refused before any call");

        ctx.open_within(&access, CALL_WINDOW).await.unwrap();
        fake.set_bearer_connection("conn-1", "sk-r1");
        ctx.open_within(&access, CALL_WINDOW).await.unwrap();
        fake.set_bearer_connection("conn-1", "sk-r2");
        let renewed = ctx.renew(&access).await.unwrap();
        assert_eq!(renewed.credential().unwrap(), "sk-r2", "the renewal's answer is what the node is handed");
        let last: std::collections::BTreeMap<String, String> = [("token".to_string(), "sk-r1".to_string())].into_iter().collect();
        let sent = fake.resolved.lock().unwrap().clone();
        assert_eq!(sent.iter().map(|r| r.stale.clone()).collect::<Vec<_>>(), [None, None, Some(weft_core::access::handed_digest(&last))]);
    }

    /// A their-own connection is never released back: the stored
    /// values are the user's own secrets, and there is nothing of the
    /// runtime's to retire, so no release call carries them.
    #[tokio::test]
    async fn a_their_own_connection_is_never_released_back() {
        let fake = FakeAccessBroker::new();
        fake.set_bearer_connection("conn-1", "sk-user");
        let handle = Arc::new(handle_with_access_broker(fake.clone()));
        let ctx = ctx_over_arc(handle.clone());

        let conn = ctx
            .open_within(&weft_core::Access::new("conn-1", "openrouter", None), CALL_WINDOW)
            .await
            .unwrap();
        assert_eq!(conn.owner(), &weft_core::CredentialOwner::Author);
        handle.close_opened_accesses().await;
        assert!(
            fake.released.lock().unwrap().is_empty(),
            "the user's own secrets never travel back on a release"
        );
    }

    /// The window is optional: a node that says nothing gets the default.
    #[tokio::test]
    async fn the_default_window_is_used_when_a_node_declares_none() {
        let fake = FakeAccessBroker::new();
        fake.set_bearer_connection("conn-1", "sk-1");
        let ctx = ctx_over(handle_with_access_broker(fake.clone()));

        ctx.open(&weft_core::Access::new("conn-1", "openrouter", None)).await.unwrap();
        assert_eq!(
            fake.resolved.lock().unwrap()[0].expected_duration_secs,
            weft_core::context::DEFAULT_PROVIDER_WINDOW.as_secs()
        );
    }

    /// The marker's required permissions ride the resolve, so the
    /// store's drift backstop sees exactly what the consumer declared.
    #[tokio::test]
    async fn required_permissions_ride_the_resolve() {
        let fake = FakeAccessBroker::new();
        fake.set_bearer_connection("conn-1", "sk-1");
        let ctx = ctx_over(handle_with_access_broker(fake.clone()));

        let access = weft_core::Access::new("conn-1", "google", None)
            .with_required_permissions(vec!["drive.readonly".into()]);
        ctx.open(&access).await.unwrap();
        assert_eq!(
            fake.resolved.lock().unwrap()[0].required_permissions,
            vec!["drive.readonly".to_string()]
        );
    }

    /// A connection the store does not know is a loud error carrying
    /// the pick-one hint; ctx.client(None) answers a plain client with
    /// no resolve at all (the works-without-a-connection path).
    #[tokio::test]
    async fn an_unknown_connection_errors_loud_and_none_stays_plain() {
        let fake = FakeAccessBroker::new();
        let ctx = ctx_over(handle_with_access_broker(fake.clone()));

        let dead = weft_core::Access::new("id-gone", "slack", None);
        let err = ctx.open(&dead).await.unwrap_err().to_string();
        assert!(err.contains("pick one"), "{err}");

        ctx.client(None).await.expect("no connection = a plain client");
        assert_eq!(fake.resolved.lock().unwrap().len(), 1, "None never resolves");
    }

    /// ctx.client sugar: open + hand back the signed-in client, one
    /// resolve, one lease.
    #[tokio::test]
    async fn client_sugar_opens_and_leases() {
        let fake = FakeAccessBroker::new();
        // Ours exercises the lease path (only a runtime credential
        // releases), and a runtime credential only opens for a METERED
        // service, so the fixture is a metered one.
        fake.set_owned_bearer_connection("id-1", "sk-or-1", weft_core::CredentialOwner::Platform);
        let handle = Arc::new(handle_with_access_broker(fake.clone()));
        let ctx = ctx_over_arc(handle.clone());

        let access = weft_core::Access::new("id-1", "openrouter", Some("Q @ Acme".into()));
        ctx.client(&access).await.expect("a connected grant resolves to a client");
        let resolved = fake.resolved.lock().unwrap().clone();
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].connection_id, "id-1");
        assert_eq!(resolved[0].service, "openrouter");
        handle.close_opened_accesses().await;
        assert_eq!(fake.released.lock().unwrap().len(), 1, "the sugar leases too");
    }

    /// The security invariant that must never be quietly undone: a LIVE
    /// node test resolves its provider credential through the EXACT same
    /// path a worker firing does. A node-test process is not a worker (it
    /// never claims a task), but on the credential + metering seam it is
    /// deliberately made to look like one to the broker: same
    /// `RunnerHandle::open_connection`, so the same broker resolve
    /// request, so the same tenant/owner gate, proxy, and metering.
    ///
    /// This test opens the same connection two ways, once through a
    /// worker's `RunnerHandle` and once through the live-test rig's
    /// handle, over identical fake brokers, and asserts the resolve
    /// request the broker sees is worker-shaped and IDENTICAL in every
    /// security-carrying field (run, tenant is not on the wire but the
    /// run maps to it broker-side, project, service, connection id,
    /// declared permissions/values). If someone ever gives the test path
    /// a reduced handle, a raw key, or a broker bypass, the two requests
    /// diverge and this fails.
    // Gated with the rig itself: `test_rig` compiles only for the
    // emitted per-package test crate, so this cross-check rides the
    // same feature.
    #[cfg(feature = "node-tests")]
    #[tokio::test]
    async fn a_live_test_resolves_credentials_exactly_like_a_worker() {
        use weft_core::node::{Node, NodeManifest, NodeMetadata};
        use weft_core::RunContext;

        // A node whose whole body is "open the declared connection":
        // the one act whose plumbing we are pinning.
        fn opens_manifest() -> &'static NodeMetadata {
            static M: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            M.get_or_init(|| {
                serde_json::from_value(serde_json::json!({
                    "type": "OpensConnection",
                    "label": "Opens connection",
                    "description": "test-only node",
                    "inputs": [{"name": "account", "type": "Access", "required": false}],
                    "outputs": []
                }))
                .expect("manifest")
            })
        }
        struct OpensConnection;
        impl NodeManifest for OpensConnection {
            fn manifest(&self) -> &'static NodeMetadata {
                opens_manifest()
            }
        }
        // The access BOTH paths open, built the same way, so the
        // resolve-request assertions on scopes/values pin real
        // propagation rather than comparing two empty vecs. A regression
        // that dropped declared scopes on the test path would then fail
        // the test.
        fn scoped_access() -> weft_core::Access {
            weft_core::Access::new("id-1", "openrouter", None)
                .with_required_permissions(vec!["models.read".into()])
                .with_required_values(vec!["org_id".into()])
        }

        #[async_trait::async_trait]
        impl Node for OpensConnection {
            async fn run(&self, ctx: RunContext) -> WeftResult<()> {
                ctx.client(&scoped_access()).await?;
                Ok(())
            }
        }

        // Same fixture on both sides: a runtime-owned (Ours) metered
        // connection, the shape that exercises the proxy/lease path.
        let make_broker = || {
            let b = FakeAccessBroker::new();
            b.set_owned_bearer_connection("id-1", "sk-or-1", weft_core::CredentialOwner::Platform);
            b
        };

        // (1) The WORKER path: a plain RunnerHandle opens the connection.
        let worker_broker = make_broker();
        let worker_clients = test_clients(worker_broker.clone());
        let run_id = uuid::Uuid::from_u128(0xC0);
        let worker_handle = Arc::new(RunnerHandle::new(
            uuid::Uuid::from_u128(0x108),
            run_id,
            "node-x".into(),
            "node-x".into(),
            "OpensConnection".into(),
            weft_core::frames::LoopFrames::default(),
            worker_clients,
            test_record(Arc::new(CaptureJournal::default())),
            None,
            "worker-instance-1".into(),
            "tenant-1".into(),
            std::sync::Arc::new(CancellationFlag::new()),
            crate::wait_tracker::WaitTracker::new(),
            BusCoordinator::new(crate::wait_tracker::WaitTracker::new()),
            Default::default(),
            Default::default(),
            std::collections::HashSet::new(),
        ));
        ctx_over_arc(worker_handle).client(&scoped_access()).await.expect("worker opens");

        // (2) The LIVE TEST path: the rig builds its handle and runs the
        // node, going through the production `open_connection` under its
        // capture layer, over the same clients composition.
        let test_broker = make_broker();
        let test_clients = test_clients(test_broker.clone());
        let runner = crate::test_rig::LiveTestRunner::start(
            test_clients,
            test_catalog(),
            Default::default(),
            "test-instance-1".into(),
            "tenant-1".into(),
            uuid::Uuid::from_u128(0x108),
            run_id,
            "OpensConnection".into(),
            None,
        )
        .await
        .expect("the test's run is born");
        let rig = runner.rig("id-1", "openrouter", Default::default());
        rig.run(&OpensConnection, serde_json::json!({})).await.ok().expect("rig opens");

        // The two resolve requests must match on every field that
        // decides which credential the broker hands back. A divergence
        // here means the test path stopped being a worker to the broker.
        let w = worker_broker.resolved.lock().unwrap().clone();
        let t = test_broker.resolved.lock().unwrap().clone();
        assert_eq!(w.len(), 1, "worker resolves once");
        assert_eq!(t.len(), 1, "test resolves once");
        let (w, t) = (&w[0], &t[0]);
        // The run is the whole scope: the broker resolves the
        // tenant and the project from it, so a matching run IS a
        // matching project.
        assert_eq!(w.run_id, t.run_id, "same run -> same broker tenant/owner gate");
        assert_eq!(w.service, t.service, "same service");
        assert_eq!(w.connection_id, t.connection_id, "same grant");
        assert_eq!(
            w.required_permissions, t.required_permissions,
            "same declared scopes on the wire"
        );
        assert_eq!(w.required_values, t.required_values, "same declared values on the wire");
    }

    // Layer 3: the ContextHandle storage methods over the fake
    // worker-storage (scope-built keys, stored-file value round trip,
    // wall enforcement, keep + sweep semantics).
    #[tokio::test]
    async fn storage_methods_round_trip_and_enforce_the_wall() {
        use weft_core::storage::{KeepTtl, StorageScope, StoredFile};
        let handle = fresh();

        let file = handle
            .storage_put(
                &StorageScope::Run,
                None,
                weft_core::storage::bytes_stream(bytes::Bytes::from_static(b"payload")),
                "audio/ogg",
                "clip.ogg",
                None,
                Some(7),
            )
            .await
            .expect("put");
        let stored = StoredFile::from_value(&file).expect("self-describing value");
        // Keys are tenant-anchored now (`<tenant>/<scope>/...`); the fake
        // worker storage is seeded as tenant `t1`.
        assert!(stored.key.starts_with("t1/run/c1/"), "{}", stored.key);
        assert_eq!(stored.size_bytes, 7);

        let (meta, stream) = handle.storage_get(&stored.key, None).await.expect("get");
        assert_eq!(meta.mime_type, "audio/ogg");
        let bytes = weft_core::storage::collect_stream(stream).await.unwrap();
        assert_eq!(&bytes[..], b"payload");

        // The wall is the tenant's alone: another run's key is no refusal
        // (only missing here), another tenant's is denied.
        let other_run = match handle.storage_get("t1/run/OTHER/f0", None).await {
            Err(e) => e,
            Ok(_) => panic!("the fake holds no file of another run"),
        };
        assert!(!other_run.to_string().contains("denied"), "{other_run}");
        let other_tenant = match handle.storage_get("t2/run/c1/f0", None).await {
            Err(e) => e,
            Ok(_) => panic!("another tenant's get must be denied"),
        };
        assert!(other_tenant.to_string().contains("denied"), "{other_tenant}");

        // Keep sets the file's deadline.
        handle.storage_keep(&stored.key, KeepTtl::Default).await.expect("keep");
        assert!(handle.storage_get(&stored.key, None).await.is_ok(), "a file with a deadline still reads");

        // A link to an owned file, for node code and for the outside.
        let inside = handle.storage_link(&stored.key, Some(60), weft_core::storage::LinkReach::Internal).await.expect("link");
        assert!(inside.link.url.starts_with("http") && inside.link.url.contains(&stored.key), "{}", inside.link.url);
        let outside = handle.storage_link(&stored.key, None, weft_core::storage::LinkReach::External).await.expect("link");
        assert!(!outside.link.public, "the fake install is reached by nobody outside");
        // The link comes with the file's record.
        assert_eq!(outside.file.filename, "clip.ogg");
    }

    /// An identified put is idempotent within its scope: the second put
    /// of the same identity answers the first file and stores nothing,
    /// and the same identity in another scope is another file.
    #[tokio::test]
    async fn an_identified_put_answers_the_file_already_stored() {
        use weft_core::storage::{StorageScope, StoredFile};
        let handle = fresh();
        async fn put(
            handle: &RunnerHandle,
            scope: StorageScope,
            identity: Option<&str>,
            body: &'static [u8],
        ) -> StoredFile {
            let value = handle
                .storage_put(
                    &scope,
                    identity,
                    weft_core::storage::bytes_stream(bytes::Bytes::from_static(body)),
                    "audio/ogg",
                    "voice.ogg",
                    None,
                    Some(body.len() as u64),
                )
                .await
                .expect("put");
            StoredFile::from_value(&value).expect("self-describing value")
        }
        let first = put(&handle, StorageScope::Project, Some("whatsapp:m1"), b"first").await;
        let again = put(&handle, StorageScope::Project, Some("whatsapp:m1"), b"second-would-be").await;
        assert_eq!(again.key, first.key, "the same source is the same file");
        assert_eq!(again.size_bytes, 5, "the bytes already stored, not the new ones");
        let elsewhere = put(&handle, StorageScope::Run, Some("whatsapp:m1"), b"first").await;
        assert_ne!(elsewhere.key, first.key, "an identity is scoped");
        let anonymous = put(&handle, StorageScope::Project, None, b"first").await;
        assert_ne!(anonymous.key, first.key, "no identity, no sharing");
    }

    /// A url-backed file value routes by its handle in every storage
    /// verb: a link to it is the URL as-is (it already IS a URL an
    /// external service can fetch); delete/keep are bucket-only and
    /// error loud naming the URL.
    #[tokio::test]
    async fn url_backed_values_route_by_handle_in_storage_verbs() {
        use weft_core::storage::{KeepTtl, StorageScope};
        let ctx = ctx_over(fresh());
        let url_value = weft_core::storage::url_file_value("https://x/pic.png", weft_core::weft_type::FileKind::Image);
        let url_file = weft_core::storage::FileHandle::from_value(&url_value).unwrap();
        let storage = ctx.storage(StorageScope::Run);

        assert_eq!(storage.external_link(&url_file).await.unwrap().url, "https://x/pic.png");
        assert_eq!(storage.internal_link(&url_file).await.unwrap().url, "https://x/pic.png");

        let err = storage.keep(&url_file, KeepTtl::Default).await.unwrap_err();
        assert!(err.to_string().contains("external URL"), "{err}");
        let err = storage.delete(&url_file).await.unwrap_err();
        assert!(err.to_string().contains("external URL"), "{err}");
    }

    /// `copy` puts a run's file into the handle's scope: the copy is a
    /// NEW key under the project prefix, carries the source's bytes,
    /// mime, filename and size, and the source stays where it was.
    #[tokio::test]
    async fn a_copy_puts_a_run_file_into_the_project_scope() {
        use weft_core::storage::{FileHandle, StorageScope, StoredFile};
        let ctx = ctx_over(fresh());
        let original = ctx
            .storage(StorageScope::Run)
            .put(bytes::Bytes::from_static(b"PNG!"), "image/png", "upload.png", None)
            .await
            .expect("put");
        let source = FileHandle::from_value(&original).unwrap();

        let project = ctx.storage(StorageScope::Project);
        let copied = StoredFile::from_value(&project.copy(&source, None).await.expect("copy")).unwrap();
        let source_file = StoredFile::from_value(&original).unwrap();
        assert_ne!(copied.key, source_file.key, "a copy is a new file");
        assert!(source_file.key.contains("/run/"), "{}", source_file.key);
        assert!(copied.key.contains("/project/"), "the copy lives in the project scope: {}", copied.key);
        assert_eq!(copied.mime_type, "image/png");
        assert_eq!(copied.filename, "upload.png");
        assert_eq!(copied.size_bytes, 4);

        let (_, bytes) = project.get_bytes(&FileHandle::key(copied.key.clone())).await.expect("read the copy");
        assert_eq!(&bytes[..], b"PNG!");
        let (_, still_there) = project.get_bytes(&source).await.expect("the source is untouched");
        assert_eq!(&still_there[..], b"PNG!");
    }

    /// A catalog with no nodes: these tests never publish, and a node
    /// it cannot find declares nothing, which is the honest answer for
    /// an empty catalog.
    ///
    /// Gated like its one caller, which builds a handle only when the
    /// node-test surface is compiled in.
    #[cfg(feature = "node-tests")]
    fn test_catalog() -> &'static dyn weft_core::NodeCatalog {
        struct Empty;
        impl weft_core::NodeCatalog for Empty {
            fn lookup(&self, _node_type: &str) -> Option<&'static dyn weft_core::node::Node> {
                None
            }
            fn all(&self) -> Vec<&'static str> {
                Vec::new()
            }
        }
        &Empty
    }

    // ----- Live caller surface on the ContextHandle ------------------

    use weft_core::caller::{CallerRuntimeConfig, FakeCallerConnection};
    use weft_core::signal::{Backpressure, DataType, ErrorMode, Protocol};
    fn caller_cfg(protocol: Protocol, outlives_caller: bool) -> CallerRuntimeConfig {
        CallerRuntimeConfig {
            protocol,
            data_type: DataType::Json,
            backpressure: Backpressure::Block,
            error_mode: ErrorMode::Surface,
            max_inbound_bytes: 1024,
            caller_silence_secs: weft_core::signal::DEFAULT_CALLER_SILENCE_SECS,
            max_session_secs: 0,
            outlives_caller,
            inbound_window: weft_core::caller::DEFAULT_INBOUND_WINDOW,
            journal: weft_core::stream_journal::JournalPolicy::default(),
        }
    }

    #[test]
    fn queries_report_protocol_and_none_without_caller() {
        // No caller wired: both queries false, caller() None.
        let bare = fresh();
        assert!(bare.caller_connection().is_none());

        // HTTP caller wired: protocol is Http.
        let http = fresh().with_caller_connection(Some(
            FakeCallerConnection::connected(caller_cfg(Protocol::Http, false)),
        ));
        assert!(http.caller_connection().is_some());
        let proto = http.caller_connection().unwrap().config().protocol;
        assert_eq!(proto, Protocol::Http);

        let ws = fresh().with_caller_connection(Some(
            FakeCallerConnection::connected(caller_cfg(Protocol::Websocket, true)),
        ));
        assert_eq!(ws.caller_connection().unwrap().config().protocol, Protocol::Websocket);
    }

    /// The firing waits on a recorded wait #0 that has no answer yet.
    fn pending_wait() -> FiringResume {
        FiringResume { waits: vec![recorded(0, None)], ..Default::default() }
    }

    /// A wait in a run whose caller is on the line cannot pause, whatever
    /// its route's `outlivesCaller` says: it holds in the call, and its
    /// answer is the call's value, on the run's record.
    #[tokio::test]
    async fn a_wait_holds_while_its_caller_is_on_the_line() {
        for outlives_caller in [false, true] {
            let journal = Arc::new(CaptureJournal::default());
            let mut handle = handle_with(pending_wait()).with_caller_connection(Some(
                FakeCallerConnection::connected(caller_cfg(Protocol::Websocket, outlives_caller)),
            ));
            handle.record = test_record(journal.clone());
            let handle = Arc::new(handle);
            let waiting = tokio::spawn({
                let handle = handle.clone();
                async move { handle.wait(timer()).await }
            });
            while !handle.waits.held().pending() {
                tokio::task::yield_now().await;
            }
            handle.waits.held().answer("tok-0", weft_core::primitive::WaitAnswer::Given { value: serde_json::json!("approved") });
            assert_eq!(waiting.await.unwrap().expect("the answer"), serde_json::json!("approved"));
            let events = journal.events.lock().unwrap();
            assert!(matches!(events.as_slice(), [RunEvent::SuspensionResolved { token, value, .. }]
                if token == "tok-0" && *value == serde_json::json!("approved")), "{events:?}");
        }
    }

    /// Once its caller is gone the run can pause, and the same wait holds
    /// until the run does: the run pausing suspends it on its token, and a
    /// pause there saves the counters from before it, so the resumed
    /// body's same wait takes the same number.
    #[tokio::test]
    async fn a_wait_the_run_pauses_suspends_on_its_token_and_saves_from_before_it() {
        let journal = Arc::new(CaptureJournal::default());
        let mut handle = handle_with(pending_wait()).with_caller_connection(Some(
            FakeCallerConnection::disconnected(caller_cfg(Protocol::Websocket, true)),
        ));
        handle.record = test_record(journal.clone());
        let waits = handle.waits.clone();
        let ctx = ctx_over(handle);
        let waiting = tokio::spawn(async move {
            let mut state = ctx.keep(Step::default()).await.unwrap();
            state.wait(|s| &mut s.answer, weft_core::signal::Timer { spec: weft_core::signal::TimerSpec::After { duration_ms: 1000 } }).await
        });
        while !waits.held().pending() {
            tokio::task::yield_now().await;
        }
        waits.pause();
        let err = waiting.await.unwrap().expect_err("the run paused the wait");
        assert!(matches!(err, WeftError::Suspended { token: Some(ref token) } if token == "tok-0"), "{err:?}");
        assert_eq!(saves(&journal).last().map(|saved| saved.counters), Some(Counters::default()), "the wait takes #0 again on resume");
    }

    /// A program where `node-x` has infra once per instance.
    fn declared_per_instance_node_x() -> Arc<weft_core::project::DeclaredInfra> {
        let project: weft_core::ProjectDefinition = serde_json::from_value(serde_json::json!({
            "id": uuid::Uuid::nil(),
            "nodes": [{
                "id": "node-x", "nodeType": "TestNode", "label": null,
                "config": null, "position": { "x": 0.0, "y": 0.0 },
                "inputs": [], "outputs": [], "scope": [], "groupBoundary": null,
                "requiresInfra": true, "perInstance": "marked", "images": []
            }],
            "edges": [],
            "groups": []
        }))
        .expect("project");
        Arc::new(weft_core::project::DeclaredInfra::of(&project))
    }

    /// A handle naming the node's OWN place on the side the program no
    /// longer has (minted before the node turned per instance) is refused
    /// before any lookup, like a handle another node shared.
    #[tokio::test]
    async fn endpoint_address_refuses_own_place_on_a_side_the_program_does_not_declare() {
        let handle = fresh().with_declared_infra(declared_per_instance_node_x());
        let shared = weft_core::infra::InfraHandle::new("node-x", "api", None);
        let err = handle.endpoint_address(&shared).await.expect_err("the shared copy is gone").to_string();
        assert!(err.contains("is not infra this program declares with one shared copy"), "{err}");

        let alice = weft_core::instance::InstanceId::new("alice").unwrap();
        let mine = weft_core::infra::InfraHandle::new("node-x", "api", Some(alice));
        let err = handle.endpoint_address(&mine).await.expect_err("no row behind the fake").to_string();
        assert!(err.contains("is not available"), "a declared copy reaches the lookup: {err}");
    }

    const URL_FILE_BODY: &[u8] = b"bytes behind the link";

    /// Every request a [`url_file_server`] got: (path, Range header).
    type Seen = Arc<Mutex<Vec<(String, Option<String>)>>>;

    /// A local server standing in for wherever a url-backed file lives:
    /// `/a.bin` serves `URL_FILE_BODY` (honoring a `Range` header with a
    /// 206, like a real CDN), `/blocks.bin` answers a range from the start
    /// of its 8-byte block to the end, `/whole.bin` ignores `Range` (a 200
    /// with everything), `/gone` answers 404. Every request lands in the
    /// returned log.
    async fn url_file_server() -> (String, Seen) {
        let seen: Seen = Arc::default();
        let log = seen.clone();
        let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
            let log = log.clone();
            async move {
                let path = req.uri().path().to_string();
                let range = req
                    .headers()
                    .get("range")
                    .map(|v| v.to_str().unwrap().to_string());
                log.lock().unwrap().push((path.clone(), range.clone()));
                if path == "/gone" {
                    return axum::response::Response::builder()
                        .status(404)
                        .body(axum::body::Body::from("no such file"))
                        .unwrap();
                }
                // `/a.bin` answers what was asked; `/blocks.bin` answers
                // from the start of the 8-byte block the range starts in, to
                // the end; `/whole.bin` ignores the range.
                let honored = range.as_deref().filter(|_| path != "/whole.bin");
                let answer = axum::response::Response::builder().header("content-type", "text/plain");
                match honored.and_then(|r| r.strip_prefix("bytes=")) {
                    Some(spec) => {
                        let (start, end) = spec.split_once('-').unwrap();
                        let mut start: usize = start.parse().unwrap();
                        let mut end = if end.is_empty() { URL_FILE_BODY.len() } else { end.parse::<usize>().unwrap() + 1 };
                        if path == "/blocks.bin" {
                            (start, end) = (start / 8 * 8, URL_FILE_BODY.len());
                        }
                        let total = URL_FILE_BODY.len();
                        answer
                            .status(206)
                            .header("content-range", format!("bytes {start}-{}/{total}", end - 1))
                            .body(axum::body::Body::from(&URL_FILE_BODY[start..end]))
                            .unwrap()
                    }
                    None => answer.status(200).body(axum::body::Body::from(URL_FILE_BODY)).unwrap(),
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (base, seen)
    }

    /// A file at `url` as an `@asset("https://...")` names one: its size
    /// is not known until it is read (`url_file_value` writes 0).
    fn url_file(url: String) -> weft_core::storage::FileHandle {
        weft_core::storage::FileHandle::Url {
            url,
            mime_type: "application/octet-stream".into(),
            filename: "a.bin".into(),
            size_bytes: 0,
        }
    }

    /// A url-backed file is read by the worker itself: one GET to the
    /// url per read, the bytes are the server's, and the server's
    /// Content-Type wins over the declared mime.
    #[tokio::test]
    async fn a_url_file_is_fetched_from_its_url_once_per_read() {
        let (base, seen) = url_file_server().await;
        let ctx = ctx_over(fresh());
        let storage = ctx.storage(weft_core::storage::StorageScope::Project);
        let file = url_file(format!("{base}/a.bin"));

        let (meta, bytes) = storage.get_bytes(&file).await.unwrap();
        assert_eq!(&bytes[..], URL_FILE_BODY);
        assert_eq!(meta.mime_type, "text/plain");
        assert_eq!(meta.filename, "a.bin");
        assert_eq!(meta.size_bytes, URL_FILE_BODY.len() as u64);
        assert_eq!(*seen.lock().unwrap(), [("/a.bin".to_string(), None)]);

        storage.get_bytes(&file).await.unwrap();
        assert_eq!(seen.lock().unwrap().len(), 2, "a second read is a second fetch, nothing cached");
    }

    /// A range read asks the server for only that range (the end is
    /// exclusive in weft, inclusive in HTTP) and still reports the whole
    /// file's size, read off the answer; an empty range answers without
    /// touching the network. A server that ignores the Range, or answers
    /// more than was asked from an earlier start, still yields only the
    /// range.
    #[tokio::test]
    async fn a_url_file_range_read_asks_the_server_for_only_that_range() {
        let (base, seen) = url_file_server().await;
        let ctx = ctx_over(fresh());
        let storage = ctx.storage(weft_core::storage::StorageScope::Project);
        let read = |path: &'static str, start, end| {
            let storage = &storage;
            let file = url_file(format!("{base}{path}"));
            async move {
                let range = weft_core::storage::ByteRange { start, end };
                let (meta, stream) = storage.get_range(&file, range).await.unwrap();
                if end != Some(start) {
                    assert_eq!(meta.size_bytes, URL_FILE_BODY.len() as u64, "the whole file's size, read off the answer");
                }
                weft_core::storage::collect_stream(stream).await.unwrap()
            }
        };

        assert_eq!(&read("/a.bin", 6, Some(12)).await[..], b"behind");
        assert_eq!(&read("/a.bin", 17, None).await[..], b"link");
        assert!(read("/a.bin", 4, Some(4)).await.is_empty());
        assert_eq!(
            *seen.lock().unwrap(),
            [
                ("/a.bin".to_string(), Some("bytes=6-11".to_string())),
                ("/a.bin".to_string(), Some("bytes=17-".to_string())),
            ],
            "the empty range made no request",
        );
        assert_eq!(&read("/whole.bin", 6, Some(12)).await[..], b"behind");
        assert_eq!(&read("/whole.bin", 17, None).await[..], b"link");
        // A server answering more than was asked, from an earlier start:
        // only the range reaches the node.
        assert_eq!(&read("/blocks.bin", 10, Some(12)).await[..], b"nd");
        assert_eq!(&read("/blocks.bin", 6, Some(12)).await[..], b"behind");
    }

    /// The slice of a whole body holds across chunk edges: a range that
    /// starts in one chunk and ends in another, and one inside a single
    /// chunk; the stream stops at the range's end.
    #[tokio::test]
    async fn a_whole_body_is_sliced_to_the_range_across_chunks() {
        let slice = |start, end| async move {
            let chunks = ["bytes ", "behind ", "the link"]
                .map(|c| Ok::<_, std::io::Error>(bytes::Bytes::from_static(c.as_bytes())));
            let whole: weft_core::storage::ByteStream = Box::pin(futures::stream::iter(chunks));
            let range = weft_core::storage::ByteRange { start, end };
            weft_core::storage::collect_stream(slice_to_range(whole, range)).await.unwrap()
        };
        assert_eq!(&slice(3, Some(9)).await[..], b"es beh");
        assert_eq!(&slice(7, Some(10)).await[..], b"ehi");
        assert_eq!(&slice(13, None).await[..], b"the link");
        assert_eq!(&slice(0, Some(21)).await[..], URL_FILE_BODY);
    }

    /// A url that answers anything but 2xx fails the read, naming the
    /// url, the status and what the server said, instead of handing the
    /// node an error page as if it were the file.
    #[tokio::test]
    async fn a_url_file_answered_with_an_error_status_fails_naming_it() {
        let (base, seen) = url_file_server().await;
        let ctx = ctx_over(fresh());
        let storage = ctx.storage(weft_core::storage::StorageScope::Project);
        let url = format!("{base}/gone");

        let err = storage.get_bytes(&url_file(url.clone())).await.expect_err("a 404 is not the file").to_string();
        assert!(err.contains(&format!("fetch {url} returned 404")), "{err}");
        assert!(err.contains("no such file"), "{err}");
        assert_eq!(seen.lock().unwrap().len(), 1);
    }
}

/// After `node.provision_infra()` returns, the loop driver calls this to
/// ship the spec to the supervisor and wait for it to settle.
///
/// The worker doesn't compile, doesn't hash, doesn't decide
/// skip/fresh/replace. The supervisor owns all of those: it reads
/// the prior `infra_node` row, compiles the new spec with the real
/// image-tag map + copy id (derived, the same on every apply), hashes,
/// makes the decision, and executes. The worker just waits on the
/// command row until it is terminal.
///
/// This is a single round-trip from the engine's perspective:
/// "supervisor, please apply this spec; tell me when you're done."
/// Skip detection happens supervisor-side and is invisible to the
/// caller (success is success either way).
pub async fn apply_via_supervisor(
    infra_state: &dyn InfraStateClient,
    clock: &dyn weft_process::Clock,
    project_id: uuid::Uuid,
    place: &str,
    instance: Option<&weft_core::instance::InstanceId>,
    spec: &weft_core::infra::InfraSpec,
    run_id: RunId,
) -> anyhow::Result<()> {
    // `place` is the node spelled the way a person writes it (`one.db`
    // inside the file the site `one` includes), which is what the
    // `infra_node` row and every resource the supervisor makes for it
    // are keyed by: a file included twice is provisioned twice.
    let spec_json = serde_json::to_value(spec)?;
    let cmd_id = infra_state
        .enqueue_apply(project_id, place, instance, spec_json, run_id)
        .await?;
    let started = clock.now();
    loop {
        let resp = infra_state.wait_apply(project_id, cmd_id, INFRA_APPLY_REPORT_EVERY).await?;
        if resp.completed {
            use weft_broker_client::protocol::LifecycleOutcome;
            match resp.outcome {
                Some(LifecycleOutcome::Succeeded) => return Ok(()),
                Some(LifecycleOutcome::Cancelled) => {
                    // The command was abandoned (e.g. the node was
                    // removed by `remove_node` mid-flight). Not a
                    // failure: surface as "no longer applicable"
                    // and let the engine treat it as completed.
                    let reason = resp.outcome_message.as_deref().unwrap_or("cancelled");
                    tracing::info!(
                        target: "weft_engine::context",
                        %project_id,
                        node = place,
                        reason,
                        "supervisor apply cancelled; no longer applicable"
                    );
                    return Ok(());
                }
                Some(LifecycleOutcome::Failed) => {
                    let err = resp
                        .outcome_message
                        .unwrap_or_else(|| "supervisor reported no error detail".into());
                    anyhow::bail!("supervisor apply failed: {err}");
                }
                None => {
                    // completed=true with outcome=None means schema
                    // drift the broker should have caught; fail loud.
                    anyhow::bail!(
                        "supervisor apply completed but returned no outcome"
                    );
                }
            }
        }
        tracing::info!(
            %project_id, node = place, command_id = cmd_id,
            elapsed_secs = clock.now().duration_since(started).as_secs(),
            "infrastructure apply is still running; inspect it with `weft infra status`"
        );
    }
}

#[cfg(test)]
mod infra_apply_tests {
    use super::*;
    use std::collections::VecDeque;
    use weft_broker_client::protocol::{InfraWaitApplyResponse, LifecycleOutcome};
    use weft_process::clock::FakeClock;

    struct ApplyState {
        clock: Arc<FakeClock>,
        responses: std::sync::Mutex<VecDeque<InfraWaitApplyResponse>>,
    }

    #[async_trait]
    impl InfraStateClient for ApplyState {
        async fn enqueue_apply(
            &self,
            _: uuid::Uuid,
            _: &str,
            _: Option<&weft_core::instance::InstanceId>,
            _: Value,
            _: RunId,
        ) -> anyhow::Result<i64> {
            Ok(42)
        }
        async fn wait_apply(&self, _: uuid::Uuid, id: i64, wait: Duration) -> anyhow::Result<InfraWaitApplyResponse> {
            assert_eq!(id, 42);
            assert_eq!(wait, INFRA_APPLY_REPORT_EVERY);
            self.clock.advance(Duration::from_secs(3600));
            Ok(self.responses.lock().unwrap().pop_front().expect("unexpected extra poll"))
        }
        async fn save_bake(
            &self,
            _: RunId,
            _: &str,
            _: Option<&weft_core::instance::InstanceId>,
            _: std::collections::BTreeMap<String, Value>,
        ) -> anyhow::Result<()> {
            unreachable!("an apply test saves no bake")
        }
    }

    #[tokio::test]
    async fn infrastructure_apply_waits_for_completion_even_after_hours() {
        let clock = FakeClock::new();
        let state = ApplyState { clock: clock.clone(), responses: std::sync::Mutex::new(VecDeque::from([
            InfraWaitApplyResponse { completed: false, outcome: None, outcome_message: None },
            InfraWaitApplyResponse { completed: false, outcome: None, outcome_message: None },
            InfraWaitApplyResponse { completed: true, outcome: Some(LifecycleOutcome::Succeeded), outcome_message: None },
        ])) };
        apply_via_supervisor(&state, clock.as_ref(), uuid::Uuid::nil(), "database", None, &Default::default(), RunId::nil()).await.unwrap();
        assert!(clock.elapsed() >= Duration::from_secs(3 * 3600));
        assert!(state.responses.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn infrastructure_apply_still_reports_an_actual_failure() {
        let clock = FakeClock::new();
        let state = ApplyState { clock: clock.clone(), responses: std::sync::Mutex::new(VecDeque::from([
            InfraWaitApplyResponse { completed: true, outcome: Some(LifecycleOutcome::Failed), outcome_message: Some("image cannot start".into()) },
        ])) };
        let error = apply_via_supervisor(&state, clock.as_ref(), uuid::Uuid::nil(), "database", None, &Default::default(), RunId::nil()).await.unwrap_err();
        assert!(error.to_string().contains("image cannot start"));
    }
}

// =====================================================================
//                       Layer-3 tests: bus journal pump
// =====================================================================
//
// These exercise the per-run `BusCoordinator` + `run_bus_journal_task`
// against a faked `JournalClient`. They prove the four original failure
// modes the redesign was for cannot recur:
//   1. `live_buses` does not leak (Weak refs drop after close).
//   2. The journal pump never silently drops; failure surfaces on the
//      next `send` as `SendError::JournalDegraded`.
//   3. There is no Lagged-style silent swallow of retained data: an
//      ephemeral consumer's cursor resumes at the oldest retained
//      entry; journaled consumers just lag.
//   4. Register-then-close cannot orphan a `Joined`: the log lock
//      serializes both with the `closed` flag.

#[cfg(test)]
pub(crate) mod test_journal {
    use super::*;
    use async_trait::async_trait;
    use std::sync::Mutex as StdMutex;
    use weft_journal::RunEvent;

    /// The engine rig's fake clients (`engine_test_rig::clients`), with
    /// `access_broker` as their connection desk.
    pub(crate) fn test_clients(access_broker: Arc<FakeAccessBroker>) -> EngineClients {
        EngineClients {
            access_broker,
            ..crate::run_driver::engine_test_rig::clients(Arc::new(crate::run_driver::engine_test_rig::MemJournal::default()))
        }
    }

    /// A firing's record over `journal`, its spend counted on its own.
    pub(crate) fn test_record(journal: Arc<dyn weft_journal::JournalClient>) -> RunRecord {
        RunRecord::new(journal)
    }

    /// Capturing journal client. Stores every `record_event` payload
    /// so context and bus tests can assert what was saved. `fail_count`
    /// rejects that many following writes before accepting them again.
    #[derive(Default)]
    pub(crate) struct CaptureJournal {
        pub(crate) events: StdMutex<Vec<RunEvent>>,
        pub(crate) fail_count: StdMutex<usize>,
        /// The secrets kept, by id.
        pub(crate) secrets: StdMutex<HashMap<weft_core::secret::SecretId, serde_json::Value>>,
    }
    #[async_trait]
    impl weft_journal::JournalClient for CaptureJournal {
        async fn record_event(&self, event: &RunEvent, _instance: Option<&str>) -> anyhow::Result<()> {
            {
                let mut fc = self.fail_count.lock().unwrap();
                if *fc > 0 {
                    *fc -= 1;
                    return Err(anyhow::anyhow!("simulated journal failure"));
                }
            }
            self.events.lock().unwrap().push(event.clone());
            Ok(())
        }
        /// Captures are for asserting writes; nothing reads them back.
        async fn record_page(&self, _run_id: RunId, _after: Option<i32>) -> anyhow::Result<Vec<weft_journal::JournalRow>> {
            unreachable!("a capture is never read back")
        }
        fn keep_secret(&self, value: serde_json::Value) -> weft_core::secret::SecretId {
            let id = weft_core::secret::SecretId::mint();
            self.secrets.lock().unwrap().insert(id, value);
            id
        }
        async fn reveal_secret(&self, id: weft_core::secret::SecretId) -> anyhow::Result<serde_json::Value> {
            self.secrets.lock().unwrap().get(&id).cloned().ok_or_else(|| weft_journal::secret_gone(id))
        }
    }
}

#[cfg(test)]
mod bus_pump_tests {
    use super::*;
    use super::test_journal::CaptureJournal;
    use weft_core::bus::{BusOptions, SendError};

    fn spawn_pump(
        coordinator: &Arc<BusCoordinator>,
        journal: Arc<CaptureJournal>,
        run_id: RunId,
    ) -> tokio::task::JoinHandle<()> {
        let weak = Arc::downgrade(coordinator);
        let journal_dyn: Arc<dyn weft_journal::JournalClient> = journal;
        tokio::spawn(run_bus_journal_task(weak, run_id, journal_dyn, "instance".into()))
    }

    /// Test helper: a fresh bus from `coord`, as a firing creates one,
    /// on a port of its own (a firing creates one bus per port). Unwraps
    /// the validation result; tests pass valid options. These tests
    /// exercise the journal pump / drain, not the stuck-detector, so a
    /// single synthetic node identity at root frames is sufficient.
    fn new_bus(coord: &Arc<BusCoordinator>, opts: BusOptions) -> BusHandle {
        fresh_bus(coord, opts, FiringLocation::new("test-node", Vec::new())).expect("test BusOptions cannot fail")
    }

    /// Test helper: mint a bus attributed to a specific firing
    /// at root frames, so liveness tests can drive distinct participants.
    fn new_bus_for(coord: &Arc<BusCoordinator>, node_id: &str) -> BusHandle {
        fresh_bus(coord, BusOptions::default(), FiringLocation::new(node_id, Vec::new())).expect("test BusOptions cannot fail")
    }

    /// A fresh bus created by the firing `at`, on a port no other call
    /// used.
    fn fresh_bus(coord: &Arc<BusCoordinator>, opts: BusOptions, at: FiringLocation) -> Result<BusHandle, String> {
        coord.bus_on(opts, at, &uuid::Uuid::new_v4().to_string(), Arc::new(weft_core::bus::FiringBuses::default()), false)
    }

    fn firing(node_id: &str) -> FiringLocation {
        FiringLocation::new(node_id, Vec::new())
    }

    /// A bus handle's inner as the generic wait source the tracker
    /// hooks take (the registry pins the inner Arc, so the borrowed
    /// handle's later drop is harmless).
    fn wait_src(b: &BusHandle) -> Arc<dyn weft_core::liveness::WaitSource> {
        b.inner_arc()
    }

    /// Test helper: run the production shutdown sequence, then drop
    /// the coordinator and join the pump task. Bounded by 2s so a
    /// regression fails fast instead of hanging the suite.
    async fn shutdown_and_join(coord: Arc<BusCoordinator>, pump: tokio::task::JoinHandle<()>) {
        coord.shutdown(false).await;
        drop(coord);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), pump).await;
    }

    /// Wait until `predicate` is true, re-checking after every pump
    /// drain pass: the coordinator's `drain_complete_notify` fires
    /// once per pass, which is the real "the pump wrote something"
    /// signal (no sleep-polling). The notified future is armed BEFORE
    /// each check so a pass landing between check and park cannot be a
    /// lost wake-up. Bounded by 2s so a regression fails fast.
    async fn wait_for_drained<F: FnMut() -> bool>(coord: &Arc<BusCoordinator>, mut predicate: F) {
        let drained = coord.drain_complete_notify();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let notified = drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if predicate() {
                return;
            }
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep_until(deadline) => {
                    panic!("timed out waiting for the pump to drain the expected event");
                }
            }
        }
    }

    /// A recorded run's pump starts with its first bus: a run that mints
    /// none shuts down at once with nothing written, and one that mints a
    /// bus has its rows on record by the end of `shutdown`.
    #[tokio::test]
    async fn a_recorded_runs_pump_starts_with_its_first_bus() {
        let journal = Arc::new(CaptureJournal::default());
        let quiet = BusCoordinator::recorded(crate::wait_tracker::WaitTracker::new(), uuid::Uuid::new_v4(), journal.clone(), "instance".into());
        tokio::time::timeout(std::time::Duration::from_secs(2), quiet.shutdown(false)).await.expect("no bus, nothing to wait for");
        assert!(journal.events.lock().unwrap().is_empty());

        let coord = BusCoordinator::recorded(crate::wait_tracker::WaitTracker::new(), uuid::Uuid::new_v4(), journal.clone(), "instance".into());
        let mut bus = new_bus(&coord, BusOptions::default());
        bus.register("alice").unwrap();
        drop(bus);
        tokio::time::timeout(std::time::Duration::from_secs(2), coord.shutdown(false)).await.expect("the pump drains and ends");
        let events = journal.events.lock().unwrap();
        assert!(events.iter().any(|e| matches!(e, RunEvent::BusJoined { .. })), "{events:?}");
        assert!(events.iter().any(|e| matches!(e, RunEvent::BusClosed { .. })), "{events:?}");
    }

    /// The pump journals BusJoined / BusWindow / BusClosed in offset
    /// order (membership rows flush the open window first, so the row
    /// stream never reorders against the bus log). The bus's mode is
    /// carried in the marker JSON itself.
    #[tokio::test]
    async fn pump_journals_full_lifecycle_in_offset_order() {
        let run_id = uuid::Uuid::new_v4();
        let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
        let journal = Arc::new(CaptureJournal::default());
        let pump = spawn_pump(&coord, journal.clone(), run_id);

        let mut bus = new_bus(&coord, BusOptions::default());
        bus.register("alice").unwrap();
        bus.send("hi", serde_json::json!("world")).unwrap();
        bus.close();
        // Drop the producer handle so the only Arc<BusInner> is the
        // one the coordinator pins. This matches the production
        // shutdown shape: every node task is gone before close_all.
        drop(bus);

        // 3 events: Joined + Message + Closed.
        let j = journal.clone();
        wait_for_drained(&coord, || j.events.lock().unwrap().len() >= 3).await;

        shutdown_and_join(coord, pump).await;

        let events = journal.events.lock().unwrap().clone();
        let mut joined = 0;
        let mut messages = 0;
        let mut closed = 0;
        let mut last_offset: i64 = -1;
        for ev in &events {
            match ev {
                RunEvent::BusJoined { offset, .. } => {
                    joined += 1;
                    assert!(*offset as i64 > last_offset);
                    last_offset = *offset as i64;
                }
                RunEvent::BusWindow { first_offset, last_offset: lo, .. } => {
                    messages += 1;
                    assert!(*first_offset as i64 > last_offset);
                    last_offset = *lo as i64;
                }
                RunEvent::BusClosed { offset, .. } => {
                    closed += 1;
                    assert!(*offset as i64 > last_offset);
                    last_offset = *offset as i64;
                }
                _ => {}
            }
        }
        assert!(joined >= 1, "at least one Joined journaled");
        assert!(messages >= 1, "at least one window journaled");
        assert_eq!(closed, 1, "Closed emitted at shutdown");
    }

    /// A run pausing with a journal window open flushes it at once, as a
    /// bus closing does, instead of waiting for its timer: on the paused
    /// clock, the shutdown takes no time at all and the window is on
    /// record.
    #[tokio::test(start_paused = true)]
    async fn a_pausing_run_flushes_its_open_windows_at_once() {
        let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
        let journal = Arc::new(CaptureJournal::default());
        let pump = spawn_pump(&coord, journal.clone(), uuid::Uuid::new_v4());
        let mut bus = new_bus(&coord, BusOptions::default());
        bus.register("mic").unwrap();
        bus.send("frame", serde_json::json!(1)).unwrap();
        let paused_at = tokio::time::Instant::now();
        coord.shutdown(true).await;
        assert_eq!(paused_at.elapsed(), std::time::Duration::ZERO, "no window timer waited on");
        assert!(journal.events.lock().unwrap().iter().any(|e| matches!(e, RunEvent::BusWindow { .. })), "the open window is on record");
        drop(bus);
        drop(coord);
        let _ = pump.await;
    }

    // A fast stream's window flushes when its TIME is up, without any
    // close or membership entry forcing it: two sends inside one short
    // window land as ONE BusWindow row carrying both messages, written
    // while the bus is still open. Stress-looped: the pump's deadline
    // select, the drain-notify handshake, and the multi-thread
    // scheduler race here by construction.
    weft_core::stress_test!(
        name: a_window_flushes_on_its_own_deadline,
        runs: 32,
        worker_threads: 4,
        async fn body() {
            let run_id = uuid::Uuid::new_v4();
            let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
            let journal = Arc::new(CaptureJournal::default());
            let pump = spawn_pump(&coord, journal.clone(), run_id);

            let mut bus = new_bus(
                &coord,
                BusOptions {
                    journal: weft_core::stream_journal::JournalPolicy {
                        window: weft_core::stream_journal::MIN_JOURNAL_WINDOW,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            );
            bus.register("mic").unwrap();
            bus.send("frame", serde_json::json!(1)).unwrap();
            bus.send("frame", serde_json::json!(2)).unwrap();

            // No close: only the window deadline can flush a BusWindow row.
            let j = journal.clone();
            wait_for_drained(&coord, || {
                j.events
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e, RunEvent::BusWindow { .. }))
            })
            .await;
            let events = journal.events.lock().unwrap().clone();
            let (messages, totals) = events
                .iter()
                .find_map(|e| match e {
                    RunEvent::BusWindow { messages, totals, .. } => {
                        Some((messages.clone(), totals.clone()))
                    }
                    _ => None,
                })
                .expect("a BusWindow row was journaled on the deadline");
            assert_eq!(messages.len(), 2, "both sends in one row");
            assert_eq!(
                (totals[0].from.as_str(), totals[0].msg_kind.as_str(), totals[0].count),
                ("mic", "frame", 2),
                "the rollup names the sender/kind and counts both sends"
            );
            drop(events);

            bus.close();
            drop(bus);
            shutdown_and_join(coord, pump).await;
        }
    );

    /// A bus keeps the journal window it was opened with: two messages a
    /// few short windows apart land in rows of their own, where the
    /// default one-second window would have put them in one row.
    #[tokio::test(start_paused = true)]
    async fn a_bus_keeps_the_journal_window_it_was_opened_with() {
        let rows_of = |window: std::time::Duration| async move {
            let run_id = uuid::Uuid::new_v4();
            let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
            let journal = Arc::new(CaptureJournal::default());
            let pump = spawn_pump(&coord, journal.clone(), run_id);
            let opts = BusOptions {
                journal: weft_core::stream_journal::JournalPolicy { window, ..Default::default() },
                ..Default::default()
            };
            let mut bus = new_bus(&coord, opts);
            bus.register("mic").unwrap();
            bus.send("frame", serde_json::json!(1)).unwrap();
            tokio::time::sleep(weft_core::stream_journal::MIN_JOURNAL_WINDOW * 3).await;
            bus.send("frame", serde_json::json!(2)).unwrap();
            bus.close();
            drop(bus);
            shutdown_and_join(coord, pump).await;
            let rows: Vec<usize> = journal
                .events
                .lock()
                .unwrap()
                .iter()
                .filter_map(|e| match e {
                    RunEvent::BusWindow { messages, .. } => Some(messages.len()),
                    _ => None,
                })
                .collect();
            rows
        };
        assert_eq!(rows_of(weft_core::stream_journal::MIN_JOURNAL_WINDOW).await, [1, 1], "a short window, a row each");
        assert_eq!(rows_of(weft_core::stream_journal::DEFAULT_JOURNAL_WINDOW).await, [2], "the default, one row for both");
    }

    /// A journal window out of range is refused when the bus is opened,
    /// naming the range.
    #[tokio::test]
    async fn a_journal_window_out_of_range_is_refused_at_open() {
        let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
        let opts = BusOptions {
            journal: weft_core::stream_journal::JournalPolicy {
                window: std::time::Duration::from_millis(10),
                ..Default::default()
            },
            ..Default::default()
        };
        let why = fresh_bus(&coord, opts, FiringLocation::new("test-node", Vec::new())).expect_err("too short a window");
        assert!(why.contains("between 100 and 60000 ms"), "{why}");
    }

    /// On a journal write failure, the affected bus is marked
    /// `journal_degraded`; the next `send` returns
    /// `SendError::JournalDegraded`. The pump's next SUCCESSFUL batch
    /// clears the flag on its own, after which sends return `Ok`.
    #[tokio::test]
    async fn pump_failure_surfaces_journal_degraded_on_next_send() {
        let run_id = uuid::Uuid::new_v4();
        let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
        let journal = Arc::new(CaptureJournal::default());
        let pump = spawn_pump(&coord, journal.clone(), run_id);

        let mut bus = new_bus(&coord, BusOptions::default());
        bus.register("alice").unwrap();
        // Inject a failure on the next journal write the pump tries
        // (which will be the bus's creation): the bus is degraded, and
        // none of its rows go before its creation does.
        *journal.fail_count.lock().unwrap() = 1;
        // Send something so the pump wakes and processes the tail.
        // The send itself succeeds (it's an in-RAM append); the pump
        // then fails to journal the entries and marks the bus.
        let _ = bus.send("warm", serde_json::json!("up"));
        let live_buses = coord.live_bus_inners();
        let bus_inner = live_buses[0].upgrade().unwrap();
        wait_for_drained(&coord, || bus_inner.is_journal_degraded()).await;
        // The next send sees the flag and errors loud.
        let err = bus.send("late", serde_json::json!("x"));
        assert!(matches!(err, Err(SendError::JournalDegraded(_))), "got {err:?}");

        // Recovery is the pump's own retry: a fresh append wakes it
        // (a rejected send appends nothing, so a second participant's
        // register provides the wake), the buffered tail now writes
        // successfully, the ack clears the flag, and sends resume.
        let mut bob = coord.lookup_bus(&bus.marker(), firing("bob"), Arc::new(weft_core::bus::FiringBuses::default())).unwrap();
        bob.register("bob").unwrap();
        wait_for_drained(&coord, || !bus_inner.is_journal_degraded()).await;
        assert!(bus.send("ok", serde_json::json!("y")).is_ok());

        // Shutdown cleanly.
        bus.close();
        drop(bob);
        drop(bus);
        shutdown_and_join(coord, pump).await;
    }

    // Ephemeral bus: the journaled window carries NO message payloads
    // (an empty `messages` list) and a totals rollup with a real byte
    // count. Payload bytes never leave the producer's RAM.
    // Stress-looped: the close-forces-flush ordering and the
    // drain-notify handshake race under the multi-thread scheduler.
    weft_core::stress_test!(
        name: ephemeral_bus_journal_carries_only_metadata_stub,
        runs: 32,
        worker_threads: 4,
        async fn body() {
            let run_id = uuid::Uuid::new_v4();
            let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
            let journal = Arc::new(CaptureJournal::default());
            let pump = spawn_pump(&coord, journal.clone(), run_id);

            let mut bus = new_bus(
                &coord,
                BusOptions {
                    journal: weft_core::stream_journal::JournalPolicy::ephemeral(),
                    window: Some(4),
                    ..Default::default()
                },
            );
            bus.register("camera").unwrap();
            bus.send("frame", serde_json::json!({"px": "AAAA"})).unwrap();
            bus.close();
            drop(bus);

            // The Closed membership row is the LAST thing the pump ships
            // for this bus (any open window flushes first, in offset
            // order), so its presence proves the window row landed too.
            let j = journal.clone();
            wait_for_drained(&coord, || {
                j.events
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e, RunEvent::BusClosed { .. }))
            })
            .await;

            shutdown_and_join(coord, pump).await;

            let events = journal.events.lock().unwrap().clone();
            let (messages, totals) = events
                .iter()
                .find_map(|e| match e {
                    RunEvent::BusWindow { messages, totals, .. } => {
                        Some((messages.clone(), totals.clone()))
                    }
                    _ => None,
                })
                .expect("BusWindow journaled");
            assert!(messages.is_empty(), "ephemeral windows carry no payloads");
            assert_eq!(totals.len(), 1);
            assert_eq!((totals[0].from.as_str(), totals[0].msg_kind.as_str()), ("camera", "frame"));
            assert_eq!(totals[0].count, 1);
            assert!(totals[0].bytes > 0, "byte rollup must be populated");
        }
    );

    /// Once every participant handle drops AND `coord.shutdown()`
    /// releases the coordinator's `Arc<BusInner>` refs, the bus's
    /// `Weak<BusInner>` refs in the registry fail to upgrade. This is
    /// the no-leak property: a fully-closed bus is freed.
    #[tokio::test]
    async fn weak_only_registry_collects_bus_when_handles_drop() {
        let run_id = uuid::Uuid::new_v4();
        let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
        let journal = Arc::new(CaptureJournal::default());
        let pump = spawn_pump(&coord, journal.clone(), run_id);

        let weak_after_drop = {
            let bus = new_bus(&coord, BusOptions::default());
            let weak = std::sync::Arc::downgrade(&bus.inner_arc());
            bus.close();
            drop(bus);
            weak
        };
        // Snapshot the weak ref BEFORE shutdown so we can verify
        // post-shutdown collection. shutdown() drains then releases
        // the coordinator's Arc; no other Arc remains.
        coord.shutdown(false).await;
        drop(coord);
        assert!(
            weak_after_drop.upgrade().is_none(),
            "weak ref should fail to upgrade after shutdown + handle drop"
        );

        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), pump).await;
    }

    /// Backstop: if the coordinator is dropped WITHOUT calling
    /// `shutdown()` (e.g. a panic unwind in the loop driver), the
    /// pump must still exit cleanly. The mechanism: `Drop for
    /// BusCoordinator` sets `pump_should_exit` AND fires
    /// `journal_pump_notify`. The pump's parked `notified.await`
    /// returns; on the next iteration `coordinator.upgrade()` is
    /// None and the None-branch sets `should_exit = true`; the pump
    /// returns. Without the Drop firing the notify, the pump would
    /// stay parked forever even though the upgrade would correctly
    /// return None.
    #[tokio::test]
    async fn pump_exits_when_coordinator_dropped_without_shutdown() {
        let run_id = uuid::Uuid::new_v4();
        let coord = BusCoordinator::new(crate::wait_tracker::WaitTracker::new());
        let journal = Arc::new(CaptureJournal::default());
        let pump = spawn_pump(&coord, journal.clone(), run_id);
        // Briefly let the pump start its first iteration so it has
        // observed the live coordinator at least once.
        tokio::task::yield_now().await;
        // Drop the coordinator directly. No shutdown call. The
        // `Drop for BusCoordinator` impl fires the pump notify and
        // sets the exit flag; the pump's notified.await wakes, the
        // next iteration's upgrade returns None, the pump exits.
        drop(coord);
        // Bound the wait so a regression (orphaned pump) fails fast
        // instead of hanging the suite.
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), pump).await;
        assert!(
            outcome.is_ok(),
            "pump must exit within 2s when coordinator is dropped without shutdown"
        );
    }

    // ───────────────────────────────────────────────────────────────
    // Bus-integrated liveness checks: the tracker's own decision logic
    // is unit-tested in `crate::wait_tracker` against a fake source;
    // the tests here pin the BUS side of the contract (the append
    // generation the bus reports, the registry interplay), driving the
    // same hooks the wait loops fire via WaitGuard.
    // ───────────────────────────────────────────────────────────────

    /// The run-owned tracker plus a coordinator wired to it,
    /// mirroring the driver's construction order.
    fn coord_with_tracker() -> (Arc<crate::wait_tracker::WaitTracker>, Arc<BusCoordinator>) {
        let waits = crate::wait_tracker::WaitTracker::new();
        (waits.clone(), BusCoordinator::new(waits))
    }

    fn in_flight(locs: &[&FiringLocation]) -> std::collections::HashSet<FiringLocation> {
        locs.iter().map(|l| (*l).clone()).collect()
    }

    /// A node woken by a send but still unpolled reads as BEHIND its
    /// bus's generation, so it is excluded from the parked-caught-up set
    /// and the close is suppressed. Model it: the node parked at
    /// generation 0, then an append bumped the bus to generation 1
    /// WITHOUT the node re-observing. `deadlock_provable` reads the
    /// bus's settled generation (1) > observed (0) -> not caught up.
    #[test]
    fn parked_node_behind_generation_is_not_deadlock() {
        let (waits, coord) = coord_with_tracker();
        // The sender is a DIFFERENT node 'b' (not the waiter), so the
        // test models a real two-party exchange, not a node sending to
        // itself.
        let mut producer = new_bus_for(&coord, "b");
        let bus = wait_src(&producer);
        let a = firing("a");
        let w = waits.enter_wait(&a, &bus, false);
        waits.observed(&a, w); // generation 0
        waits.parked(&a, w);
        // A message lands (generation bumps) but 'a' has not re-observed.
        producer.register("producer").unwrap();
        producer.send("m", serde_json::json!(1)).unwrap();
        assert!(
            !waits.deadlock_provable(&in_flight(&[&a])),
            "parked node behind the bus generation has unconsumed input: alive"
        );
        // After re-observing the new generation and re-parking, it is a
        // deadlock again (nothing further will arrive).
        waits.observed(&a, w);
        waits.parked(&a, w);
        assert!(
            waits.deadlock_provable(&in_flight(&[&a])),
            "re-observed and re-parked at the current generation: deadlock"
        );
    }

    /// A node parked on TWO buses is deadlocked only if NEITHER bus has an
    /// unconsumed append: `deadlock_provable` checks EVERY wait's bus
    /// generation, not just one. Pins the multi-wait phase-2 scan: park
    /// caught-up on bus X, then append to bus Y; the node is alive
    /// because its Y-wait is behind.
    #[test]
    fn node_parked_on_two_buses_alive_if_either_has_unconsumed() {
        let (waits, coord) = coord_with_tracker();
        let bus_x = wait_src(&new_bus_for(&coord, "a"));
        let mut producer_y = new_bus_for(&coord, "b");
        let bus_y = wait_src(&producer_y);
        let a = firing("a");
        let wx = waits.enter_wait(&a, &bus_x, false);
        let wy = waits.enter_wait(&a, &bus_y, false);
        // Both waits parked, both caught up at generation 0.
        waits.observed(&a, wx);
        waits.parked(&a, wx);
        waits.observed(&a, wy);
        waits.parked(&a, wy);
        assert!(waits.deadlock_provable(&in_flight(&[&a])), "both waits caught up: deadlock");
        // An append on bus Y (not yet observed by the Y-wait) revives the
        // node even though its X-wait is still caught up.
        producer_y.register("producer").unwrap();
        producer_y.send("m", serde_json::json!(1)).unwrap();
        assert!(
            !waits.deadlock_provable(&in_flight(&[&a])),
            "the Y-wait is behind its bus: the node has unconsumed input, alive"
        );
    }

    /// Dropping a REGISTERED handle after the bus is closed must not
    /// panic or leak. The Drop path takes the registration and bails on
    /// the closed bus; with the inert participant ref-count removed,
    /// there is no `leave` to mis-pair. The node's liveness entry (if
    /// any) is governed solely by its waits. Pins that a registered
    /// handle outliving close is harmless.
    #[test]
    fn registered_handle_drop_after_close_is_clean() {
        let (waits, coord) = coord_with_tracker();
        let mut bus = new_bus_for(&coord, "a");
        bus.register("a").unwrap();
        coord.close_all(weft_core::bus::StreamEnd::Finished);
        // No liveness entry was ever created (the node never entered a
        // wait), and dropping the registered handle on a closed bus must
        // not panic.
        assert_eq!(waits.nodes_len(), 0);
        drop(bus);
        assert_eq!(waits.nodes_len(), 0, "no ghost entry from a post-close drop");
    }

    /// Parallel-loop lanes: the SAME node body running at two different
    /// loop frames is two DISTINCT participants, keyed by `(node_id,
    /// frames)`. One lane deadlocked while the other is still computing
    /// must NOT close the buses. A node-id-only key would conflate the
    /// lanes into one entry and the second-half count (`== 2`) would
    /// fail, so this catches a frames-ignoring regression.
    #[test]
    fn parallel_loop_lanes_are_independent_participants() {
        use weft_core::frames::Frame;
        let (waits, coord) = coord_with_tracker();
        // Both lanes share a node id "worker" but differ in frame index.
        let lane0 = FiringLocation::new("worker", vec![Frame::Loop { index: 0 }]);
        let lane1 = FiringLocation::new("worker", vec![Frame::Loop { index: 1 }]);
        let bus0 = wait_src(&fresh_bus(&coord, BusOptions::default(), lane0.clone()).unwrap());
        let bus1 = wait_src(&fresh_bus(&coord, BusOptions::default(), lane1.clone()).unwrap());
        // Lane 0 parks (deadlocked). Lane 1 is an in-flight task still
        // computing (no wait yet).
        let w0 = waits.enter_wait(&lane0, &bus0, false);
        waits.observed(&lane0, w0);
        waits.parked(&lane0, w0);
        assert_eq!(
            waits.nodes_len(),
            1,
            "lanes are distinct entries: only lane 0 has parked"
        );
        assert!(
            !waits.deadlock_provable(&in_flight(&[&lane0, &lane1])),
            "lane 1 still computing keeps the buses alive"
        );
        // Lane 1 parks too: now both lanes are stuck. If frames were
        // ignored, lane1's enter_wait would land on lane0's entry and
        // parked_nodes_count would read 1, failing this assert.
        let w1 = waits.enter_wait(&lane1, &bus1, false);
        waits.observed(&lane1, w1);
        waits.parked(&lane1, w1);
        assert_eq!(waits.parked_nodes_count(), 2, "two distinct parked lanes");
        assert!(
            waits.deadlock_provable(&in_flight(&[&lane0, &lane1])),
            "both lanes parked and caught up on their own buses: deadlock"
        );
    }
}


/// The endpoint-address wait: an infra address is handed to a node
/// only once something answers on it.
///
/// No sockets here. Whether a dead port is REFUSED or silently
/// dropped is the host's choice, and a test that binds one is really
/// testing the machine it runs on. The dialling is a parameter
/// precisely so these can drive it.
#[cfg(test)]
mod endpoint_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use weft_core::CancellationFlag;
    use weft_process::clock::FakeClock;

    /// A sink the tests ignore. The one test that cares about
    /// breadcrumbs collects them instead.
    fn say(_: String) {}

    /// The gap this covers is real: an address that is not routable
    /// YET must be waited out, and the wait must end the moment
    /// something answers there.
    #[tokio::test]
    async fn an_endpoint_is_held_back_until_something_answers_on_it() {
        let attempts = AtomicUsize::new(0);
        let clock = FakeClock::new();
        let cancel = CancellationFlag::new();
        super::wait_until_answering("db.svc:5432", clock.as_ref(), &cancel, "sql", &say, |_| async {
            // Refused twice, exactly like a workload still booting,
            // then answering.
            match attempts.fetch_add(1, Ordering::SeqCst) {
                0 | 1 => Err("connection refused".to_string()),
                _ => Ok(()),
            }
        })
        .await
        .expect("the wait ends when the address starts answering");
        assert_eq!(attempts.load(Ordering::SeqCst), 3, "it stopped the moment it got an answer");
    }

    /// A workload that takes a long time to boot is WAITED for, not
    /// failed. There is no bound to hit: the address is handed out as
    /// soon as the infra is applied, so what this waits on is the
    /// user's own container starting, and no number is the right
    /// number to give up at.
    #[tokio::test]
    async fn a_slow_workload_is_waited_for_however_long_it_takes() {
        let attempts = AtomicUsize::new(0);
        let clock = FakeClock::new();
        let cancel = CancellationFlag::new();
        // Far past any deadline this used to have.
        let slow = 10_000;
        super::wait_until_answering("db.svc:5432", clock.as_ref(), &cancel, "sql", &say, |_| async {
            if attempts.fetch_add(1, Ordering::SeqCst) < slow {
                Err("connection refused".to_string())
            } else {
                Ok(())
            }
        })
        .await
        .expect("a slow boot is not a failure");
        assert_eq!(attempts.load(Ordering::SeqCst), slow + 1);
    }

    /// Stopping the run ends the wait. That is the way out of a
    /// workload that never comes up, and why not having a deadline is
    /// safe rather than a hang.
    #[tokio::test]
    async fn cancelling_the_run_ends_the_wait() {
        let clock = FakeClock::new();
        let cancel = Arc::new(CancellationFlag::new());
        let armed = cancel.clone();
        let attempts = AtomicUsize::new(0);
        let last = super::wait_until_answering(
            "db.svc:5432",
            clock.as_ref(),
            &cancel,
            "sql",
            &say,
            |_| {
                // Cancelled while the very first attempt is in flight,
                // exactly as `weft stop` would.
                armed.cancel_because(weft_core::run::CancelCause::User);
                attempts.fetch_add(1, Ordering::SeqCst);
                async { Err("connection refused".to_string()) }
            },
        )
        .await
        .expect_err("a cancelled wait gives up");
        assert_eq!(last, "connection refused", "and says what it last saw");
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "without trying again");
    }

    /// A wait that is taking a while SAYS SO, on the node's own
    /// output, naming how long it has waited and the way out. A silent
    /// stall is the thing a user cannot act on.
    #[tokio::test]
    async fn a_long_wait_says_where_it_has_got_to() {
        let clock = FakeClock::new();
        let cancel = CancellationFlag::new();
        let said = std::sync::Mutex::new(Vec::<String>::new());
        let attempts = AtomicUsize::new(0);
        // Long enough to cross the breadcrumb interval several times.
        let slow = 1_000;
        super::wait_until_answering(
            "db.svc:5432",
            clock.as_ref(),
            &cancel,
            "endpoint 'sql'",
            &|line: String| said.lock().expect("said").push(line),
            |_| async {
                if attempts.fetch_add(1, Ordering::SeqCst) < slow {
                    Err("connection refused".to_string())
                } else {
                    Ok(())
                }
            },
        )
        .await
        .expect("a slow boot is not a failure");

        let said = said.into_inner().expect("said");
        assert!(!said.is_empty(), "a long wait must not be silent");
        let first = &said[0];
        assert!(first.contains("endpoint 'sql'"), "it names the endpoint: {first}");
        assert!(first.contains("db.svc:5432"), "and the address: {first}");
        assert!(first.contains("weft stop"), "and the way out: {first}");
    }
}

/// The calls a node owes when it ends (`RunnerHandle::after_node`,
/// `crate::end_calls`), against a provider that records what it is sent.
#[cfg(test)]
mod end_call_tests {
    use super::test_journal::{test_clients, CaptureJournal};
    use super::*;
    use weft_core::signal::CancelCall;

    /// A provider answering every call with `status` and `body`, keeping
    /// each call's verb and path.
    async fn provider(status: u16, body: &'static str) -> (String, Arc<std::sync::Mutex<Vec<(String, String)>>>) {
        let calls: Arc<std::sync::Mutex<Vec<(String, String)>>> = Arc::default();
        let seen = calls.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new().fallback(move |method: axum::http::Method, uri: axum::http::Uri| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push((method.to_string(), uri.path().to_string()));
                (axum::http::StatusCode::from_u16(status).unwrap(), body)
            }
        });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), calls)
    }

    /// A firing of node `node-x` of a run whose record is `journal` and
    /// whose owed calls start as `owed`, with the connection `conn`.
    fn firing(journal: Arc<CaptureJournal>, owed: weft_journal::OwedCalls, cancellation: Arc<CancellationFlag>) -> RunnerHandle {
        let broker = FakeAccessBroker::new();
        broker.set_bearer_connection("conn", "secret-key");
        let record = RunRecord { owed: Arc::new(std::sync::Mutex::new(owed)), ..RunRecord::new(journal) };
        RunnerHandle::new(
            uuid::Uuid::nil(),
            uuid::Uuid::nil(),
            "node-x".into(),
            "node-x".into(),
            "TestNode".into(),
            weft_core::frames::LoopFrames::default(),
            test_clients(broker),
            record,
            None,
            "instance-1".into(),
            "tenant-1".into(),
            cancellation,
            crate::wait_tracker::WaitTracker::new(),
            BusCoordinator::new(crate::wait_tracker::WaitTracker::new()),
            Default::default(),
            Default::default(),
            std::collections::HashSet::new(),
        )
    }

    fn conn() -> Option<weft_core::primitive::AccessRef> {
        Some(weft_core::primitive::AccessRef { id: "conn".into(), service: "provider".into(), required_values: Vec::new() })
    }

    fn kinds(journal: &CaptureJournal) -> Vec<&'static str> {
        journal.events.lock().unwrap().iter().map(RunEvent::kind_str).collect()
    }

    /// A call sent however the node ends goes once when it ends without a
    /// cancel (returned, failed, skipped, gave up a wait: the firing's
    /// end is the same settle), through the node's connection; a
    /// cancel-only one does not. Registered twice, it is on the record
    /// once, and the settlement goes on the record after it.
    #[tokio::test]
    async fn an_always_call_goes_once_when_the_node_ends() {
        let (base, calls) = provider(204, "").await;
        let journal = Arc::new(CaptureJournal::default());
        let handle = firing(journal.clone(), Default::default(), CancellationFlag::new_arc());
        let upload = CancelCall::delete(format!("{base}/uploads/1")).always();
        handle.after_node(upload.clone(), conn()).await.unwrap();
        handle.after_node(upload, conn()).await.unwrap();
        handle.after_node(CancelCall::put(format!("{base}/jobs/2/cancel")), conn()).await.unwrap();
        assert_eq!(kinds(&journal), vec!["end_call_owed", "end_call_owed"], "the same call is owed once");

        handle.settle_end_calls().await;
        assert_eq!(*calls.lock().unwrap(), vec![("DELETE".to_string(), "/uploads/1".to_string())]);
        assert_eq!(kinds(&journal).last(), Some(&"end_calls_settled"));
        handle.settle_end_calls().await;
        assert_eq!(calls.lock().unwrap().len(), 1, "sent once");
    }

    /// A firing its run's cancel ends sends both its cancel-only and its
    /// always calls.
    #[tokio::test]
    async fn every_call_goes_when_the_run_is_cancelled() {
        let (base, calls) = provider(200, "").await;
        let cancellation = CancellationFlag::new_arc();
        let handle = firing(Arc::new(CaptureJournal::default()), Default::default(), cancellation.clone());
        handle.after_node(CancelCall::delete(format!("{base}/uploads/1")).always(), conn()).await.unwrap();
        handle.after_node(CancelCall::put(format!("{base}/jobs/2/cancel")), None).await.unwrap();
        cancellation.cancel_because(weft_core::run::CancelCause::User);
        handle.settle_end_calls().await;
        assert_eq!(
            *calls.lock().unwrap(),
            vec![("DELETE".to_string(), "/uploads/1".to_string()), ("PUT".to_string(), "/jobs/2/cancel".to_string())]
        );
    }

    /// A refusal shows on the node's log, quoting what the provider said;
    /// a 404 is the thing gone already, and done.
    #[tokio::test]
    async fn a_refusal_shows_on_the_nodes_log_and_a_404_is_done() {
        let (refusing, _) = provider(403, r#"{"error": {"message": "the key cannot delete uploads"}}"#).await;
        let journal = Arc::new(CaptureJournal::default());
        let handle = firing(journal.clone(), Default::default(), CancellationFlag::new_arc());
        handle.after_node(CancelCall::delete(format!("{refusing}/uploads/1")).always(), conn()).await.unwrap();
        handle.settle_end_calls().await;
        let logged: Vec<String> = journal
            .events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                RunEvent::LogLine { node_id, level, message, .. } if node_id == "node-x" && level == "error" => Some(message.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert!(logged[0].contains("403") && logged[0].contains("the key cannot delete uploads"), "{}", logged[0]);

        let (gone, calls) = provider(404, "not found").await;
        let journal = Arc::new(CaptureJournal::default());
        let handle = firing(journal.clone(), Default::default(), CancellationFlag::new_arc());
        handle.after_node(CancelCall::delete(format!("{gone}/uploads/1")).always(), conn()).await.unwrap();
        handle.settle_end_calls().await;
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert!(!kinds(&journal).contains(&"log_line"), "a 404 is done");
    }

    /// A worker that picks the run up after a crash reads what the firing
    /// owed off its record (the claim fills the run's book from it), and
    /// sends it when the firing ends there; the body run again that
    /// registers the same call writes nothing more.
    #[tokio::test]
    async fn a_call_owed_before_a_crash_goes_from_the_next_worker() {
        let (base, calls) = provider(204, "").await;
        let upload = CancelCall::delete(format!("{base}/uploads/1")).always();
        let record = [
            RunEvent::NodeStarted { run_id: uuid::Uuid::nil(), node_id: "node-x".into(), frames: Vec::new(), at_unix: 1 },
            RunEvent::EndCallOwed { run_id: uuid::Uuid::nil(), node_id: "node-x".into(), frames: Vec::new(), call: upload.clone(), access: conn(), at_unix: 2 },
        ];
        let journal = Arc::new(CaptureJournal::default());
        let resumed = firing(journal.clone(), weft_journal::OwedCalls::of_record(&record), CancellationFlag::new_arc());
        resumed.after_node(upload, conn()).await.unwrap();
        assert!(kinds(&journal).is_empty(), "already owed");
        resumed.settle_end_calls().await;
        assert_eq!(*calls.lock().unwrap(), vec![("DELETE".to_string(), "/uploads/1".to_string())]);
    }
}
