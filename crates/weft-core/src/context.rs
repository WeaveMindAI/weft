use std::collections::HashMap;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::cancellation::CancellationFlag;
use crate::error::{WeftError, WeftResult};
use crate::frames::LoopFrames;
use crate::primitive::SignalSpec;
use crate::tag::StopSelf;
use crate::weft_type::WeftType;
use crate::RunId;

pub use crate::primitive::Phase;

pub(crate) mod kept;
mod program_calls;
mod pure;
pub use kept::{kept_twice, HarnessRead, Holding, Kept, OnceStarted, PausePoint, Places, Point, SaveAt, StateRead};
pub use program_calls::{
    AllInfraCalls, BuildCalls, CodeCalls, ConnectionCalls, CostQuery, FileEdit, InfraCalls, InstanceConnections, InstanceTokens, InstanceValueCalls, ProjectCalls, RunCalls, RunQuery, TokenCalls,
    TriggerCalls, ValueCalls,
};
pub use program_calls::{Activate, Declare, ProjectList, Remove, Resync};
pub use program_calls::{RunByIdCalls, RunEventsQuery};
pub use program_calls::{FrontendAdd, FrontendCalls, OneFrontend, PickCalls, PickChange, WorkerCalls};


/// How long a node's provider work may take, unless it says otherwise
/// ([`RunContext::open_within`]). Generous for a normal API
/// call (including a stream and its cost resolution), short enough that an
/// access left behind by a crashed worker goes stale the same quarter hour.
pub const DEFAULT_PROVIDER_WINDOW: std::time::Duration = std::time::Duration::from_secs(15 * 60);

/// How a refusal from [`RunContext::reveal_in`] names what it revealed:
/// the value (`what`), and what the program declares to fix it
/// (`declare`).
#[derive(Clone, Copy)]
struct Revealing<'a> {
    what: &'a str,
    declare: &'a str,
}

/// The per-run context handed to a node body (`Node::run` /
/// `Node::setup_trigger`). Exposes the language's primitive surface
/// (`keep` for the state a node carries across a pause, `open`/`client`
/// for calls on a connection, `log`) plus the two named-value bags
/// (`ctx.inputs` / `ctx.wake`).
///
/// RunContext is constructed by the engine (inside the user's
/// compiled binary) and passed to each node invocation. It holds an
/// `Arc<dyn ContextHandle>` which abstracts the actual runtime
/// implementation; the engine provides a concrete handle, but the
/// trait allows alternative implementations for testing.
#[derive(Clone)]
pub struct RunContext {
    pub project_id: uuid::Uuid,
    pub node_id: String,
    pub node_type: String,
    /// The node's user-facing label (the title shown at the top of
    /// the node in the editor). `None` when the user hasn't named
    /// the node; runtime callers decide whether to fall back to
    /// node_id or omit the label entirely.
    pub node_label: Option<String>,
    pub run_id: RunId,
    pub frames: LoopFrames,
    /// Which instance this run is for: the one whatever started it
    /// named, or `None` for a run for no instance in particular. Read it
    /// through [`Self::instance`].
    instance: Option<crate::instance::InstanceId>,
    /// The node's INPUTS this firing, one bag: wired pulse values,
    /// braces/assignment literals from the `.weft` body, and declared
    /// defaults for anything still absent. However an input got its
    /// value, the node reads it here. Precedence: wire/literal >
    /// default. No name is special: an object wired to an input arrives
    /// as that object.
    pub inputs: ValueBag,
    /// The fire event's payload fields (the HTTP body for a webhook,
    /// the SSE event JSON for a feed, the form submission, the timer
    /// info for a scheduled tick). Populated only when this node is the
    /// FIRING trigger of the run; empty everywhere else. A
    /// non-object payload has no named fields; the whole-record read
    /// ([`ValueBag::object`]) fails loud on it.
    pub wake: ValueBag,
    /// Which phase of the program's life this run is: read through
    /// [`Self::is_setup`].
    phase: Phase,
    pub(crate) handle: Arc<dyn ContextHandle>,
}

/// A producer's bus that is not open yet ([`RunContext::pending_bus`]).
pub struct PendingBus<'c> {
    ctx: &'c RunContext,
    port: String,
    opts: crate::bus::BusOptions,
    name: String,
    bus: Option<crate::bus::BusHandle>,
}

impl PendingBus<'_> {
    /// The bus, opened by this call when it is the first
    /// ([`RunContext::open_bus`]): its marker goes out and its readers
    /// start. Call it when the first piece is in hand.
    pub async fn open(&mut self) -> WeftResult<&crate::bus::BusHandle> {
        if self.bus.is_none() {
            self.bus = Some(self.ctx.open_bus(&self.port, self.opts.clone(), &self.name).await?);
        }
        Ok(self.bus.as_ref().expect("opened above"))
    }

    /// The bus if it is open, `None` before the first piece.
    pub fn opened(&self) -> Option<&crate::bus::BusHandle> {
        self.bus.as_ref()
    }
}

pub use crate::node::ERROR_PORT;

/// The message a failed body hands to [`ERROR_PORT`] if it is caught,
/// or `None` for a failure that is never caught. An outcome of the
/// firing (a [`WeftError::NodeFailed`], a [`WeftError::Temporary`], a [`WeftError::FileGone`], a [`WeftError::Runtime`], a
/// wait it gave up, [`WeftError::WaitGaveUp`], or a need the machine
/// lost since the program was checked, [`WeftError::NeedMissing`]) may
/// be caught; a bad config, input or type, a suspension and a cancel
/// never are: those are the program's own shape or the runtime's
/// control flow, never an outcome to route around. A failure that
/// never came from a body (a panic, an infra apply that failed) is not
/// a `WeftError` and never passes through here: the engine decides its
/// catchable message itself where it builds the failed outcome
/// (`weft-engine` `run_driver.rs`, `note_task_joined` and the
/// infra apply), and `handle_node_failure` routes it like any other.
pub fn catchable_message(error: &WeftError) -> Option<String> {
    match error {
        WeftError::NodeFailed(message)
        | WeftError::FileGone(message)
        | WeftError::WaitGaveUp(message)
        | WeftError::Temporary { message, .. } => Some(message.clone()),
        WeftError::Runtime(error) => Some(format!("{error:#}")),
        WeftError::NeedMissing(_) => Some(error.to_string()),
        WeftError::Config(_)
        | WeftError::Input(_)
        | WeftError::Type(_)
        | WeftError::Suspended { .. }
        | WeftError::Suspension(_)
        | WeftError::WaitSkipped(_)
        | WeftError::Cancelled => None,
    }
}

/// What a failed body of node `node` (of type `node_type`) says to the
/// person: the error's own words, except a need of its own the node found
/// missing ([`WeftError::NeedMissing`]), said with the node's type and the
/// way to meet it where its worker gets its needs from
/// (`crate::needs::missing_at_run`).
pub fn failure_message(error: &WeftError, node_type: &str, node: &str, needs_from: crate::needs::NeedsFrom) -> String {
    match error {
        WeftError::NeedMissing(need) => crate::needs::missing_at_run(node_type, node, need, needs_from),
        other => other.to_string(),
    }
}

/// A failed body of node `node` (of type `node_type`) in words: what the
/// run records ([`failure_message`]) and, when it may be caught
/// ([`catchable_message`]), what [`ERROR_PORT`] gets. A missing need is
/// caught in the words the run would record, so a program that passes it
/// on keeps the node's type and the way to meet it.
pub fn node_failure(error: &WeftError, node_type: &str, node: &str, needs_from: crate::needs::NeedsFrom) -> (String, Option<String>) {
    let message = failure_message(error, node_type, node, needs_from);
    let catchable = match error {
        WeftError::NeedMissing(_) => Some(message.clone()),
        other => catchable_message(other),
    };
    (message, catchable)
}

/// Whether a failure goes to [`ERROR_PORT`] instead of stopping the
/// run, and with what message: only when the node's `_error` output is
/// wired (a caught failure nobody reads would be silent), the firing has
/// no stream open (a bus or a generator something already went out on:
/// its readers already hold part of it, so it ends failed instead, and a
/// second answer from a branch gated on `_error` would race the first),
/// and the failure is catchable
/// ([`catchable_message`]). The one decision, read by the engine's
/// failure path and by the node-test rigs alike.
pub fn caught_failure(catchable: Option<String>, opened_a_stream: bool, error_wired: bool) -> Option<String> {
    catchable.filter(|_| error_wired && !opened_a_stream)
}

/// Register `name` on `bus` for a body, a refusal failing the node with
/// the name and why.
fn registered_as(bus: &mut crate::bus::BusHandle, name: &str) -> WeftResult<()> {
    bus.register(name).map_err(|e| WeftError::NodeFailed(format!("register '{name}' on the bus: {e}")))
}

/// Waiting out another write of the same file: short and growing
/// pauses, and a line in the node's log every minute so a wait that
/// does not end reads as one. It ends when that write does; one whose
/// worker went away is cleared by the storage sweep within the hour.
struct BusyWait<'k> {
    key: &'k str,
    started: std::time::Instant,
    pause: std::time::Duration,
    told_at: std::time::Duration,
}

impl<'k> BusyWait<'k> {
    const FIRST_PAUSE: std::time::Duration = std::time::Duration::from_millis(50);
    const LONGEST_PAUSE: std::time::Duration = std::time::Duration::from_secs(2);
    const TELL_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

    fn new(key: &'k str) -> Self {
        Self { key, started: std::time::Instant::now(), pause: Self::FIRST_PAUSE, told_at: std::time::Duration::ZERO }
    }

    async fn wait(&mut self, handle: &Arc<dyn ContextHandle>) -> WeftResult<()> {
        tokio::time::sleep(self.pause).await;
        self.pause = (self.pause * 2).min(Self::LONGEST_PAUSE);
        let waited = self.started.elapsed();
        if waited >= self.told_at + Self::TELL_EVERY {
            self.told_at = waited;
            handle
                .log(
                    LogLevel::Warn,
                    format!(
                        "still waiting for another write of '{}' to finish ({}s so far)",
                        self.key,
                        waited.as_secs()
                    ),
                )
                .await?;
        }
        Ok(())
    }
}

impl RunContext {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        project_id: uuid::Uuid,
        node_id: String,
        node_type: String,
        node_label: Option<String>,
        run_id: RunId,
        frames: LoopFrames,
        instance: Option<crate::instance::InstanceId>,
        inputs: ValueBag,
        phase: Phase,
        handle: Arc<dyn ContextHandle>,
    ) -> Self {
        let wake = ValueBag::wake(handle.wake_payload());
        Self {
            project_id, node_id, node_type, node_label, run_id, frames, instance,
            inputs, wake, phase, handle,
        }
    }

    /// The same context for a node whose metadata says `features.pure`:
    /// every call that reaches outside the run fails, naming the flag
    /// (`context::pure`). Whoever runs a body marks its context when its
    /// node is pure, a run and a node test alike, so a wrong flag fails
    /// in both at the same call.
    pub fn marked_pure(mut self, pure: bool) -> Self {
        if pure {
            self.handle = Arc::new(pure::PureHandle { inner: self.handle, node_id: self.node_id.clone() });
        }
        self
    }

    /// Which instance this run is for: the one whatever started it named
    /// (a firing through an instance's own infra, an instance token, the
    /// `Weft-Instance` header on a gated route, `weft run --instance`),
    /// or `None` for a run for no instance in particular (a cron, an
    /// admin route). A node that needs one says so with its own error;
    /// the runtime has already refused a run that reaches a per-instance
    /// node without one.
    pub fn instance(&self) -> Option<&crate::instance::InstanceId> {
        self.instance.as_ref()
    }

    /// This firing's place in the run, as one opaque text: the same every
    /// time this body runs again (on a resume after a pause, or after a
    /// crash), and different on every loop iteration, at every call site
    /// of an included file, and in every other run (a run again of the
    /// same program is a new run). Built from the run id, the node and the
    /// loop and call frames it fires under
    /// ([`crate::frames::FiringLocation::key`]).
    ///
    /// The key to hand a service that must refuse a duplicate (an
    /// idempotency key): a body run again after a crash, between a call
    /// and the save of its result (the gap [`Kept::once`] leaves), sends
    /// the same key, and a service that answers a key it has seen with
    /// what it answered before starts nothing twice. It names one firing,
    /// so a body that makes several such calls tells them apart itself
    /// (`format!("{}-charge", ctx.firing_key())`).
    pub fn firing_key(&self) -> String {
        crate::frames::FiringLocation::new(self.node_id.clone(), self.frames.clone()).key(self.run_id)
    }

    /// Whether this body runs in a setup rather than in a real run. A
    /// setup runs the body for what it hands on and nothing more: right
    /// after its infrastructure is applied (an infra node's `run`, whose
    /// baked outputs are then saved), or while the program's triggers are
    /// set up (a node feeding a trigger's settings). Only the nodes the
    /// setup needs run in it, so nothing downstream reads what the body
    /// would open for a real run: a body that keeps a session or a bus
    /// open while a run lasts emits what the setup needs and returns. An
    /// output it emits nothing on closes as absence, a `Bus` output
    /// included. False in every run a trigger, a call or `weft run`
    /// starts.
    pub fn is_setup(&self) -> bool {
        match self.phase {
            Phase::InfraSetup | Phase::TriggerSetup => true,
            Phase::Fire => false,
        }
    }

    // ----- Saved state ------------------------------------------------

    /// The state this firing keeps across a pause ([`Kept`]): `initial`
    /// on its first run, and on a resume (or a run again after a crash)
    /// the last state it saved, which says where the body was. Every call
    /// where the run can pause takes `&mut` of it. Called once per firing;
    /// a node with nothing worth keeping writes `ctx.keep(()).await?`.
    ///
    /// ```ignore
    /// #[derive(Default, Serialize, Deserialize)]
    /// struct Approval { posted: Option<Posted>, manager: Option<Click> }
    ///
    /// let mut state = ctx.keep(Approval::default()).await?;
    /// let posted = state.once(|s| &mut s.posted, async |_| post_buttons(&ctx).await).await?;
    /// let manager = state.wait(|s| &mut s.manager, clicks_on(&posted)).await?;
    /// ```
    pub async fn keep<S: serde::Serialize + DeserializeOwned + Send>(&self, initial: S) -> WeftResult<Kept<S>> {
        Kept::load(self.handle.clone(), initial).await
    }

    /// Hold the run while this firing works: a node whose work cannot be
    /// picked up from the middle (a session with a provider, audio
    /// gathered into one file) reads its buses and streams and yields
    /// with the [`Holding`] instead of a kept state, and the run does not
    /// pause while it waits in those calls, even when every other node
    /// waits. Only those calls hold: once the body returns, or between
    /// them, the run may pause as usual.
    ///
    /// ```ignore
    /// let mut holding = ctx.hold();
    /// while let Some(chunk) = text.next(&mut holding).await? { ... }
    /// ```
    pub fn hold(&self) -> Holding {
        Holding::new(self.handle.clone())
    }

    // ----- Entry-trigger registration --------------------------------

    /// Set up a persistent wake signal that fires fresh runs.
    ///
    /// Use when the node is a trigger declaring "while I'm active,
    /// the listener should watch for X" (Route, HumanTrigger form,
    /// cron, SseSubscribe). Returns synchronously with the
    /// user-facing URL (if the kind mints one) and the worker keeps
    /// executing. Each subsequent fire spawns a brand new run
    /// of the project; this signal is NOT bound to the current
    /// firing. Called from `Phase::TriggerSetup`.
    ///
    /// This is the entry path; pair with `state.wait` ([`Kept::wait`])
    /// for mid-flow waits.
    ///
    /// Every public URL is derived from the signal's mount_path on
    /// the dispatcher; nodes don't need the URL handed back. Returns
    /// `()` once the dispatcher has acknowledged the registration.
    ///
    /// The settings the language gives the trigger
    /// (`NodeMetadata::add_language_ports`) are read here from the
    /// node's inputs, never by the node: how its runs are kept
    /// (`durable`, `recorded`) and its entry limits
    /// (`callsPerMinutePerCaller` on a trigger called from outside,
    /// `callsPerMinute`, `callsAtOnce`). A trigger without one of them
    /// gets its default.
    pub async fn register_signal<K: crate::signal::Signal>(
        &self,
        kind: K,
    ) -> WeftResult<()> {
        // Snapshot the trigger's input values with the registration: at
        // fire time the engine replays them onto `ctx.inputs`, so a
        // trigger's inputs are whatever they were at trigger setup
        // (re-activation re-registers and re-snapshots).
        let port_snapshot = Value::Object(self.inputs.values.clone());
        let mut spec = crate::signal::to_spec(kind);
        spec.limits = crate::signal::EntryLimits::from_node_fields(&self.inputs.values).map_err(crate::node_error)?;
        spec.settings = crate::run_settings::RunSettings::from_node_fields(&self.inputs.values).map_err(crate::node_error)?;
        self.handle.register_signal(spec, port_snapshot).await
    }

    // ----- Downstream emission ---------------------------------------

    /// Fire downstream with `output`. The ONLY way a node emits values.
    /// Call it once at the end (the common case), or early then keep
    /// running (a co-alive node releasing one port before finishing),
    /// or several times with DISJOINT ports (release ports incrementally).
    /// Each output port can be emitted AT MOST ONCE per firing; a second
    /// emission on the same port errors loud. Ports the node never
    /// mentions, neither here nor via `close_port`, get a CLOSURE marker
    /// at termination so downstream consumers learn nothing's coming.
    pub async fn pulse_downstream(&self, output: crate::node::NodeOutput) -> WeftResult<()> {
        self.refuse_error_port(output.outputs.keys().chain(output.left_out.keys()))?;
        self.handle.pulse_downstream(output, Delivery::Sent).await
    }

    /// A node never touches [`ERROR_PORT`] itself: the runtime fills it
    /// with the node's failure. Writing or closing it from the body is
    /// the node's own mistake, a [`WeftError::Type`] that is never
    /// caught.
    fn refuse_error_port<'a>(&self, mut ports: impl Iterator<Item = &'a String>) -> WeftResult<()> {
        if ports.any(|p| p == ERROR_PORT) {
            return Err(WeftError::Type(format!(
                "node '{}' ({}) touches its '{ERROR_PORT}' output, which the runtime fills \
                 with the node's failure; return the error from the body instead",
                self.node_id, self.node_type
            )));
        }
        Ok(())
    }

    /// [`Self::pulse_downstream`] that DOES NOT RETURN until the
    /// emitted values have been taken by their consumers. What "taken"
    /// means follows the port:
    ///
    /// - On an ordinary port, the downstream consumer of the value has
    ///   actually been dispatched (it may first wait on its other
    ///   inputs), so this is a real synchronization point: "do not
    ///   continue until the next stage has really started". The
    ///   motivating case is a phone-call node that must not proceed
    ///   until the answering node is live.
    /// - On a `Generator[T]` port, the consumer has PULLED this item:
    ///   this is the lock-step yield. Emitting with plain
    ///   `pulse_downstream` instead keeps the body running and buffers
    ///   the item for a later pull (bounded; a producer that overruns
    ///   the buffer fails loudly).
    ///
    /// Fails loudly instead of waiting forever when the delivery can
    /// never happen: the consumer skipped, finished without taking the
    /// item, or the engine proved a deadlock. An emission whose ports
    /// have no consumers at all (unwired) is trivially delivered.
    ///
    /// The wait for the take is where a run can pause, so it takes the
    /// firing's state: paused there, the resumed body comes back to the
    /// same yield (its state says it is there), which sends nothing again
    /// (the item it yielded before the pause stands) and waits for that
    /// item's take.
    #[track_caller]
    pub fn yield_downstream<'a, P: PausePoint>(
        &'a self,
        output: crate::node::NodeOutput,
        state: &'a mut P,
    ) -> impl std::future::Future<Output = WeftResult<()>> + 'a {
        self.yield_at(output, state, Point::place("yielded", std::panic::Location::caller()))
    }

    async fn yield_at<P: PausePoint>(&self, output: crate::node::NodeOutput, state: &mut P, point: Point) -> WeftResult<()> {
        self.refuse_error_port(output.outputs.keys().chain(output.left_out.keys()))?;
        state.before(&point, true)?;
        match self.handle.pulse_downstream(output, Delivery::Taken { pausable: state.pausable() }).await {
            Err(WeftError::Suspended { .. }) => Err(state.paused().await),
            other => other,
        }
    }

    /// Allow the stream on `port` (a `Generator[T]` output of this
    /// node) to hold up to `items` un-taken items before a further
    /// emission fails, instead of the default of
    /// [`crate::generator::DEFAULT_MAX_BUFFERED_ITEMS`]. Only relevant
    /// to a producer that emits with plain [`Self::pulse_downstream`]
    /// (running ahead of the consumer's pulls); a
    /// [`Self::yield_downstream`] producer never buffers more than one
    /// item. Call it before (or between) emissions; it applies to the
    /// emissions that follow.
    pub fn set_max_buffered_items(&self, port: &str, items: usize) -> WeftResult<()> {
        self.handle.set_max_buffered_items(port, items)
    }

    /// Build a `NodeOutput` by fanning a dynamic object's top-level keys
    /// (an LLM JSON response, a forwarded HTTP body) onto same-named
    /// output ports, intersected with the ports this node declared in
    /// its metadata: payload extras are skipped instead of tripping the
    /// undeclared-port error AFTER a paid / irreversible call. Chain
    /// `.set(..)` after it for ports the node computes itself; the later
    /// set wins, so a payload key can't shadow the node's own truth.
    pub fn fan_declared(&self, source: &serde_json::Value) -> crate::node::NodeOutput {
        crate::node::NodeOutput::new().extend_from_declared(source, &self.declared_outputs())
    }

    /// The declared type of one of THIS instance's output ports, as the
    /// compiled project resolved it (a narrowable output reads as the
    /// type the weft source declared on it).
    /// For nodes whose behavior follows their resolved type (Cast, a
    /// node storing a file on a typed port). A port this node does not
    /// declare is the node's own mistake, never an outcome of the run:
    /// the error is a [`WeftError::Type`], which is never caught
    /// ([`catchable_message`]), so it fails the run even with `_error`
    /// wired. A node that only probes whether a
    /// port exists reads [`Self::declared_outputs`].
    pub fn output_type(&self, port: &str) -> WeftResult<WeftType> {
        self.handle.declared_output_ports().get(port).cloned().ok_or_else(|| {
            WeftError::Type(format!(
                "node '{}' ({}) reads the type of its output '{port}', which it does not \
                 declare; add '{port}' to its metadata outputs",
                self.node_id, self.node_type
            ))
        })
    }

    /// Every output port THIS instance declares, with its resolved
    /// type: the metadata's ports plus the ones the weft source added
    /// (`-> (user_id: String)`) on a node that accepts them. For a
    /// node whose behavior is "fan what I received onto whatever ports
    /// the author declared" (a route reading a body, a call reading a
    /// reply, a row's columns) and that needs the names, not just one
    /// type. [`ERROR_PORT`] is not among them: it is the language's,
    /// only the runtime fills it, and a field called `_error` in a
    /// model's answer or a query's row is never taken for the node's
    /// failure.
    pub fn declared_outputs(&self) -> std::collections::HashMap<String, WeftType> {
        self.handle
            .declared_output_ports()
            .iter()
            .filter(|(name, _)| name.as_str() != ERROR_PORT)
            .map(|(name, ty)| (name.clone(), ty.clone()))
            .collect()
    }

    /// One of [`Self::declared_outputs`], read without copying the rest:
    /// the type of output `port` when this instance declares it.
    pub fn declared_output(&self, port: &str) -> Option<&WeftType> {
        self.handle.declared_output_ports().get(port).filter(|_| port != ERROR_PORT)
    }

    /// Whether the program declared output `port` `File` for weft to store
    /// whatever this node sends there, whole: no limit of a wire holds the
    /// value then. A node that bounds a value itself to say so on another
    /// output (a page, a text with a `truncated` beside it) asks one of
    /// [`Self::over_wire`], [`Self::cap_text`] and [`Self::wire_page`],
    /// which ask this.
    pub fn stores_whole(&self, port: &str) -> bool {
        self.handle.stores_whole(port)
    }

    /// When `value` weighs more than output `port` can send, its weight
    /// said ([`crate::storage::over_wire`]); `None` when it goes whole, and
    /// on an output nothing reads ([`Self::is_output_read`]), which never
    /// fails a node for being too heavy.
    pub fn over_wire<V: serde::Serialize + ?Sized>(&self, port: &str, value: &V) -> Option<String> {
        if self.stores_whole(port) || !self.is_output_read(port) {
            return None;
        }
        crate::storage::over_wire(value)
    }

    /// `text` cut to at most `max_chars` characters, for a node's setting
    /// like `maxChars`, and whether what goes on from output `port` is less
    /// than all of it. A cut that is only for the wire is left to weft,
    /// which makes it and says so in the run's log; the flag counts it.
    pub fn cap_text<'t>(&self, port: &str, text: &'t str, max_chars: usize) -> (&'t str, bool) {
        let kept = crate::storage::first_chars(text, max_chars);
        let over_wire = !self.stores_whole(port) && crate::storage::over_wire(kept).is_some();
        (kept, kept.len() < text.len() || over_wire)
    }

    /// The page of `items` output `port` can send
    /// ([`crate::storage::wire_page`]): `max` items from `offset`, and no
    /// fewer when it is stored whole. An item too heavy for a wire stops
    /// nothing on an output nothing reads ([`Self::is_output_read`]).
    pub fn wire_page(&self, port: &str, items: &[Value], offset: usize, max: usize) -> Result<std::ops::Range<usize>, usize> {
        let start = offset.min(items.len());
        let all_asked = start..start.saturating_add(max).min(items.len());
        if self.stores_whole(port) {
            return Ok(all_asked);
        }
        crate::storage::wire_page(items, offset, max).or_else(|at| if self.is_output_read(port) { Err(at) } else { Ok(all_asked) })
    }

    /// Every input port THIS instance declares, with its resolved
    /// type (see `ContextHandle::declared_input_ports`).
    pub fn declared_inputs(&self) -> &std::collections::HashMap<String, WeftType> {
        self.handle.declared_input_ports()
    }

    /// Whether anything downstream reads `port` in this run: at least
    /// one wire leaves it in the compiled graph. For a node whose
    /// behavior depends on whether a result is consumed.
    pub fn is_output_wired(&self, port: &str) -> bool {
        self.handle.wired_output_ports().contains(port)
    }

    /// Whether anything reads output `port`: a wire out of it in this run,
    /// or, for a value the node saves as its infra comes up, the runs that
    /// come after. A value too heavy for a wire never fails the node on an
    /// output nothing reads.
    pub fn is_output_read(&self, port: &str) -> bool {
        self.handle.is_output_read(port)
    }

    /// Close an output port mid-firing. The downstream subgraph attached
    /// to `port` receives a CLOSURE pulse (structural "nothing's coming")
    /// at the firing's own frame stack, same shape as the
    /// termination-time sweep. Use this when a node releases a port
    /// early but keeps running on other work (e.g. a chat host that
    /// closes `channel` the moment the conversation ends but is still
    /// finishing bookkeeping). Counts as the firing's one allowed
    /// mention of `port`: any later `pulse_downstream` or `close_port`
    /// on the same port errors loud.
    pub async fn close_port(&self, port: &str) -> WeftResult<()> {
        self.refuse_error_port(std::iter::once(&port.to_string()))?;
        self.handle.close_port(port).await
    }

    // ----- Bus primitive ---------------------------------------------

    /// Mint a fresh bus for this run and return `(handle, marker)`.
    /// Put `marker` on an output port via `NodeOutput::set(port, marker)`;
    /// downstream nodes resolve it back to a handle via [`Self::bus`].
    /// The bus IS the marker: a `Bus`-typed value flowing through a
    /// loop, a dict, a passthrough is the same JSON marker, just
    /// like a String. There is no per-port "bus registration" on the
    /// producer.
    ///
    /// `opts` picks what the journal keeps (`opts.journal`: journaled or
    /// ephemeral, and the window one row gathers) and any per-bus
    /// tuning. `BusOptions::default()` is the journaled shape with the
    /// one-second window; a node whose users choose passes
    /// `BusOptions { journal: ctx.journal_policy()?, .. }`. A journal
    /// window out of range is refused here, naming the range.
    ///
    /// What this node's users set on the journal settings the language
    /// gave it (`journalEphemeral`, `journalWindowMs`: a node declaring
    /// `features.journalSettings`, or a live-connection trigger), as the
    /// policy a channel takes. Unset, the default every channel starts
    /// from. The one line a node needs to hand its users' choice to a bus
    /// it opens: `BusOptions { journal: ctx.journal_policy()?, .. }`.
    pub fn journal_policy(&self) -> WeftResult<crate::stream_journal::JournalPolicy> {
        crate::stream_journal::JournalPolicy::from_node_fields(self.inputs.object()?).map_err(crate::error::node_error)
    }

    /// A bus whose marker goes out on output `port`, with its marker (the
    /// value to emit there). A firing creates one bus per port: a resumed
    /// body creating its bus on a port again gets the bus it created there
    /// before the pause, with its messages, its members and its readers'
    /// places. Creating a bus does not make this node a member: it becomes
    /// one when it registers a name on it ([`Self::open_bus`] does both).
    /// The bus lives until nobody is on it and no node can still join it
    /// ([`crate::run::bus_reach`]), so a bus nobody ever joins ends once
    /// its marker went nowhere that could.
    pub fn create_bus(
        &self,
        port: &str,
        opts: crate::bus::BusOptions,
    ) -> WeftResult<(crate::bus::BusHandle, Value)> {
        // The port names the bus across a pause, so it has to be the one
        // the marker goes out on.
        let on_a_bus_output = self.handle.declared_output_ports().get(port).is_some_and(|ty| matches!(ty.structural(), WeftType::Bus));
        if !on_a_bus_output {
            return Err(WeftError::Type(format!(
                "node '{}' ({}) created a bus on '{port}', which is not one of its `Bus` outputs; \
                 a bus is created on the output its marker goes out on",
                self.node_id, self.node_type
            )));
        }
        self.handle.create_bus(port, opts)
    }

    /// Resolve a Bus-marker JSON value to a fresh handle on the live
    /// channel. The value typically comes from an input port:
    /// `let marker = ctx.input.get::<Value>("ch")?; let bus = ctx.bus(&marker)?;`.
    /// Errors loud if the value is not a marker, the uuid is malformed,
    /// or no bus with that id is live (creator gone / wrong run).
    pub fn bus(&self, marker: &Value) -> WeftResult<crate::bus::BusHandle> {
        self.handle.bus(marker)
    }

    /// The whole PRODUCER ritual in one call: create the bus, emit its
    /// marker on output `port`, and register `name` on it, which makes
    /// this node a member until its body returns, however it returns
    /// (success, error, unwind). The creator owns nothing more than any
    /// other member: when its body returns its name leaves, and the bus
    /// ends once nobody is left on it and no node can still join it (one
    /// its marker is on its way to, [`crate::run::bus_reach`]), as the
    /// last one to leave returned (finished, or failed with its error).
    /// A creator can return at once: the nodes it handed the bus to still
    /// get to join it. So a producer
    /// alone on its bus ends the stream for its readers on every exit
    /// path, a failure reaching them as one, with no manual
    /// close-on-every-path blocks in node code; a producer with a member
    /// still talking leaves the bus to it. A body that is done sending
    /// before it is done working closes it itself (`close`, which ends it
    /// finished).
    ///
    /// Call it on the first piece, not before the work that makes the
    /// pieces: until the marker goes out the node has opened no bus, so
    /// a failure before then is caught on `_error` when that is wired
    /// ([`caught_failure`]) and the port closes as absence, so its
    /// readers never start and a branch gated on `_error` can answer
    /// instead. Once a bus is open, a failure fails the node and ends
    /// the bus failed.
    pub async fn open_bus(
        &self,
        port: &str,
        opts: crate::bus::BusOptions,
        name: &str,
    ) -> WeftResult<crate::bus::BusHandle> {
        let (mut bus, marker) = self.create_bus(port, opts)?;
        self.pulse_downstream(crate::node::NodeOutput::new().set(port, marker)).await?;
        registered_as(&mut bus, name)?;
        Ok(bus)
    }

    /// A bus on output `port` that opens on the producer's first piece
    /// ([`PendingBus::open`]), which is when [`Self::open_bus`] belongs:
    /// the work that makes the pieces (a provider's call, a session's
    /// handshake, a first query) comes first, so its failure is still
    /// catchable and the readers start only once there is something to
    /// read. A producer that never opens it leaves the port closed as
    /// absence.
    pub fn pending_bus(&self, port: &str, opts: crate::bus::BusOptions, name: &str) -> PendingBus<'_> {
        PendingBus { ctx: self, port: port.to_string(), opts, name: name.to_string(), bus: None }
    }

    /// The consuming twin of [`Self::open_bus`]: resolve the bus on
    /// input `port` and register `name` on it, which makes this node a
    /// member exactly as the creator is one. When its body returns,
    /// however it returns, its name leaves and nothing else happens: a
    /// member that fails does not end the bus for the others, and one
    /// that fires many times against a bus that outlives it (each turn of
    /// a loop sending on a session's stream) sends its part and goes. The
    /// bus ends once nobody is on it and no node can still join it, or
    /// when a node closes it. Join first, before any other use of the bus:
    /// a node that opened its reader or waited on it without joining no
    /// longer keeps it open, so once nobody else is on it the bus may end
    /// before the node joins.
    ///
    /// A body resumed after a pause calling it again with the same name
    /// gets that name back, with nobody on the bus reading it leave. Two
    /// firings on the bus at once register two names: a name is held by
    /// one member at a time. An observer that keeps nothing open (a debug
    /// tap, a reader streaming it out) uses [`Self::bus_from_input`].
    pub fn join_bus(&self, port: &str, name: &str) -> WeftResult<crate::bus::BusHandle> {
        let mut bus = self.bus_from_input(port)?;
        registered_as(&mut bus, name)?;
        Ok(bus)
    }

    /// Convenience: read input `name` and resolve it to a bus
    /// handle in one call. Equivalent to `ctx.bus(ctx.inputs.raw(name))`
    /// but with a clearer error message naming the input. The handle
    /// reads and is no member: once it reads or waits on the bus it keeps
    /// nothing open, and the bus ends once nobody is on it and no node can
    /// still join it, or when a body closes it (`close`, which ends it
    /// finished, whoever calls it). Registering a name on it makes this
    /// node a member, as [`Self::join_bus`] does.
    pub fn bus_from_input(&self, name: &str) -> WeftResult<crate::bus::BusHandle> {
        let value = self
            .inputs
            .raw(name)
            .ok_or_else(|| WeftError::Input(format!("no value on input port '{name}'")))?;
        self.handle.bus(value).map_err(|e| {
            WeftError::Input(format!("input '{name}' is not a live bus: {e}"))
        })
    }

    // ----- Infra primitive ----------------------------------------

    /// Resolve one of this node's declared endpoints to a handle.
    /// `name` matches an `Endpoint.name` from the InfraSpec the node
    /// returned during `provision_infra`. One broker round-trip; the
    /// returned handle caches the URL and exposes `.url()` (sync),
    /// `.host_and_port()` and `.call(...)` (HTTP) without further
    /// lookups.
    ///
    /// The address is handed over only once something ANSWERS on it. A
    /// workload is marked ready a moment before the install routes to
    /// it, so anything dialling straight away would be refused; this
    /// waits that gap out, whatever the node speaks next.
    ///
    /// Valid in:
    ///   - `Phase::InfraSetup` AFTER provision + apply have succeeded;
    ///   - `Phase::TriggerSetup` and `Phase::Fire` when the project's
    ///     infra is Running.
    ///
    /// Returns an error if the endpoint doesn't exist or the infra
    /// isn't applied. The dispatcher resolves the URL from the
    /// `infra_node` row so node code never touches the platform.
    ///
    /// To let OTHER nodes reach the endpoint, emit
    /// [`EndpointHandle::infra_handle`] on an output port typed `Infra`.
    pub async fn endpoint(&self, name: &str) -> WeftResult<EndpointHandle> {
        let own = self.handle.own_infra(name, self.instance.as_ref())?;
        self.endpoint_of(&own).await
    }

    /// Resolve an endpoint some infra node shared with this one: the
    /// `Infra` handle it emitted, read off an input. The same lookup as
    /// [`Self::endpoint`] and the same handle back, so `.url()`,
    /// `.call(..)` and `.action(..)` work the same on either.
    ///
    /// Refused when the handle names an infra place this program does
    /// not declare, or another instance's copy than the run's own. A
    /// handle never reaches outside the project of the run holding it.
    pub async fn endpoint_of(&self, infra: &crate::infra::InfraHandle) -> WeftResult<EndpointHandle> {
        let address = self.handle.endpoint_address(infra).await?;
        Ok(EndpointHandle {
            handle: self.handle.clone(),
            infra: infra.clone(),
            url: address.url,
            public_url: address.public_url,
        })
    }

    // ----- Storage primitive ------------------------------------------

    /// Open a handle on the tenant's storage that writes into `scope`
    /// (`StorageScope::Run` is the default: a file deleted with its run's
    /// record). Big bytes flow worker<->broker<->bucket; only the small
    /// self-describing stored-file reference the handle returns ever rides
    /// edges / the journal.
    ///
    /// The scope governs WRITES and LISTS (`put` builds keys under
    /// the scope's prefix; `list` enumerates it) and says how long a
    /// file lives, never who may read it. Key-addressed verbs
    /// (`get`/`delete`/`keep`/the links) act on the key's OWN scope
    /// (the key encodes its prefix), so any run of any project of the
    /// tenant can `get` a stored-file value without knowing which scope
    /// produced it; only another tenant is refused. `copy` is both: it
    /// reads the key's own scope and writes the handle's, which is how a
    /// file moves to a scope that lives longer.
    pub fn storage(&self, scope: crate::storage::StorageScope) -> StorageHandle {
        StorageHandle {
            handle: self.handle.clone(),
            scope,
            identity: None,
            link_secs: None,
        }
    }

    // ----- Connections ------------------------------------------------

    /// Open the connection an [`crate::access::Access`] value references,
    /// for THIS firing: one resolve, one lease. The runtime fetches the
    /// stored connection (lazily refreshing an expired token,
    /// single-flight), builds the signed-in client (measured when a
    /// meter is registered for the service, relayed when the resolved
    /// credential carries a relay), and gives the lease back when this
    /// node's body finishes; nothing node-facing closes it.
    ///
    /// The handle exposes `.client()` (the normal surface) and
    /// `.credential()` (the single credential string, derived, for
    /// libraries that insist on a raw value). A dead connection is a
    /// loud error naming the fix ("needs reconnecting"); a refusal to
    /// grant the runtime's own credential names the fix too ("connect
    /// your own").
    ///
    /// Uses the default work window ([`DEFAULT_PROVIDER_WINDOW`]); a
    /// node whose provider work legitimately runs longer declares its
    /// own with [`Self::open_within`].
    ///
    /// Every request its client sends, every read of an answer's body,
    /// and every socket it opens ends with the cancelled error the moment
    /// the run is cancelled, so a node never races the flag by hand.
    pub async fn open(
        &self,
        access: &crate::access::Access,
    ) -> WeftResult<crate::access::OpenedConnection> {
        self.open_within(access, DEFAULT_PROVIDER_WINDOW).await
    }

    /// [`Self::open`] with an explicit `window`: how long this node's
    /// provider work may take. A runtime-supplied credential is
    /// guaranteed usable exactly that long (the crash backstop; the
    /// runtime normally retires it when the node finishes). Nodes
    /// wrapping genuinely long actions (a multi-hour generation) raise it.
    pub async fn open_within(
        &self,
        access: &crate::access::Access,
        window: std::time::Duration,
    ) -> WeftResult<crate::access::OpenedConnection> {
        Ok(self.handle.open_connection(access, window).await?.for_run(self.cancellation(), self.handle.effects()))
    }

    /// Something live this worker holds for its runs to share
    /// (`crate::shared`): a pool of database connections instead of dialing
    /// and signing in on every run, a set of ready interpreter processes.
    ///
    /// ```ignore
    /// let pool = ctx.shared(&access, |opened| async move { make_pool(opened).await }).with_limit(100).await?;
    /// let python = ctx.shared("python", |()| async { Ok(Interpreters::new()) }).await?;
    /// ```
    ///
    /// The first run that asks builds it; every run after that gets the
    /// same one, until nothing used it for the project's
    /// `shared_idle_seconds`, or the worker stops. The key says what it is
    /// built from: a connection hands its build the opened connection, and
    /// once the connection's values change (a new password) the next run
    /// builds a fresh one and the old one is let go; a name hands it
    /// nothing. `with_limit(n)` lets at most `n` runs of this worker use it
    /// at once, the others waiting their turn; with none, nobody waits.
    /// What comes back derefs to the thing and gives its place back when
    /// dropped. Never shared with another project, never held past the
    /// worker.
    ///
    /// weft does not see what a run does with it, so a node tried again
    /// (`_retry`) counts taking it as something done, unless the node says
    /// it declares what it does there (`features.declaresOutsideWork`,
    /// [`Self::done_outside`]). A call on the client of the connection the
    /// thing was built from counts by itself, for the node whose body
    /// makes it.
    pub fn shared<K, F>(&self, key: K, build: F) -> crate::shared::SharedAsk<'_, K, F> {
        crate::shared::SharedAsk { ctx: self, key, build, limit: None }
    }

    /// A pool of live things this worker keeps for its runs to share,
    /// one per run at a time (`crate::shared::pool`): connections to a
    /// database, ready interpreter processes. The node says how to make
    /// one, and optionally how to check one is still good and how to
    /// clear what a run left on it; weft keeps the idle ones, caps how
    /// many are out, closes the ones idle too long, and gives each back
    /// when the run lets go of it.
    ///
    /// ```ignore
    /// let mut conn = ctx.pool(&access, |opened| async move { connect(&opened).await })
    ///     .max(20)
    ///     .idle_close(Duration::from_secs(5))
    ///     .check(|c| !c.is_closed())
    ///     .reset(|c| async move { clear_session(&c).await.map(|()| c) })
    ///     .take()
    ///     .await?;
    /// // `conn` derefs to the item, and goes back to the pool when dropped
    /// ```
    ///
    /// The key is a connection (the pool is rebuilt once its values
    /// change, and `make` is handed it opened) or a name (`make` is handed
    /// nothing). A take past the cap waits for an item to come back, and
    /// the wait ends with the cancelled error if the run is cancelled. An
    /// item the body still holds when it stops part way (the run is
    /// cancelled or handed back to another worker, or the body panics) is
    /// let go rather than given back, since whatever it was doing may
    /// still be under way on it (`crate::shared::pool::Lease`). Never
    /// shared with another project, never held past the worker.
    /// Taking an item counts as something done, as for [`Self::shared`];
    /// one that could not be made does not.
    pub fn pool<K, T, M>(&self, key: K, make: M) -> crate::shared::pool::PoolAsk<'_, K, T, M> {
        crate::shared::pool::PoolAsk { ctx: self, key, make, settings: Default::default() }
    }

    /// Sugar for the overwhelmingly common case: open the connection
    /// and hand back its signed-in client. Accepts an ABSENT connection
    /// (`None`) and answers a plain client then, for nodes whose access
    /// input is declared `required: false` because the address they
    /// call serves link-shared resources without a sign-in; on a
    /// required input an absent value never reaches here (it is an
    /// ordinary missing-input error at the read).
    pub async fn client<'a>(
        &self,
        access: impl Into<Option<&'a crate::access::Access>>,
    ) -> WeftResult<reqwest_middleware::ClientWithMiddleware> {
        match access.into() {
            Some(access) => Ok(self.open(access).await?.client().clone()),
            None => Ok(self.http()),
        }
    }

    /// Owe `call` when this node ends, sent through `access` (`None`:
    /// plain). Called right after the node makes something at a provider
    /// that must not outlive it, so the provider never holds it past the
    /// node however the node ends:
    ///
    /// ```ignore
    /// let id = upload(&client, &file).await?;
    /// ctx.after_node(CancelCall::delete(format!("{base}/uploads/{id}")).always(), &access).await?;
    /// ```
    ///
    /// The call's `when` says which ends send it: `.always()` for a
    /// clean-up (returned, failed, cancelled, a wait given up or skipped,
    /// a worker that died), the default for a cancel only. It is on the
    /// run's record before this answers, so a worker that picks the run
    /// up after a crash still owes it, and a body run again that
    /// registers the same call owes it once. A `404` counts as done; a
    /// refusal shows on the node's log, quoting the provider
    /// ([`crate::signal::cancel_call`]).
    pub async fn after_node<'a>(
        &self,
        call: crate::signal::CancelCall,
        access: impl Into<Option<&'a crate::access::Access>>,
    ) -> WeftResult<()> {
        self.handle.after_node(call, access.into().map(crate::primitive::AccessRef::from)).await
    }

    /// Publish a connection to something THIS node runs itself: the
    /// database its own `provision_infra` brought up, whose
    /// credentials it read back off the running container. Answers the
    /// [`crate::access::Access`] to put on an output port; downstream
    /// nodes then use it exactly like one a person connected.
    ///
    /// `values` are the service's own declared fields, the same ones a
    /// person would have filled in, and the runtime refuses anything
    /// else: a missing required field or a name the service does not
    /// declare fails here, at the node that published it.
    ///
    /// The connection belongs to this node. Publishing again updates
    /// it instead of leaving a second one behind, and terminating the
    /// node's infra deletes it, so it lives exactly as long as the
    /// thing it opens. It is always the user's own credential; a
    /// published connection can never resolve to the runtime's.
    ///
    /// A credential the running thing hands out only once (the sane
    /// design: it mints its password on first boot and refuses to say
    /// it twice) is read back from [`Self::published_access`] on later
    /// runs, never from the container again.
    pub async fn publish_access(
        &self,
        values: std::collections::BTreeMap<String, String>,
    ) -> WeftResult<crate::access::Access> {
        self.handle.publish_access(values).await
    }

    /// The connection this node published, or `None` if it has not
    /// published one yet. The read-back half of
    /// [`Self::publish_access`]: `ctx.open` on it hands back the values
    /// stored the first time, so a once-only credential is asked for
    /// once in the life of the thing that owns it.
    pub async fn published_access(&self) -> WeftResult<Option<crate::access::Access>> {
        self.handle.published_access().await
    }

    /// [`Self::open`] again, after the values this firing was handed
    /// stopped working (the service refused them, or something this node
    /// handed them to says they are about to die): weft renews the
    /// connection and hands the renewed values. Renewed once, however
    /// many nodes ask at the same moment, and only while the connection
    /// still holds what this firing was handed: a node whose values
    /// another node's renewal already replaced gets those, with no call
    /// to the service. So a credential whose renewal retires the one
    /// before it (a rotating refresh token) is renewed by weft alone, and
    /// every node holding the connection shares the result.
    ///
    /// ```ignore
    /// let opened = ctx.open(&access).await?;
    /// let token = match call_with(opened.value("token")?).await {
    ///     Err(Refused::Unauthorized) => ctx.renew(&access).await?.value("token")?.to_string(),
    ///     other => other?,
    /// };
    /// ```
    ///
    /// This firing opens the connection first (the renewal is of what it
    /// was handed). A connection weft cannot renew (a pasted key with no
    /// renewal, the runtime's own credential) fails the node saying to
    /// reconnect it; so does a renewal the service refuses.
    pub async fn renew(&self, access: &crate::access::Access) -> WeftResult<crate::access::OpenedConnection> {
        Ok(self.handle.renew_connection(access, DEFAULT_PROVIDER_WINDOW).await?.for_run(self.cancellation(), self.handle.effects()))
    }

    // ----- Secrets ---------------------------------------------------

    /// Make `value` a secret of this run, and answer the
    /// [`crate::secret::Secret`] to put on an output typed `Secret[T]`.
    /// What flows, and what the run's record and everything that shows it
    /// holds, is the secret's marker; the value is kept sealed beside the
    /// record, for as long as the record is kept, and only
    /// [`Self::reveal`] reads it back. A run that is not recorded keeps it
    /// in memory alone, so only that run reveals it.
    pub fn secret<T: serde::Serialize + ?Sized>(&self, value: &T) -> WeftResult<crate::secret::Secret> {
        let value = serde_json::to_value(value)
            .map_err(|e| WeftError::Type(format!("a secret's value is not JSON: {e}")))?;
        Ok(crate::secret::Secret::new(self.handle.keep_secret(value)?))
    }

    /// The value `secret` holds, read as `T`: from the run's memory when
    /// this run made or revealed it already, else from its sealed copy,
    /// which any run of this project reveals while the record of the run
    /// that made it is kept. Fails naming the secret once that record is
    /// gone.
    pub async fn reveal<T: DeserializeOwned>(&self, secret: &crate::secret::Secret) -> WeftResult<T> {
        let value = self.handle.reveal_secret(secret.id()).await?;
        serde_json::from_value(value).map_err(|e| {
            WeftError::Type(format!("secret {} does not hold what this node reads it as: {e}", secret.id()))
        })
    }

    /// `value`, of type `ty`, with every secret `ty` places in it revealed
    /// ([`WeftType::secret_places`]): for a node handing a whole value
    /// outside weft (to a script, in a request, to a caller) where the
    /// program said what it holds. Refused: a place the type says is a
    /// secret holding a plain value (the value breaking its type), and a
    /// secret where the type declares none, which would leave weft as its
    /// marker instead of its value. For a node's input, reveal through
    /// [`Self::reveal_input`], whose refusal names the input.
    pub async fn reveal_in(&self, value: Value, ty: &WeftType) -> WeftResult<Value> {
        self.reveal_as(Revealing { what: "the value", declare: "the value's type" }, value, ty).await
    }

    /// `value`, the value of this node's input `port`, revealed as
    /// [`Self::reveal_in`] reveals it, by the type the program declared
    /// on the input.
    pub async fn reveal_input(&self, port: &str, value: Value) -> WeftResult<Value> {
        let ty = self
            .declared_inputs()
            .get(port)
            .cloned()
            .ok_or_else(|| WeftError::Config(format!("this node declares no `{port}` input")))?;
        let (what, declare) = (format!("`{port}`"), format!("the type of what is wired into `{port}`"));
        self.reveal_as(Revealing { what: &what, declare: &declare }, value, &ty).await
    }

    async fn reveal_as(&self, said: Revealing<'_>, mut value: Value, ty: &WeftType) -> WeftResult<Value> {
        use crate::weft_type::SecretPlace;
        let places = ty.secret_places(&value);
        let where_ = |at: &str| if at.is_empty() { "as the whole value".to_string() } else { format!("at {at}") };
        if let Some((at, _)) = places.iter().find(|(_, place)| *place == SecretPlace::Undeclared) {
            return Err(WeftError::Input(format!(
                "{} holds a secret {} where its type, {ty}, declares none, so it would leave weft as the \
                 secret's marker instead of its value. Declare {} so it says where the secret is (an \
                 object's fields, like `{{ token: Secret[String] }}`), and it goes out revealed",
                said.what,
                where_(at),
                said.declare,
            )));
        }
        for (at, place) in places {
            let slot = value.pointer_mut(&at).expect("a place found in this value");
            let secret = match place {
                SecretPlace::Sealed => crate::secret::Secret::from_value(slot).expect("a sealed place holds a marker"),
                SecretPlace::Plain => {
                    return Err(WeftError::Type(format!(
                        "{} holds a plain value {} where its type, {ty}, says a Secret; {}",
                        said.what,
                        where_(&at),
                        crate::secret::MADE_BY_A_NODE,
                    )))
                }
                SecretPlace::Undeclared => unreachable!("refused above"),
            };
            *slot = self.handle.reveal_secret(secret.id()).await?;
        }
        Ok(value)
    }

    /// `value`, of type `ty`, with every plain value at a place `ty` says
    /// is a secret made one ([`Self::secret`]): for a node whose outputs
    /// a program declares and whose own code hands back plain values (a
    /// script).
    pub fn secret_in(&self, mut value: Value, ty: &WeftType) -> WeftResult<Value> {
        for (at, place) in ty.secret_places(&value) {
            if place == crate::weft_type::SecretPlace::Plain {
                let slot = value.pointer_mut(&at).expect("a place found in this value");
                *slot = self.secret(slot)?.to_value();
            }
        }
        Ok(value)
    }

    // ----- Side-effect primitives ------------------------------------

    /// Emit a log line from this node. Durable: the broker INSERT is
    /// the commit point.
    pub async fn log(&self, level: LogLevel, message: impl Into<String>) -> WeftResult<()> {
        self.handle.log(level, message.into()).await
    }

    // ----- Steering other runs ---------------------------------

    /// Tag THIS run. Additive: the tags join whatever the run
    /// already carries, and tagging twice with the same tag is a
    /// no-op, so a body replayed after a durable wait (which runs it
    /// again from the top) lands on the same state.
    /// Any node can call it, at any point. The tags are what a sibling
    /// run's [`Self::stop_tagged`] selects on, and they show on the
    /// run in the inspector.
    ///
    /// Any non-empty string works: each is turned into a valid tag by
    /// [`crate::tag::normalize_tag`] (kept as it is when it already is
    /// one), the same rule [`Self::stop_tagged`] and a runs query's tag
    /// filter apply, so the same value always meets the same tag. An
    /// empty tag fails here, before anything is written.
    pub async fn tag_run<I, S>(&self, tags: I) -> WeftResult<()>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let tags: Vec<String> = tags.into_iter().map(Into::into).collect();
        if tags.is_empty() {
            return Err(WeftError::Input("tag_run needs at least one tag".into()));
        }
        let mut normalized: Vec<String> = Vec::with_capacity(tags.len());
        for tag in &tags {
            let tag = crate::tag::normalize_tag(tag).map_err(|e| WeftError::Input(e.to_string()))?;
            if !normalized.contains(&tag) {
                normalized.push(tag);
            }
        }
        self.handle.tag_run(normalized).await
    }

    /// Stop every live run of this project carrying `tag`, right
    /// now: the ones running, the ones parked on a signal or a timer
    /// (their wake is erased, so they never resume), and the ones whose
    /// wake is already in flight (it finds the run dead and does
    /// nothing). Each stopped run is journaled `RunCancelled`
    /// naming this run and the tag, so it reads as exactly that
    /// in the inspector, never as a failure.
    ///
    /// `stop_self` says whether this run is one of them. With
    /// [`StopSelf::Keep`] the call only reaches runs that tagged
    /// themselves BEFORE this one did (or, if this run never carried
    /// the tag, everything carrying it now): two runs that both say
    /// "stop the others, keep me" a few milliseconds apart therefore
    /// leave the LATER one alive instead of killing each other. With
    /// [`StopSelf::Include`] every live run carrying the tag goes,
    /// this one too: if this run carries the tag, the call never
    /// returns and the run ends cancelled, exactly as `weft stop` would
    /// end it, with nothing after the stop running.
    ///
    /// The stop is asynchronous: this call returns once the request is
    /// durably queued, and the runtime carries it out. A node that
    /// needs the siblings gone before it goes on has no such
    /// guarantee and should not be written to depend on one.
    ///
    /// `tag` is normalized the way [`Self::tag_run`] normalizes,
    /// so the value a run tagged itself with reaches it.
    ///
    /// Never crosses a project: a tag is scoped to the project the
    /// caller runs in, and the broker refuses anything else.
    pub async fn stop_tagged(&self, tag: impl Into<String>, stop_self: StopSelf) -> WeftResult<()> {
        let tag = crate::tag::normalize_tag(&tag.into()).map_err(|e| WeftError::Input(e.to_string()))?;
        // Asked again later, it would also stop the runs begun since.
        if let Some(effects) = self.handle.effects() {
            effects.does(format!("stopped the runs tagged '{tag}'"))?;
        }
        self.handle.stop_tagged(tag, stop_self).await
    }

    // ----- Read helpers ----------------------------------------------

    /// Check whether the enclosing run has been cancelled.
    /// Cheap synchronous read; safe to poll in tight loops.
    pub fn is_cancelled(&self) -> bool {
        self.handle.cancellation().is_cancelled()
    }

    /// Cancellation flag for the enclosing run. Everything the ctx hands
    /// out (its HTTP clients and their answers' bodies, an endpoint call,
    /// a storage stream, a provider socket, a wait for a pool's slot)
    /// already ends with the cancelled error on its own; a node's own
    /// long work (a child process, a library's call) races it:
    ///
    /// ```ignore
    /// let out = ctx.cancellation().race(my_long_work()).await?;
    /// ```
    ///
    /// The flag is persistent: once set, every future check (sync
    /// or async) sees it. No race between `cancel()` and a future
    /// `cancelled().await`.
    pub fn cancellation(&self) -> Arc<CancellationFlag> {
        self.handle.cancellation()
    }

    // ----- Live caller connection ------------------------------------

    /// Is this run attached to a live HTTP caller? `true` only on
    /// the worker that received an `http` `live_connection` request.
    /// Pure status read; lets a multi-purpose node gate its behavior.
    /// Distinct from [`Self::is_websocket`] on purpose: a node may branch
    /// THREE ways (http / websocket / neither), so the two queries are
    /// separate and never entangled into one enum.
    pub fn is_api_call(&self) -> bool {
        matches!(
            self.handle.caller_connection().map(|c| c.config().protocol),
            Some(crate::signal::Protocol::Http)
        )
    }

    /// Is this run attached to a live WebSocket caller? `true` only
    /// on the worker that received a `websocket` `live_connection`
    /// request. See [`Self::is_api_call`] for why these are two queries.
    pub fn is_websocket(&self) -> bool {
        matches!(
            self.handle.caller_connection().map(|c| c.config().protocol),
            Some(crate::signal::Protocol::Websocket)
        )
    }

    /// The declared inbound/outbound data shape of the live connection,
    /// or `None` if this run has no live caller. Queryable so a node can
    /// branch on "do I send bytes or JSON here" (same gating spirit as
    /// `is_api_call` / `is_websocket`).
    pub fn caller_data_type(&self) -> Option<crate::signal::DataType> {
        self.handle.caller_connection().map(|c| c.config().data_type)
    }

    /// The live caller connection as a protocol-typed handle, or `None`
    /// if this run has no live caller (a durable run, or any worker that
    /// did not receive the request). The handle's talk methods are
    /// protocol-specific (HTTP: respond/write/close; WS:
    /// send/receive/request/close); both share `is_connected` and
    /// `ensure_connected`. A node that needs the caller but may
    /// run without one checks `is_api_call`/`is_websocket` first, or
    /// handles `None`. On a node that could be tried again (`_retry`), a
    /// task that asks for it after the body ended gets `None` too.
    pub fn caller(&self) -> Option<crate::caller::CallerHandle> {
        let caller = crate::caller::CallerHandle::from_connection(self.handle.caller_connection()?);
        // What goes to the caller, or comes off it, does so once.
        if let Some(effects) = self.handle.effects() {
            effects.does("taken up the live caller").ok()?;
        }
        Some(match self.handle.waits_here() {
            Some((liveness, node)) => caller.waited_by(liveness, node),
            None => caller,
        })
    }

    /// The live HTTP caller, attached and connected, for nodes that only
    /// make sense behind an HTTP trigger (Route). One call folds the
    /// whole chain: caller present, protocol is HTTP, caller still there. A node that may serve BOTH protocols branches on
    /// [`Self::caller`] instead.
    pub async fn http_caller(&self) -> WeftResult<crate::caller::HttpCaller> {
        match self.caller() {
            Some(crate::caller::CallerHandle::Http(h)) => {
                h.ensure_connected().await?;
                Ok(h)
            }
            Some(crate::caller::CallerHandle::Websocket(_)) => Err(WeftError::Input(
                "this node answers an HTTP caller, but the run is attached to a \
                 WebSocket caller; trigger it through a Route node"
                    .into(),
            )),
            None => Err(WeftError::Input(
                "this node answers an HTTP caller, but no live caller is attached; \
                 trigger it through a Route node"
                    .into(),
            )),
        }
    }

    /// The live WebSocket caller, attached and connected, for nodes that
    /// only make sense behind a WebSocket trigger (Socket). Same
    /// contract as [`Self::http_caller`], for the other protocol.
    pub async fn ws_caller(&self) -> WeftResult<crate::caller::WsCaller> {
        match self.caller() {
            Some(crate::caller::CallerHandle::Websocket(h)) => {
                h.ensure_connected().await?;
                Ok(h)
            }
            Some(crate::caller::CallerHandle::Http(_)) => Err(WeftError::Input(
                "this node talks to a WebSocket caller, but the run is attached to \
                 an HTTP caller; trigger it through a Socket node"
                    .into(),
            )),
            None => Err(WeftError::Input(
                "this node talks to a WebSocket caller, but no live caller is attached; \
                 trigger it through a Socket node"
                    .into(),
            )),
        }
    }

    /// The live caller, attached and connected, whichever protocol it
    /// speaks: for a node that answers both a Route and a Socket the
    /// same way (a reply, a stream, a close) and branches on the
    /// [`crate::caller::CallerHandle`] variant only where the two wires
    /// differ. Fails loud when this run has no live caller.
    pub async fn live_caller(&self) -> WeftResult<crate::caller::CallerHandle> {
        match self.caller() {
            Some(h) => {
                h.ensure_connected().await?;
                Ok(h)
            }
            None => Err(WeftError::Input(
                "this node talks to a live caller, but no live caller is attached; \
                 trigger it through a Route or Socket node"
                    .into(),
            )),
        }
    }

    /// What the caller sent to open the exchange (method, path, route
    /// parameters, query, headers, the gate's identity), for either
    /// protocol: the handshake is known the moment the run starts. Fails
    /// loud when this run has no live caller.
    pub fn caller_request(&self) -> WeftResult<Arc<crate::caller::LiveRequest>> {
        self.handle
            .caller_connection()
            .map(|c| c.handshake())
            .ok_or_else(|| WeftError::Input(
                "this node reads the caller's request, but no live caller is attached; \
                 trigger it through a Route or Socket node"
                    .into(),
            ))
    }

    // ----- Plain outbound HTTP ---------------------------------------

    /// The shared, pooled HTTP client for plain outbound calls. One
    /// client per process; a node never constructs its own. The one
    /// rule for outbound HTTP: a call on a CONNECTION goes through
    /// [`Self::open`] / [`Self::client`] (that is what signs it and
    /// records its cost); everything else goes through here. Served
    /// by the handle so every outbound byte a node sends flows
    /// through the same seam. A request it sends, and a read of its
    /// answer's body, end with the cancelled error the moment the run is
    /// cancelled.
    pub fn http(&self) -> reqwest_middleware::ClientWithMiddleware {
        let client = crate::cancellation::ends_with_run(self.handle.plain_http(), self.cancellation());
        match self.handle.effects() {
            Some(effects) => crate::retry::watch(client, effects, None),
            None => client,
        }
    }

    // ----- Being tried again (`_retry`) -------------------------------

    /// Say this node is about to do something outside weft that weft
    /// cannot see: `what` finishes "this try had already ..." ("sent the
    /// mail", "run the script"). Call it right before doing it.
    ///
    /// A program that sets `_retry` on the node has its whole body run
    /// again after a failure that may pass by itself. weft sees what the
    /// body does through ctx, and does not try again a body that already
    /// acted; what a library dials by itself is only seen when said here.
    /// Without `_retry` this does nothing. With it, a task that says it
    /// after the body ended is refused, so stop on the error (`?`). A save (`ctx.keep`) accounts
    /// for it like for everything else done before it, and a node whose
    /// work is safe to do twice says so in its metadata instead
    /// (`features.safeToRepeat`).
    ///
    /// A node with a library of its own that can reach outside is only
    /// taken with `_retry` once its metadata says it does this, or does
    /// nothing weft cannot see (`features.declaresOutsideWork`).
    ///
    /// Work that can fail knowing it did nothing (a mail its server turned
    /// away) goes through [`Self::do_outside`] instead, which takes it back.
    pub fn done_outside(&self, what: impl Into<String>) -> WeftResult<()> {
        self.handle.effects().map_or(Ok(()), |effects| effects.does(what))
    }

    /// Do `work` outside weft where weft cannot see it, saying so: like
    /// [`Self::done_outside`] right before it, except that `what` no longer
    /// counts when `work` fails with [`crate::error::temporary`], which says
    /// nothing was done. So a program's `_retry` tries the node again after
    /// a refusal that may pass, and never after the work went through.
    pub async fn do_outside<T>(&self, what: impl Into<String>, work: impl std::future::Future<Output = WeftResult<T>>) -> WeftResult<T> {
        crate::retry::acting(self.handle.effects(), Some(what.into()), work).await
    }
}

/// Which side of a node's named values a bag holds, so accessor errors
/// stamp the thing the user has to fix (the node's inputs vs the fire
/// event's payload).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BagSide {
    Inputs,
    Wake,
}

/// One bag of named values: the node's inputs (`ctx.inputs`: wired
/// values, body literals, remaining braces-config values, declared
/// defaults) or the fire event's payload fields (`ctx.wake`).
#[derive(Debug, Clone)]
pub struct ValueBag {
    values: serde_json::Map<String, Value>,
    /// The node's input names IN DECLARATION ORDER, which for a created
    /// port is the order it was written in source. `values` is a sorted
    /// map, so it cannot answer "which input came first"; a node whose
    /// behaviour depends on that order (a join picking the first branch
    /// that spoke) reads [`Self::in_order`]. `None` on wake and nested
    /// bags, which have no port list behind them; reading order there
    /// errors loud instead of iterating nothing.
    order: Option<Vec<String>>,
    side: BagSide,
    /// Why [`Self::object`] cannot hand out the whole bag as one
    /// record: `None` everywhere except a wake bag whose firing
    /// delivered a missing or non-object payload.
    no_record: Option<String>,
    /// Names of the node TYPE's own spec-declared inputs (its settings),
    /// so [`Self::custom`] can hand back just the instance data. Empty
    /// on wake and nested bags.
    spec_names: std::collections::HashSet<String>,
    /// The node's access (connection-picker) inputs, keyed by input
    /// name, carrying what the compiler stamped from the service
    /// recipe. [`Self::access`] reads the pick through this, so the
    /// metadata's `connectionOptional` is the single source of truth
    /// for whether a node runs unconnected: no body restates it.
    /// pub(crate): the node-test rig builds its bag from the manifest
    /// and fills this from the recipe, the same facts enrich stamps.
    pub(crate) access_ports: std::collections::BTreeMap<String, AccessPort>,
}

/// What [`ValueBag::access`] knows about one access input: the service
/// the widget was stamped with and whether the recipe declared the
/// connection optional.
#[derive(Debug, Clone)]
pub struct AccessPort {
    pub service: String,
    pub optional: bool,
}

impl AccessPort {
    /// The bag entry a service recipe implies: the same two facts
    /// enrich stamps onto the access widget. The node-test rig (which
    /// runs with no enrich pass) fills its bag through this, so the
    /// two derivations cannot drift.
    pub fn from_recipe(spec: &crate::access::spec::AccessSpec) -> Self {
        Self { service: spec.service.clone(), optional: spec.connection_optional }
    }
}

/// `v` with every integral float (`2.0`) turned into the integer it
/// exactly equals, at any depth; `None` when there was none to turn. A
/// float with a fractional part, or past what an `i64`/`u64` holds,
/// stays a float, so the typed read still refuses it.
fn integral_floats_as_integers(v: &Value) -> Option<Value> {
    // 2^63 and 2^64: an f64 strictly below them fits, and an integral
    // f64 IS an exact integer, so the conversion loses nothing.
    const I64_END: f64 = 9_223_372_036_854_775_808.0;
    const U64_END: f64 = 18_446_744_073_709_551_616.0;
    match v {
        Value::Number(n) if n.is_f64() => {
            let f = n.as_f64()?;
            if f.fract() != 0.0 || !f.is_finite() {
                None
            } else if (-I64_END..I64_END).contains(&f) {
                Some(Value::from(f as i64))
            } else if (0.0..U64_END).contains(&f) {
                Some(Value::from(f as u64))
            } else {
                None
            }
        }
        Value::Array(items) => {
            let turned: Vec<Option<Value>> = items.iter().map(integral_floats_as_integers).collect();
            turned.iter().any(Option::is_some).then(|| {
                Value::Array(items.iter().zip(turned).map(|(item, t)| t.unwrap_or_else(|| item.clone())).collect())
            })
        }
        Value::Object(fields) => {
            let turned: Vec<Option<Value>> = fields.values().map(integral_floats_as_integers).collect();
            turned.iter().any(Option::is_some).then(|| {
                Value::Object(
                    fields.iter().zip(turned).map(|((k, item), t)| (k.clone(), t.unwrap_or_else(|| item.clone()))).collect(),
                )
            })
        }
        _ => None,
    }
}

impl ValueBag {
    pub fn inputs(
        values: serde_json::Map<String, Value>,
        spec_names: std::collections::HashSet<String>,
        order: Vec<String>,
    ) -> Self {
        Self {
            values,
            order: Some(order),
            side: BagSide::Inputs,
            no_record: None,
            spec_names,
            access_ports: Default::default(),
        }
    }

    /// The wake bag: the fire payload's top-level fields when the
    /// payload is a JSON object, empty otherwise. Every named read on a
    /// non-object payload therefore errors as "missing", which is the
    /// honest answer: there is no such field. The bag remembers the
    /// missing/non-object case so [`Self::object`] can fail loud.
    pub fn wake(payload: Option<&Value>) -> Self {
        let no_record = match payload {
            Some(Value::Object(_)) => None,
            Some(other) => Some(format!("wake payload is not an object: {other}")),
            None => Some("no wake payload was delivered for this firing".into()),
        };
        let values = payload.and_then(Value::as_object).cloned().unwrap_or_default();
        Self {
            values,
            order: None,
            side: BagSide::Wake,
            no_record,
            spec_names: Default::default(),
            access_ports: Default::default(),
        }
    }

    /// The whole bag as one record. The inputs bag always has one; a
    /// wake bag fails loud when the firing delivered a missing or
    /// non-object payload: substituting an empty record would silently
    /// fabricate an "every field absent" reading downstream.
    pub fn object(&self) -> WeftResult<&serde_json::Map<String, Value>> {
        match &self.no_record {
            None => Ok(&self.values),
            Some(reason) => Err(self.err(reason.clone())),
        }
    }

    /// [`Self::object`] as one OWNED record value, for the sites that
    /// hand the whole bag onward (fanning a wake payload out, seeding a
    /// form's prefill). Same loudness as `object` on a wake bag whose
    /// firing delivered a missing or non-object payload.
    pub fn record(&self) -> WeftResult<Value> {
        Ok(Value::Object(self.object()?.clone()))
    }

    /// The side's word for one named value, used in every error message.
    fn noun(&self) -> &'static str {
        match self.side {
            BagSide::Inputs => "input",
            BagSide::Wake => "wake field",
        }
    }

    fn err(&self, message: String) -> WeftError {
        // Both sides are inputs of the firing: one delivered by
        // wires/config, one by the wake event.
        WeftError::Input(message)
    }

    /// Read the required value `name`, typed. Errors loud when absent or
    /// when the value doesn't deserialize into `T`.
    pub fn get<T: DeserializeOwned>(&self, name: &str) -> WeftResult<T> {
        let v = self
            .values
            .get(name)
            .ok_or_else(|| self.err(format!("missing required {} '{name}'", self.noun())))?;
        self.read(name, v)
    }

    /// Deserialize one value of `name` into `T`. A number is a number:
    /// a wire carries `2.0` where a whole-number widget's input held
    /// `2`, so when the value as it stands does not read, it is read
    /// again with every integral float as the integer it exactly is. A
    /// reader that takes floats (or the raw value) gets the value
    /// untouched, and a fractional or out-of-range number still fails
    /// with serde's message naming it.
    fn read<T: DeserializeOwned>(&self, name: &str, v: &Value) -> WeftResult<T> {
        serde_json::from_value(v.clone()).or_else(|e| {
            integral_floats_as_integers(v)
                .and_then(|whole| serde_json::from_value(whole).ok())
                .ok_or_else(|| self.err(format!("{} '{name}': {e}", self.noun())))
        })
    }

    /// Read the optional value `name`, typed. Absent or explicitly null
    /// is `Ok(None)`; a PRESENT value that doesn't deserialize into `T`
    /// still errors loud, never a silent `None`.
    pub fn opt<T: DeserializeOwned>(&self, name: &str) -> WeftResult<Option<T>> {
        match self.values.get(name) {
            None => Ok(None),
            Some(v) if v.is_null() => Ok(None),
            Some(v) => self.read(name, v).map(Some),
        }
    }

    /// Read the value `name` with a default: absent means `default`, but
    /// a present wrong-typed value still errors loud. The blessed
    /// pattern for defaulted knobs; never `.get(..).unwrap_or(..)`,
    /// which would swallow a real type error into the default.
    pub fn get_or<T: DeserializeOwned>(&self, name: &str, default: T) -> WeftResult<T> {
        Ok(self.opt(name)?.unwrap_or(default))
    }

    /// Read `name` as a LIST, accepting the one-or-many wire shapes:
    /// absent or null is an empty list, an array is itself, and a
    /// single value is a one-item list. Each element deserializes into
    /// `T`, and a wrong-typed element errors loud, never a silent drop.
    /// The one normalizer for every input that means "one or more X"
    /// (recipients, labels, attachments).
    pub fn list<T: DeserializeOwned>(&self, name: &str) -> WeftResult<Vec<T>> {
        let elems: Vec<Value> = match self.values.get(name) {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(items)) => items.clone(),
            Some(single) => vec![single.clone()],
        };
        elems
            .into_iter()
            .map(|v| self.read(name, &v))
            .collect()
    }

    /// Read the picked connection on the access input `name`. `Some`
    /// when a connection is picked; `None` when none is AND the service
    /// recipe declared `connectionOptional` (the node runs
    /// unconnected). A missing pick on a required connection errors
    /// naming the service, and reading a non-access input this way is
    /// its own loud error. The metadata is the single source of truth:
    /// no node body declares whether its connection is required.
    pub fn access(&self, name: &str) -> WeftResult<Option<crate::access::Access>> {
        let Some(port) = self.access_ports.get(name) else {
            return Err(self.err(format!(
                "{} '{name}' is not an access (connection picker) input",
                self.noun()
            )));
        };
        match self.opt::<crate::access::Access>(name)? {
            Some(marker) => Ok(Some(marker)),
            None if port.optional => Ok(None),
            None => Err(self.err(format!(
                "no {} connection picked; connect one on the node",
                port.service
            ))),
        }
    }

    /// The raw value behind `name`, if any. For pass-through reads that
    /// must not reinterpret the value; a REQUIRED raw read is
    /// `get::<Value>(name)`.
    pub fn raw(&self, name: &str) -> Option<&Value> {
        self.values.get(name)
    }

    /// The OBJECT behind `name` as its own bag, with the full accessor
    /// family. The one-call way to consume a config-node's output (or
    /// any object-valued input): absent/null reads as an EMPTY bag
    /// (every knob at its default), while a present non-object value
    /// errors loud, never a silent empty.
    pub fn nested(&self, name: &str) -> WeftResult<ValueBag> {
        let values = match self.values.get(name) {
            None | Some(Value::Null) => serde_json::Map::new(),
            Some(Value::Object(map)) => map.clone(),
            Some(other) => {
                return Err(self.err(format!(
                    "{} '{name}' is not an object: {other}",
                    self.noun()
                )))
            }
        };
        Ok(Self {
            values,
            order: None,
            side: self.side,
            no_record: None,
            spec_names: Default::default(),
            access_ports: Default::default(),
        })
    }

    /// Iterate over every named value (name + raw value), the node's
    /// own settings included. For forwarding nodes; a node projecting
    /// its instance DATA inputs wants [`Self::custom`] instead.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.values.iter()
    }

    /// The node's instance DATA inputs: every entry except the node
    /// type's own spec-declared settings (`code` on ExecPython,
    /// `title`/`fields` on a form node). What remains is what exists
    /// on THIS instance only: custom header ports, form-derived
    /// ports, carry ghosts. Nodes that project "whatever the user
    /// wired in" (Python variable bindings, form prefill data) read
    /// this instead of hardcoding their own setting names.
    ///
    /// Iteration projections only: `iter` = everything, `declared` =
    /// the type's own declared inputs, `custom` = the instance
    /// extras. NAMED reads (`get`/`opt`/`get_or`/`raw`) are one
    /// uniform surface over all of them.
    pub fn custom(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.values.iter().filter(|(k, _)| !self.spec_names.contains(k.as_str()))
    }

    /// The input ports this instance created on top of its type's own
    /// (`ExecPython(photo: Image)`'s `photo`), in the order they were
    /// written, whether or not anything arrived on them this firing.
    /// [`Self::custom`] only holds values that arrived; a node whose
    /// inputs ARE the author's port list (Python variables, a template's
    /// ports) needs every port, a silent one included. The language's
    /// gate ports (`_should_flow`) are never on the list. Empty on a
    /// wake or nested bag, which have no port list behind them.
    pub fn created(&self) -> impl Iterator<Item = &String> {
        self.order.iter().flatten().filter(|name| !self.spec_names.contains(name.as_str()))
    }

    /// The values behind the named holes of a text, in hole order.
    ///
    /// A node whose input ports ARE its parameters (a SQL query
    /// reading `$user_id`, a template reading `{{user}}`) has the same
    /// job twice over: every hole needs a port, and every custom port
    /// needs a hole. Both mismatches are the author's, and both
    /// refusals have to name the thing they wrote, so the matching
    /// lives here instead of once per node. `what` is the node's own
    /// word for the text ("query", "template"), `spell` writes a name
    /// back the way that text spells a hole, and `declare` is the
    /// header the refusal tells them to write.
    ///
    /// A hole naming no port at all is an error rather than a null: a
    /// placeholder reading nothing is a bug to name, not a value to
    /// invent. A port with no hole is an error too: a wired value the
    /// text never reads is a typo waiting to be found in production.
    ///
    /// A hole naming a port the node DECLARED, which this firing
    /// delivered nothing on, reads as `null`. That is the author
    /// writing `photo?: File` and sending a card with no picture: they
    /// said the value may be absent, so absent is an answer, not a
    /// mistake. The hole's own text decides what null means there (a
    /// SQL parameter binds SQL NULL against any column), exactly as if
    /// a null had arrived on the wire, which is how `opt` already
    /// reads the two.
    ///
    /// Nothing tracks optionality here and nothing needs to: a
    /// REQUIRED port that delivered nothing skips the whole firing
    /// before a body ever runs (see `run::skip`), so a declared port
    /// that is absent while the node runs was always an optional one.
    pub fn for_holes(
        &self,
        holes: &[String],
        what: &str,
        spell: impl Fn(&str) -> String,
        declare: impl Fn(&str) -> String,
    ) -> WeftResult<Vec<&Value>> {
        const ABSENT: &Value = &Value::Null;
        let ports: std::collections::BTreeMap<&String, &Value> = self.custom().collect();
        let arrived: Vec<&str> = ports.keys().map(|k| k.as_str()).collect();
        let mut values = Vec::with_capacity(holes.len());
        for hole in holes {
            if let Some(value) = ports.get(hole) {
                values.push(*value);
                continue;
            }
            // A port the author created that stayed silent this firing:
            // they said it may be absent, so the hole reads null. A hole
            // naming no created port is the author's mistake, one naming
            // the node type's own setting (`{{template}}`) included.
            if self.created().any(|port| port == hole) {
                values.push(ABSENT);
                continue;
            }
            return Err(self.err(format!(
                "the {what} reads `{}` but the node has no `{hole}` input; declare the port on \
                 the node (`{}`) and wire it. Ports that arrived: [{}]",
                spell(hole),
                declare(hole),
                arrived.join(", ")
            )));
        }
        for port in ports.keys() {
            if !holes.iter().any(|h| h == *port) {
                return Err(self.err(format!(
                    "the `{port}` input is wired but the {what} never reads `{}`; read it, or \
                     drop the port. Holes in the {what}: [{}]",
                    spell(port),
                    holes.iter().map(|h| spell(h)).collect::<Vec<_>>().join(", ")
                )));
            }
        }
        Ok(values)
    }

    /// Every input the firing DELIVERED, in the node's port order (a
    /// created port's order is where it was written in source). A port
    /// that arrived closed, or that the node never declared, is absent:
    /// the pair is the name and the value that came in.
    ///
    /// The one way to ask "which input came first", so a node that
    /// answers by order (a join) and the author reading the file agree.
    /// Errors on a wake or nested bag: those have no port list behind
    /// them, so there is no order to read.
    pub fn in_order(&self) -> WeftResult<impl Iterator<Item = (&String, &Value)>> {
        match &self.order {
            Some(order) => {
                Ok(order.iter().filter_map(|name| self.values.get_key_value(name)))
            }
            None => Err(self.err(
                "this bag has no port list behind it, so there is no order to read".to_string(),
            )),
        }
    }

    /// The complement of [`Self::custom`]: only the node TYPE's own
    /// spec-declared inputs (its settings), without the instance
    /// extras. For forwarding nodes that project "my settings as one
    /// record" while custom ports carry separate data.
    pub fn declared(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.values.iter().filter(|(k, _)| self.spec_names.contains(k.as_str()))
    }
}

/// The run-time recheck of a node's rules reads its input bag: what the
/// body would read with [`ValueBag::raw`].
impl crate::rules::Arrived for ValueBag {
    fn value(&self, name: &str) -> Option<&Value> {
        self.raw(name)
    }
}

/// Build a node's ONE input bag for a firing. `delivered` is what the
/// ready paths handed over: wired pulse values plus every constant the
/// source wrote for a port (`node.port_literals`, whichever spelling
/// wrote it, delivered the same way a wire is). On top of that, declared
/// defaults fill the declared inputs still absent, unless the input's
/// wire arrived CLOSED (`closed_ports`): a closure means upstream
/// produced nothing, and silently substituting the default would mask
/// that. Nothing else reaches the bag: `node.config` holds only what is
/// not a port (compiler and editor plumbing, a loop's knobs), which the
/// engine reads off the definition directly.
///
/// No name is special: an object wired to an input (a config node's
/// output, say) arrives AS that object, and the node decides what to
/// read out of it.
///
/// Errs on a broken spec or a malformed widget handle (an access
/// widget missing its compiler-stamped service, a remote_select pick
/// object without a string id): the firing fails loud instead of the
/// node reading a shape it can never hold.
pub fn node_input_bag(
    node: &crate::project::NodeDefinition,
    frames: &crate::frames::LoopFrames,
    mut delivered: serde_json::Map<String, Value>,
    closed_ports: &[String],
) -> Result<ValueBag, String> {
    // Each port's type where this firing runs (a node inside an included
    // file has the types its site gave it).
    let types = node.types_at(&crate::frames::call_path(frames));
    crate::run::ready::drop_blank_texts(&mut delivered, |name| node.inputs.iter().any(|i| i.name == name && crate::run::ready::blank_can_be_absent(i)));
    for input in &node.inputs {
        let Some(default) = &input.default else { continue };
        if closed_ports.iter().any(|p| p == &input.name) {
            continue;
        }
        // A delivered null is a value only on a port whose type admits
        // Null; on any other port it is "nothing arrived" and the
        // default fills it like an absent input.
        let absent = match delivered.get(&input.name) {
            None => true,
            Some(Value::Null) => !types.input(&input.name).is_some_and(|ty| ty.port_value_type().contains_null()),
            Some(_) => false,
        };
        if absent {
            delivered.insert(input.name.clone(), default.clone());
        }
    }

    // Connection inputs get their metadata threaded onto the value, so
    // node bodies do TYPED extraction with zero name literals: an
    // `access` (connect-button) input's stored `{id, identity}` handle
    // becomes the full Access marker carrying the widget's stamped
    // service (read back via `get::<Access>`), and a remote_select's
    // stored `{id, label}` pick becomes the bare id string the node
    // reads (the label is an editor-side display cache, never data).
    // The rewrite exists only in the bag; the config value on disk /
    // in the journal is untouched.
    let mut access_ports = std::collections::BTreeMap::new();
    for input in &node.inputs {
        if let (Some(widget), Some(value)) = (&input.widget, delivered.get(&input.name)) {
            widget
                .check_handle_shape(value)
                .map_err(|e| format!("input '{}': {e}; re-pick it in the editor", input.name))?;
        }
        match &input.widget {
            Some(crate::node::Widget::Access { service: Some(service), optional }) => {
                access_ports.insert(
                    input.name.clone(),
                    AccessPort { service: service.clone(), optional: *optional },
                );
                let Some(obj) = delivered.get(&input.name).and_then(Value::as_object) else {
                    // Not connected yet: leave the input absent so a
                    // REQUIRED read errors as a missing input, and an
                    // optional read honestly answers None (the
                    // works-without-a-connection case).
                    delivered.remove(&input.name);
                    continue;
                };
                let id = obj.get("id").and_then(Value::as_str).expect("checked above");
                let identity =
                    obj.get("identity").and_then(Value::as_str).map(|s| s.to_string());
                let marker = crate::access::Access::new(id, service.clone(), identity).to_value();
                delivered.insert(input.name.clone(), marker);
            }
            // The service is stamped by the compiler (enrich) from the
            // connection's recipe (`crate::access::callers::connection_field`);
            // a value reaching a firing on an access widget without one is
            // a broken node spec, and building a marker without a service
            // would misroute every downstream resolution. A node checking
            // no caller leaves its widget unstamped and the field empty.
            Some(crate::node::Widget::Access { service: None, .. }) if delivered.contains_key(&input.name) => {
                return Err(format!(
                    "input '{}': access widget carries no service stamp (the compiler \
                     stamps it from the node metadata's `service` recipe); the node spec \
                     is broken, rebuild the project",
                    input.name
                ));
            }
            Some(crate::node::Widget::RemoteSelect { .. }) => {
                // Only the OBJECT form is unwrapped; a non-object value
                // is a pasted raw id and passes through untouched.
                if let Some(obj) = delivered.get(&input.name).and_then(Value::as_object) {
                    let id = obj.get("id").and_then(Value::as_str).expect("checked above").to_string();
                    delivered.insert(input.name.clone(), Value::String(id));
                }
            }
            _ => {}
        }
        stamp_required_access(
            &input.name,
            input.requires_scopes.as_deref().unwrap_or_default(),
            input.requires_values.as_deref().unwrap_or_default(),
            &mut delivered,
        );
    }

    // `_should_flow` is the LANGUAGE's port, not the node's: it decides
    // whether this firing happens at all, which the engine has already
    // acted on by the time a bag is built. Dropped AFTER the delivered /
    // config / default layering above, so no layer can put it back, and
    // a node's own data never carries it (an ExecPython would otherwise
    // find a `_should_flow` variable it never declared).
    delivered.remove(crate::run::skip::SHOULD_FLOW_PORT);
    delivered.remove(crate::run::skip::SHOULD_NOT_FLOW_PORT);

    let spec_names = node
        .inputs
        .iter()
        .filter(|i| i.from_spec)
        .map(|i| i.name.clone())
        .collect();
    let order = node
        .inputs
        .iter()
        .map(|i| i.name.clone())
        .filter(|name| !crate::run::skip::is_gate_port(name))
        .collect();
    let mut bag = ValueBag::inputs(delivered, spec_names, order);
    bag.access_ports = access_ports;
    Ok(bag)
}

/// A consumer input declaring `requiresScopes`/`requiresValues` stamps
/// them onto whatever access marker arrived on it (wired from an
/// access node), so resolution can hold a VERIFIED connection to
/// them. A non-marker value is left alone; the read fails loud there.
pub(crate) fn stamp_required_access(
    name: &str,
    required_scopes: &[String],
    required_values: &[String],
    delivered: &mut serde_json::Map<String, Value>,
) {
    if required_scopes.is_empty() && required_values.is_empty() {
        return;
    }
    if let Some(value) = delivered.get(name) {
        if let Ok(access) = crate::access::Access::from_value(value) {
            delivered.insert(
                name.to_string(),
                access
                    .with_required_permissions(required_scopes.to_vec())
                    .with_required_values(required_values.to_vec())
                    .to_value(),
            );
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

/// HTTP method for [`EndpointHandle::call`]. GET / POST cover the
/// catalog node patterns today. Add PUT / DELETE / PATCH when a
/// real need surfaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EndpointMethod {
    Get,
    Post,
}

/// Resolved handle for one infra endpoint: one of the node's own
/// (`ctx.endpoint(name)`) or one another infra node shared
/// (`ctx.endpoint_of(&handle)`). One broker round-trip resolves the
/// URL, the handle caches it. After that:
///
///   - `.url()` is a sync getter for the bare install-internal URL
///     (e.g. for a signal that subscribes to the service);
///   - `.call(method, path, body)` issues an HTTP request to the
///     cached URL + `path` and returns the JSON response;
///   - `.action(name, payload)` speaks the infra action envelope;
///   - `.infra_handle()` is the value to emit so other nodes reach it.
///
/// One handle, one round-trip. No duplicate `endpoint_url`+`endpoint_call`
/// pattern.
#[derive(Clone)]
pub struct EndpointHandle {
    handle: Arc<dyn ContextHandle>,
    /// Which endpoint this is, by name: what other nodes resolve.
    infra: crate::infra::InfraHandle,
    url: String,
    public_url: Option<String>,
}

/// The host and port an infra endpoint URL addresses.
///
/// ONE definition: the runtime needs it to know whether the address
/// answers yet, and a node needs it to hand the two halves to a client
/// that stores them apart (every database client does). A default port
/// counts as a port, which is the trap in doing this by hand: an
/// address on 80 carries no explicit port and must not read as "no
/// port at all".
pub fn endpoint_host_and_port(url: &str) -> WeftResult<(String, u16)> {
    host_and_port_of(&parse_endpoint(url)?, url)
}

/// The `host:port` an endpoint URL is dialled at, or `None` when there
/// is nothing to dial: a UDP endpoint has no connection to open.
///
/// Here beside [`endpoint_host_and_port`], so the URL is parsed once
/// and the "not a URL" refusal is worded once. An address that is not
/// a URL with a host and a port is refused rather than guessed at.
pub fn endpoint_socket_address(url: &str) -> WeftResult<Option<String>> {
    let parsed = parse_endpoint(url)?;
    if parsed.scheme() == "udp" {
        return Ok(None);
    }
    let (host, port) = host_and_port_of(&parsed, url)?;
    // A bare IPv6 host has to go back inside brackets to be a socket
    // address; every other host is already one.
    Ok(Some(if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }))
}

fn parse_endpoint(url: &str) -> WeftResult<url::Url> {
    url::Url::parse(url)
        .map_err(|e| WeftError::Config(format!("the endpoint address '{url}' is not a URL: {e}")))
}

fn host_and_port_of(parsed: &url::Url, url: &str) -> WeftResult<(String, u16)> {
    match (parsed.host_str(), parsed.port_or_known_default()) {
        // An IPv6 host is bracketed inside a URL and bare everywhere
        // else; hand back what a client dials, not what a URL writes.
        (Some(host), Some(port)) => Ok((
            host.trim_start_matches('[').trim_end_matches(']').to_string(),
            port,
        )),
        _ => Err(WeftError::Config(format!(
            "the endpoint address '{url}' carries no host and port"
        ))),
    }
}

impl EndpointHandle {
    /// The host and port this endpoint answers on, for a client that
    /// stores the two apart (every database client does) rather than
    /// taking a URL.
    pub fn host_and_port(&self) -> WeftResult<(String, u16)> {
        endpoint_host_and_port(&self.url)
    }

    /// The address the project's own workers reach this endpoint at. No
    /// broker call; the URL was resolved by `ctx.endpoint(name)`. A
    /// signal given this address (a `PollEndpoint` a run parks on, an
    /// `SseSubscribe`) works too: every platform gives an endpoint one
    /// address, which the listener reaches as the workers do.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The address a caller outside the install reaches this endpoint
    /// at, to hand to whoever calls in (a provider's webhook target, a
    /// browser). `Some` only for an `Expose::Public` endpoint, on an
    /// install that has a front-door address. The node declares
    /// `/hooks`; this is `<front door>/infra/<project>/<instance>/hooks`,
    /// which the door rewrites back to `/hooks` on the way in.
    pub fn public_url(&self) -> Option<&str> {
        self.public_url.as_deref()
    }

    /// HTTP call to this endpoint. `path` MUST start with `/`; build one
    /// out of values with `access::client::url("", &[..])?`, which
    /// encodes every segment. `body` is serialized as JSON for POST
    /// (None = no body). Returns the JSON response. Non-2xx, network
    /// errors, and non-JSON bodies all surface as `WeftError`, and the
    /// call ends with the cancelled error the moment the run is
    /// cancelled. The cached URL is what gets used; no second broker
    /// round-trip.
    pub async fn call(
        &self,
        method: EndpointMethod,
        path: &str,
        body: Option<Value>,
    ) -> WeftResult<Value> {
        if !path.starts_with('/') {
            return Err(WeftError::Config(format!(
                "EndpointHandle::call path must start with '/': got '{path}'"
            )));
        }
        let acts = match method {
            EndpointMethod::Get => None,
            EndpointMethod::Post => Some(format!("sent a POST request to '{path}' of the node's infra")),
        };
        let call = async { self.handle.cancellation().race(self.handle.endpoint_call(&self.url, method, path, body)).await? };
        crate::retry::acting(self.handle.effects(), acts, call).await
    }

    /// Ask the service to run one action, through the action envelope
    /// every infra endpoint with actions speaks (`POST /action`, see
    /// [`crate::infra::action`]), and hand back its `result`. A refusal
    /// the service answers with a 200 (`result.error`) fails just as
    /// loudly as a non-2xx.
    ///
    pub async fn action(&self, name: &str, payload: Value) -> WeftResult<Value> {
        use crate::infra::action::{action_request, action_result, ACTION_PATH};
        let answer = self
            .call(EndpointMethod::Post, ACTION_PATH, Some(action_request(name, payload)))
            .await?;
        action_result(name, answer).map_err(crate::error::node_error)
    }

    /// The value that lets another node reach this endpoint: emit it on
    /// an output port typed `Infra`, and a node wired to that port
    /// resolves it with `ctx.endpoint_of(&handle)`. It names the
    /// endpoint, never the address, so it survives a redeploy that
    /// moves the service.
    pub fn infra_handle(&self) -> &crate::infra::InfraHandle {
        &self.infra
    }
}

/// Scoped handle on the tenant's storage, minted by
/// [`RunContext::storage`]. Every verb delegates to the
/// `ContextHandle` storage methods; the handle itself only carries
/// the chosen scope.
///
/// File-addressed verbs take the file's parsed HANDLE
/// ([`crate::storage::FileHandle`]): the typed address a
/// `get::<FileHandle>` extraction or a generated inputs field hands
/// back; a raw value in hand parses via `FileHandle::from_value`
/// (which accepts the `__weft_<kind>__` marker or a bare key string).
/// Verbs that only make sense on bucket-stored bytes (`delete`,
/// `keep`) error loud on a url-backed handle.
#[derive(Clone)]
pub struct StorageHandle {
    handle: Arc<dyn ContextHandle>,
    scope: crate::storage::StorageScope,
    /// What the next put is a copy OF; see [`Self::identified`].
    identity: Option<String>,
    /// How long links to the files this handle stores live; see
    /// [`Self::link_lifetime`].
    link_secs: Option<u64>,
}

impl StorageHandle {
    /// Name what the file about to be stored is a copy of, so storing
    /// it twice stores it once.
    ///
    /// A node that pulls a thing by a stable id (a WhatsApp message, a
    /// document at a provider) would otherwise download and store a
    /// fresh copy every time a run asks. With an identity on the put,
    /// the storage service answers a second put of the same identity
    /// in the same scope with the file it already holds, and no bytes
    /// move. Pair it with the project scope so the copy outlives the
    /// run that first fetched it:
    ///
    /// ```ignore
    /// ctx.storage(StorageScope::Project)
    ///     .identified(format!("whatsapp:{message_id}"))
    ///     .put_from_url(&url, None, None, None)
    ///     .await?
    /// ```
    ///
    /// The identity is a label, scoped to the handle's scope: the same
    /// string in two projects is two files. Choose one that names the
    /// SOURCE (`<service>:<id>`), never the content.
    pub fn identified(mut self, identity: impl Into<String>) -> Self {
        self.identity = Some(identity.into());
        self
    }

    /// Make every link handed out for the files this handle stores live
    /// `lifetime` (rounded down to whole seconds) rather than the default
    /// fifteen minutes ([`crate::storage::DEFAULT_LINK_SECS`]): the value
    /// a put answers carries it (`linkSecs`), and every link made from
    /// that value, by any node, lives that long. Fix it, or thread a node
    /// input of your own into it:
    ///
    /// ```ignore
    /// ctx.storage(StorageScope::Project)
    ///     .link_lifetime(Duration::from_secs(2 * 3600))?
    ///     .put(bytes, "video/mp4", "clip.mp4", None)
    ///     .await?
    /// ```
    ///
    /// A link lives one second to seven days (the longest a storage
    /// signature allows); a lifetime outside that is refused here, with
    /// [`WeftError::Input`].
    pub fn link_lifetime(mut self, lifetime: std::time::Duration) -> WeftResult<Self> {
        self.link_secs = Some(crate::storage::checked_link_secs(lifetime.as_secs()).map_err(WeftError::Input)?);
        Ok(self)
    }

    /// `stored` (a stored-file value a put answered) carrying this
    /// handle's link lifetime, when it has one.
    fn with_link_lifetime(&self, stored: Value) -> WeftResult<Value> {
        if self.link_secs.is_none() {
            return Ok(stored);
        }
        Ok(self.linked_like(crate::storage::StoredFile::from_value(&stored)?, None))
    }

    /// `file` as a value handing out links of this handle's lifetime,
    /// else of `kept` (the lifetime the value it was made from carried).
    fn linked_like(&self, mut file: crate::storage::StoredFile, kept: Option<u64>) -> Value {
        file.link_secs = self.link_secs.or(kept);
        file.to_value()
    }

    /// The link lifetime the value behind `file` carries.
    fn kept_link_secs(file: &crate::storage::FileHandle) -> Option<u64> {
        match file {
            crate::storage::FileHandle::Key { link_secs, .. } => *link_secs,
            crate::storage::FileHandle::Url { .. } => None,
        }
    }

    /// Store `bytes` under this handle's scope. Returns the
    /// self-describing stored-file value (`key` + `mimeType` +
    /// `sizeBytes` + `filename`, NO url) to emit downstream. Every put
    /// is a NEW file under a fresh key; to change a file's content in
    /// place, use [`Self::replace`].
    ///
    /// `keep` is the file's deadline, renewed by every access: the file
    /// is deleted once nobody has touched it for that long, or with its
    /// owner if that comes first. `None` and `KeepTtl::Never` give it
    /// none, so it lives as long as its scope says: a run file until its
    /// run's record is deleted, a project file until its project is, an
    /// instance or shared file until somebody deletes it.
    pub async fn put(
        &self,
        bytes: impl Into<bytes::Bytes>,
        mime_type: &str,
        filename: &str,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        let bytes = bytes.into();
        let declared_size = Some(bytes.len() as u64);
        let put = self.handle.storage_put(
            &self.scope,
            self.identity.as_deref(),
            self.ends_with_run(crate::storage::bytes_stream(bytes)),
            mime_type,
            filename,
            keep,
            declared_size,
        );
        let stored = self.storing(filename, keep, put).await.map_err(|e| self.or_cancelled(e))?;
        self.with_link_lifetime(stored)
    }

    /// Run `store`, which stores a new file: marked as something this try
    /// does (`crate::retry`) where a second one would stay beside it. A
    /// file of the run alone goes with the run, and an identified one is
    /// stored once.
    async fn storing(
        &self,
        filename: &str,
        keep: Option<crate::storage::KeepTtl>,
        store: impl std::future::Future<Output = WeftResult<Value>>,
    ) -> WeftResult<Value> {
        let goes_with_the_run = matches!(self.scope, crate::storage::StorageScope::Run) && keep.is_none();
        let effects = self.handle.effects().filter(|_| !goes_with_the_run && self.identity.is_none());
        let acts = effects.is_some().then(|| format!("stored the file '{filename}'"));
        crate::retry::acting(effects, acts, store).await
    }

    /// Streaming variant of [`Self::put`]: pipe an incoming body
    /// (an HTTP response, a transform's output) straight into
    /// storage without buffering the whole file. The write ends with the
    /// cancelled error the moment the run is cancelled, and nothing is
    /// stored then.
    pub async fn put_stream(
        &self,
        stream: crate::storage::ByteStream,
        mime_type: &str,
        filename: &str,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        let put = self.handle.storage_put(
            &self.scope,
            self.identity.as_deref(),
            self.ends_with_run(stream),
            mime_type,
            filename,
            keep,
            None,
        );
        let stored = self.storing(filename, keep, put).await.map_err(|e| self.or_cancelled(e))?;
        self.with_link_lifetime(stored)
    }

    /// `value` stored as a JSON file under this handle's scope
    /// (`application/json`), for a result too big to ride a wire (a
    /// transcript, a conversation): the stored-file value to emit, as
    /// [`Self::put`] answers it.
    pub async fn put_json<T: serde::Serialize + ?Sized>(
        &self,
        value: &T,
        filename: &str,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        let bytes = serde_json::to_vec(value)
            .map_err(|e| WeftError::NodeFailed(format!("{filename} as JSON: {e}")))?;
        self.put(bytes, "application/json", filename, keep).await
    }

    /// `stream`, ending with the cancelled error the moment the run is
    /// cancelled: every byte that moves between a node and storage moves
    /// through one.
    fn ends_with_run(&self, stream: crate::storage::ByteStream) -> crate::storage::ByteStream {
        Box::pin(crate::cancellation::guarded(stream, self.handle.cancellation(), crate::cancellation::cancelled_io))
    }

    /// A write's failure, as the cancel it is when the run was cancelled
    /// under it: the storage service words a stream that broke off in its
    /// own error, which would otherwise fail the node.
    fn or_cancelled(&self, error: WeftError) -> WeftError {
        if self.handle.cancellation().is_cancelled() {
            WeftError::Cancelled
        } else {
            error
        }
    }

    /// Overwrite a stored file's content with `bytes`, whatever it holds
    /// now, in place: the file keeps its key (so every reference already
    /// handed out now reads the new content), its scope, name, type and
    /// lifetime, and a reader sees either the old bytes or the new ones,
    /// never a mix. Returns the file's value with its new `sizeBytes` and
    /// `version`, handing out links as long as `file` did (or this
    /// handle's [`Self::link_lifetime`]). Explicit only: a put never
    /// overwrites anything. To
    /// CHANGE what is there (append a line, update a field), use
    /// [`Self::edit`], which never loses another write's change. The
    /// handle's scope plays no part (the key carries its own); a
    /// url-backed file has nothing in storage to overwrite and errors
    /// loud, as does an asset.
    pub async fn replace(
        &self,
        file: &crate::storage::FileHandle,
        bytes: impl Into<bytes::Bytes>,
    ) -> WeftResult<Value> {
        let key = Self::bucket_key(file, "replace")?;
        let bytes = bytes.into();
        let mut waited = BusyWait::new(key);
        let stored = loop {
            match self.write_once(key, None, &bytes).await? {
                crate::storage::ReplaceOutcome::Replaced(stored) => break stored,
                crate::storage::ReplaceOutcome::Busy => waited.wait(&self.handle).await?,
                crate::storage::ReplaceOutcome::Stale => {
                    return Err(WeftError::NodeFailed(format!(
                        "storage replace of '{key}' was refused as stale without naming a version; \
                         the storage service broke its contract"
                    )))
                }
            }
        };
        self.handle
            .record_file_edit(crate::storage::FileEdit {
                key: stored.key.clone(),
                filename: stored.filename.clone(),
                from_version: None,
                to_version: stored.version,
                diff: crate::storage::diff::overwrite_note(stored.size_bytes),
            })
            .await?;
        Ok(self.linked_like(stored, Self::kept_link_secs(file)))
    }

    /// Change a stored file's content in place: read it, hand its bytes
    /// to `change`, write what it returns. Another write of the same
    /// file (a parallel loop iteration, another run on a project file)
    /// can never be lost: the write only lands on the content `change`
    /// read, and if the file moved on in between, it is read again and
    /// `change` runs again on the new content. So `change` must be a
    /// pure function of the bytes it is given (no counter it bumps, no
    /// call it makes). Returning the bytes unchanged writes nothing.
    ///
    /// Every change is recorded for the run's inspector as a readable
    /// diff of the file (cut to a readable size; a file that is not text
    /// shows its old and new size). Returns the file's value at its new
    /// version, the same key as before, handing out links as long as
    /// `file` did (or this handle's [`Self::link_lifetime`]).
    pub async fn edit<F>(&self, file: &crate::storage::FileHandle, change: F) -> WeftResult<Value>
    where
        F: Fn(&[u8]) -> WeftResult<Vec<u8>>,
    {
        let key = Self::bucket_key(file, "edit")?;
        let mut waited = BusyWait::new(key);
        loop {
            let (meta, old) = self.get_bytes(file).await?;
            let new = bytes::Bytes::from(change(&old)?);
            if new == old {
                return Ok(self.linked_like(crate::storage::StoredFile::from(&meta), Self::kept_link_secs(file)));
            }
            match self.write_once(key, Some(meta.version), &new).await? {
                crate::storage::ReplaceOutcome::Replaced(stored) => {
                    self.handle
                        .record_file_edit(crate::storage::FileEdit {
                            key: stored.key.clone(),
                            filename: stored.filename.clone(),
                            from_version: Some(meta.version),
                            to_version: stored.version,
                            diff: crate::storage::diff::edit_diff(&meta.mime_type, &old, &new),
                        })
                        .await?;
                    return Ok(self.linked_like(stored, Self::kept_link_secs(file)));
                }
                crate::storage::ReplaceOutcome::Stale => continue,
                crate::storage::ReplaceOutcome::Busy => waited.wait(&self.handle).await?,
            }
        }
    }

    /// One attempt at writing `bytes` over the file at `key`.
    async fn write_once(
        &self,
        key: &str,
        expected_version: Option<u64>,
        bytes: &bytes::Bytes,
    ) -> WeftResult<crate::storage::ReplaceOutcome> {
        use crate::storage::ReplaceOutcome;
        let effects = self.handle.effects();
        let acts = effects.is_some().then(|| format!("changed the stored file '{key}'"));
        let replace = self.handle.storage_replace(
            key,
            expected_version,
            crate::storage::bytes_stream(bytes.clone()),
            Some(bytes.len() as u64),
        );
        let changed_nothing = |outcome: &ReplaceOutcome| matches!(outcome, ReplaceOutcome::Stale | ReplaceOutcome::Busy);
        crate::retry::acting_unless(effects, acts, replace, changed_nothing).await
    }

    /// Stream an already-sent HTTP response's body into this handle's
    /// scope: the AUTHENTICATED twin of [`Self::put_from_url`], for the
    /// download a node performs on a connection's client. Refuses a
    /// non-success status loudly (quoting the body, truncated). `mime`
    /// Some when the caller already knows the type from richer metadata
    /// (a file-info call, an export's chosen format); None takes the
    /// response Content-Type (octet-stream when it serves none).
    /// Returns the parsed [`crate::storage::StoredFile`] so the caller
    /// emits [`crate::node::NodeOutput::stored_file`]. See [`Self::put`]
    /// for what `keep` means and when a node must pass one.
    pub async fn put_response(
        &self,
        resp: reqwest::Response,
        what: &str,
        mime: Option<&str>,
        filename: &str,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<crate::storage::StoredFile> {
        let status = resp.status();
        if !status.is_success() {
            // The same words `checked_send` quotes: the provider's own
            // message out of its error envelope, else the raw body.
            let body = resp.text().await.unwrap_or_default();
            return Err(crate::error::node_error(format!(
                "the service answered {status} trying to {what}: {}",
                crate::access::client::error_detail(&body)
            )));
        }
        // The header goes through the one normalizer every remote
        // stream uses, so a `image/png; charset=binary` is stored as
        // `image/png` here exactly as it is from `put_from_url`.
        let mime = match mime {
            Some(m) => m.to_string(),
            None => crate::storage::normalize_content_type(
                resp.headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
            ),
        };
        let stored = self
            .put_stream(crate::storage::response_stream(resp), &mime, filename, keep)
            .await?;
        crate::storage::StoredFile::from_value(&stored)
    }

    /// Fetch an HTTP(S) URL straight into this handle's scope and
    /// return the stored-file value to emit downstream. The bytes
    /// stream through (never fully buffered). `mime` Some when the
    /// caller knows the file's type better than the server says it (a
    /// provider serving every download as octet-stream); None takes the
    /// response Content-Type. `filename` None derives one from the
    /// response or the URL. The one-call "I want this URL in storage"
    /// capability; nodes never hand-roll an HTTP client for this. See
    /// [`Self::put`] for what `keep` means and when a node must pass one.
    pub async fn put_from_url(
        &self,
        url: &str,
        mime: Option<&str>,
        filename: Option<&str>,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        let put = self.handle.storage_put_from_url(&self.scope, self.identity.as_deref(), url, mime, filename, keep);
        let stored = self.storing(filename.unwrap_or(url), keep, put).await?;
        self.with_link_lifetime(stored)
    }

    /// Copy a file into this handle's scope and return the NEW
    /// stored-file value to emit downstream. A stored file is copied
    /// inside storage (no byte leaves it, whatever it weighs), and the
    /// copy keeps the source's mime type, filename and size. The source
    /// is untouched: a run-scoped original is still deleted with its run,
    /// which is the point when the handle's scope is `Project`: the copy
    /// lasts as long as the project. A url-backed handle is fetched
    /// and stored like [`Self::put_from_url`]. See [`Self::put`] for what
    /// `keep` means.
    pub async fn copy(
        &self,
        file: &crate::storage::FileHandle,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        let copy = async {
            match file {
                crate::storage::FileHandle::Key { key, .. } => {
                    self.handle.storage_copy(&self.scope, self.identity.as_deref(), key, keep).await
                }
                crate::storage::FileHandle::Url { url, filename, .. } => {
                    self.handle.storage_put_from_url(&self.scope, self.identity.as_deref(), url, None, Some(filename), keep).await
                }
            }
        };
        let of = match file {
            crate::storage::FileHandle::Key { key, .. } => key,
            crate::storage::FileHandle::Url { filename, .. } => filename,
        };
        let stored = self.storing(of, keep, copy).await?;
        self.with_link_lifetime(stored)
    }

    /// Stream a file's bytes. Takes the file's parsed HANDLE (the typed
    /// address `ctx.inputs.get::<FileHandle>` / a generated inputs field
    /// hands back; a raw value in hand parses via
    /// [`crate::storage::FileHandle::from_value`]). For a bucket-backed
    /// file this counts as access (bumps a kept file's TTL); a
    /// url-backed handle has no stored TTL to bump. The node holds an
    /// ADDRESS and this reads the bytes behind it, whichever form.
    pub async fn get(
        &self,
        file: &crate::storage::FileHandle,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
        self.get_with_range(file, None).await
    }

    /// Range read: stream only `range` of the file. The home of the
    /// process-a-huge-file-piecewise pattern (split an audio into
    /// chunks for an API without ever holding the whole file).
    pub async fn get_range(
        &self,
        file: &crate::storage::FileHandle,
        range: crate::storage::ByteRange,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
        self.get_with_range(file, Some(range)).await
    }

    /// The one read dispatch behind `get` / `get_range`: route the handle
    /// to the bucket (a `key`) or an external fetch (a `url`). A
    /// url-backed file is fetched directly by the worker, never by one of
    /// weft's services, so an arbitrary URL reaches only what the
    /// program's own code could already reach (the same reason
    /// `put_from_url` takes any URL). The node-facing surface is identical
    /// either way. Opening the read, and every chunk of it, ends with the
    /// cancelled error the moment the run is cancelled.
    async fn get_with_range(
        &self,
        file: &crate::storage::FileHandle,
        range: Option<crate::storage::ByteRange>,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
        let opened = async {
            match file {
                crate::storage::FileHandle::Key { key, .. } => self.handle.storage_get(key, range).await,
                crate::storage::FileHandle::Url { url, mime_type, filename, size_bytes } => {
                    self.handle
                        .storage_get_url(url, mime_type, filename, *size_bytes, range)
                        .await
                }
            }
        };
        let (meta, stream) = self.handle.cancellation().race(opened).await??;
        Ok((meta, self.ends_with_run(stream)))
    }

    /// A request body that streams `file` straight out of storage, its
    /// length taken from the file's stored record (so the request says
    /// `Content-Length` and nothing is held in memory), with the file's
    /// name and type beside it for the request to state:
    ///
    /// ```ignore
    /// let body = ctx.storage(StorageScope::Run).body(&file).await?;
    /// http.post(url).header("content-type", body.mime_type()).stored_body(body)
    /// // or a part of a multipart form:
    /// form.stored("file", body)
    /// ```
    ///
    /// Its length is known before anything is sent ([`crate::storage::StoredBody::len`]),
    /// for a service that mints an upload address for an exact size.
    pub async fn body(&self, file: &crate::storage::FileHandle) -> WeftResult<crate::storage::StoredBody> {
        let (meta, stream) = self.get(file).await?;
        Ok(crate::storage::StoredBody::new(meta, stream))
    }

    /// Convenience: [`Self::get`] fully collected into memory. Only
    /// for files known to be small; large files should stream.
    pub async fn get_bytes(
        &self,
        file: &crate::storage::FileHandle,
    ) -> WeftResult<(crate::storage::StoredFileMeta, bytes::Bytes)> {
        let (meta, stream) = self.get(file).await?;
        let bytes = crate::storage::collect_stream(stream).await.map_err(|e| {
            if crate::cancellation::is_cancel(&e) {
                WeftError::Cancelled
            } else {
                crate::retry::failed_call(&e, false, format!("storage get stream: {e}"), WeftError::NodeFailed)
            }
        })?;
        Ok((meta, bytes))
    }

    /// Delete a stored file. Space is reclaimed in place, instantly.
    /// Bucket-only: a url-backed file has nothing in storage to delete
    /// and errors loud.
    pub async fn delete(&self, file: &crate::storage::FileHandle) -> WeftResult<()> {
        let key = Self::bucket_key(file, "delete")?;
        self.handle.storage_delete(key).await
    }

    /// List the files under this handle's scope prefix.
    pub async fn list(&self) -> WeftResult<Vec<crate::storage::StoredFileMeta>> {
        self.handle.storage_list(&self.scope).await
    }

    /// Set an existing file's deadline from now on (the after-the-fact
    /// twin of `put(.., keep)`), renewed by every access: the file is
    /// deleted when it arrives, or with its owner (its run, its project)
    /// if that comes first. `KeepTtl::Never` clears it, and the file lives
    /// as long as its scope says. Bucket-only: a url-backed file has
    /// nothing in storage to keep and errors loud.
    pub async fn keep(
        &self,
        file: &crate::storage::FileHandle,
        ttl: crate::storage::KeepTtl,
    ) -> WeftResult<()> {
        let key = Self::bucket_key(file, "keep")?;
        self.handle.storage_keep(key, ttl).await
    }

    /// A link node code inside the install fetches this file from:
    /// straight to storage, at the address the install's workers reach
    /// it by, never out through a tunnel and back. What a body hands a
    /// tool running beside it (a script, a process on the worker). It
    /// lives the value's own link lifetime (`linkSecs`, else fifteen
    /// minutes), and handing it out keeps the file stored at least that
    /// long. A url-backed file value is already a link and answers
    /// itself.
    pub async fn internal_link(&self, file: &crate::storage::FileHandle) -> WeftResult<crate::storage::FileLink> {
        self.link(file, crate::storage::LinkReach::Internal).await
    }

    /// A link the project's own containers fetch this file from (an
    /// infra unit's container the body hands it to): at the address the
    /// install's containers reach it by, never out through a tunnel and
    /// back. On a local install a container's `127.0.0.1` is the
    /// container itself, so an [`Self::internal_link`] opens nothing
    /// there and this one goes through the install's internal port as
    /// containers reach it; on a cloud install it is the internal link.
    /// Lifetime as for [`Self::internal_link`]. A url-backed file value
    /// is already a link and answers itself.
    pub async fn container_link(&self, file: &crate::storage::FileHandle) -> WeftResult<crate::storage::FileLink> {
        self.link(file, crate::storage::LinkReach::Container).await
    }

    /// A link anything outside the install fetches this file from (a
    /// browser, an app, an outside service), and whether the open
    /// internet can open it (`public`). On a cloud install it is the
    /// store's own link. On a local one it goes through the project's
    /// visitor address when the project declares one, else through
    /// weft's tunnel when it is open (`public: true` either way), else it
    /// is the install's own address, which only this machine (or its
    /// network, with a network address set) reaches: `public: false`,
    /// and a service on the internet handed it cannot fetch it, so send
    /// it the bytes instead. The same file gets the same link from every
    /// node for a while (links are signed for a window, not a moment),
    /// so a page that asks again keeps its video playing. Lifetime as for
    /// [`Self::internal_link`]. A url-backed file value is already a link
    /// and answers itself, as a public one.
    pub async fn external_link(&self, file: &crate::storage::FileHandle) -> WeftResult<crate::storage::FileLink> {
        self.link(file, crate::storage::LinkReach::External).await
    }

    async fn link(
        &self,
        file: &crate::storage::FileHandle,
        reach: crate::storage::LinkReach,
    ) -> WeftResult<crate::storage::FileLink> {
        match file {
            crate::storage::FileHandle::Key { key, link_secs } => Ok(self.handle.storage_link(key, *link_secs, reach).await?.link),
            crate::storage::FileHandle::Url { url, .. } => Ok(crate::storage::FileLink { url: url.clone(), public: true }),
        }
    }

    /// One file as something an outside service can read, with what a
    /// send to that service usually needs beside it: its external link
    /// when the open internet can open it, else an inline `data:` URL
    /// carrying its bytes (read only then). The name and type come from
    /// the file's record, never from its bytes.
    pub async fn external_file(
        &self,
        file: &crate::storage::FileHandle,
    ) -> WeftResult<crate::storage::media::ExternalFile> {
        use crate::storage::media::{data_url, ExternalFile};
        let (link, mime_type, filename) = match file {
            crate::storage::FileHandle::Url { url, mime_type, filename, .. } => {
                (crate::storage::FileLink { url: url.clone(), public: true }, mime_type.clone(), filename.clone())
            }
            crate::storage::FileHandle::Key { key, link_secs } => {
                let answer = self.handle.storage_link(key, *link_secs, crate::storage::LinkReach::External).await?;
                (answer.link, answer.file.mime_type, answer.file.filename)
            }
        };
        if !link.public {
            let (_, bytes) = self.get_bytes(file).await?;
            return Ok(ExternalFile { url: data_url(&mime_type, &bytes), mime_type, filename });
        }
        Ok(ExternalFile { url: link.url, mime_type, filename })
    }

    /// A slot a page's visitor uploads one file through, straight to
    /// storage: `uploadFile(slot, file)` in `@weft/connect` sends it, and
    /// the route the page then calls with the slot in a file-typed place
    /// receives the stored file ([`Self::claim_uploads`]). The file lands
    /// in this handle's scope (`Project`, an instance, or `Run`: the run
    /// that receives it), weighs at most `max_bytes`, is of type
    /// `accepts` (`Video`, `Image | Video`, `File`), and the slot works
    /// for `minutes`: an upload nobody received by then goes. `keep` is
    /// the received file's lifetime, as for [`Self::put`]. The slot is a
    /// plain string, safe to hand to the page.
    pub async fn upload_slot(
        &self,
        max_bytes: u64,
        accepts: &str,
        minutes: u64,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<String> {
        let request = crate::storage::slot::UploadSlotRequest {
            max_bytes,
            accepts: accepts.to_string(),
            minutes,
            scope: self.scope.clone(),
            keep,
        };
        request.validate().map_err(WeftError::Input)?;
        self.handle.storage_upload_slot(&request).await
    }

    /// The files pages uploaded through `claims`' slots
    /// ([`Self::upload_slot`]), now this run's to use: their stored-file
    /// values, in the claims' order. Each claim names the type of the
    /// place receiving its file: a file that does not fit is refused
    /// before it is received. Every slot of one call is received together
    /// or none is, so one refused upload leaves the others open for a
    /// corrected call. A slot is received once (the same run asking again
    /// gets the same file); a claim by another run, a slot of another
    /// project, one that ended or one nothing finished uploading through
    /// is refused with [`WeftError::Input`] naming the slot, the caller's
    /// to fix. The handle's scope plays no part (each slot names where its
    /// file lands).
    pub async fn claim_uploads(&self, claims: &[(&str, &crate::weft_type::WeftType)]) -> WeftResult<Vec<Value>> {
        // A value with no upload in it asks the runtime nothing.
        if claims.is_empty() {
            return Ok(Vec::new());
        }
        let stored = self.handle.storage_claim_uploads(claims).await?;
        stored.into_iter().map(|file| self.with_link_lifetime(file)).collect()
    }

    /// The file a page uploaded through `slot`, received into a place of
    /// type `fits`: [`Self::claim_uploads`] for one slot.
    pub async fn claim_upload(&self, slot: &str, fits: &crate::weft_type::WeftType) -> WeftResult<Value> {
        let files = self.claim_uploads(&[(slot, fits)]).await?;
        let [file] = <[Value; 1]>::try_from(files).map_err(|files| {
            WeftError::NodeFailed(format!("receiving the upload through '{slot}' answered {} files, not one", files.len()))
        })?;
        Ok(file)
    }

    /// Convert every MEDIA SLOT of a typed value into a form an
    /// external consumer can use, per the value's declared type: a slot
    /// is any position `ty` declares as a stored-file type, anywhere
    /// inside lists, dicts, records, and declared named types. Stored
    /// references become the file's external link or an inline `data:`
    /// URL per the policy's kind-by-kind choice (a chat provider takes
    /// image URLs but only inline audio). Slots already holding
    /// external material (an http URL, a data: URL) pass through. The
    /// result is intentionally NOT a value of `ty` anymore (its media
    /// slots hold plain strings): hand it to the consumer, never store
    /// it; links expire and the stored form keeps references.
    pub async fn externalize(
        &self,
        value: &serde_json::Value,
        ty: &WeftType,
        policy: crate::storage::media::ExternalizePolicy,
    ) -> WeftResult<serde_json::Value> {
        crate::storage::media::map_stored_files(value, ty, |slot| async move { self.external_slot(&slot, policy).await }).await
    }

    /// [`Self::externalize`] for a value that names files stored long
    /// ago (a document kept across runs, whose files may have been
    /// deleted since): a file the store no longer holds
    /// ([`WeftError::FileGone`]) does not fail the call. Its slot is left
    /// as it is, the stored-file value still in it, and it comes back in
    /// the list, each distinct file once, so the caller decides what
    /// stands in its place before the value goes anywhere, or fails with
    /// the file's own failure. Any other failure (storage refusing, or
    /// not answering) fails the call.
    pub async fn externalize_existing(
        &self,
        value: &serde_json::Value,
        ty: &WeftType,
        policy: crate::storage::media::ExternalizePolicy,
    ) -> WeftResult<(serde_json::Value, Vec<crate::storage::media::GoneFile>)> {
        use crate::storage::media::{classify_media_slot, GoneFile, MediaSlotContent, StoredSlot};
        let mut external = std::collections::HashMap::new();
        let mut gone = Vec::new();
        for slot in crate::storage::media::media_slots(value, ty) {
            let (handle, kind) = match classify_media_slot(&slot).map_err(WeftError::Input)? {
                MediaSlotContent::Stored { handle, kind } => (handle, kind),
                MediaSlotContent::DataUrl { .. } | MediaSlotContent::ExternalUrl(_) => continue,
            };
            let file = StoredSlot { handle, kind, value: slot };
            match self.external_slot(&file, policy).await {
                Ok(material) => {
                    external.insert(file.value.to_string(), material);
                }
                Err(failure @ WeftError::FileGone(_)) => gone.push(GoneFile { file, failure }),
                Err(failure) => return Err(failure),
            }
        }
        Ok((crate::storage::media::substitute_media(value, ty, &external), gone))
    }

    /// One stored file in the external form `policy` picks for its kind.
    async fn external_slot(
        &self,
        slot: &crate::storage::media::StoredSlot,
        policy: crate::storage::media::ExternalizePolicy,
    ) -> WeftResult<serde_json::Value> {
        use crate::storage::media::MediaForm;
        let external = match policy.form(slot.kind) {
            // Url is a PREFERENCE: a link only helps the consumer
            // when the open internet can fetch it, so the slot
            // falls back to inline bytes when the link is not public.
            MediaForm::Url => self.external_file(&slot.handle).await?.url,
            MediaForm::Inline => {
                let (meta, bytes) = self.get_bytes(&slot.handle).await?;
                crate::storage::media::data_url(&meta.mime_type, &bytes)
            }
        };
        Ok(serde_json::Value::String(external))
    }

    /// The inverse of [`Self::externalize`]: bring every media slot of
    /// a typed value into the canonical STORED form. Raw material (a
    /// `data:` URL from a provider response, an external http URL) is
    /// stored into this handle's scope and the slot becomes the
    /// stored-file reference; slots already holding a reference pass
    /// through untouched, so re-internalizing a value is free. `keep`
    /// applies to every newly stored file (see [`Self::put`]); pick the
    /// handle's scope for where the bytes belong (a value that outlives
    /// this run needs a scope that does too). The result IS a
    /// valid value of `ty` and is what gets emitted and journaled.
    pub async fn internalize(
        &self,
        value: &serde_json::Value,
        ty: &WeftType,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<serde_json::Value> {
        use crate::storage::media::{classify_media_slot, MediaSlotContent};
        let mut replacements = std::collections::HashMap::new();
        for slot in crate::storage::media::media_slots(value, ty) {
            let stored = match classify_media_slot(&slot).map_err(WeftError::Input)? {
                MediaSlotContent::Stored { .. } => continue,
                MediaSlotContent::DataUrl { mime, bytes } => {
                    let filename = format!(
                        "media.{}",
                        mime.rsplit('/').next().unwrap_or("bin")
                    );
                    self.put(bytes, &mime, &filename, keep).await?
                }
                MediaSlotContent::ExternalUrl(url) => {
                    self.put_from_url(&url, None, None, keep).await?
                }
            };
            replacements.insert(slot.to_string(), stored);
        }
        Ok(crate::storage::media::substitute_media(value, ty, &replacements))
    }

    /// The handle's bucket key, for the verbs that only make sense on
    /// stored bytes (`delete`, `keep`). A url-backed handle errors loud
    /// with the verb's name: the bytes live at an external URL, there
    /// is nothing in storage to act on.
    fn bucket_key<'f>(
        file: &'f crate::storage::FileHandle,
        verb: &str,
    ) -> WeftResult<&'f str> {
        match file {
            crate::storage::FileHandle::Key { key, .. } => Ok(key),
            crate::storage::FileHandle::Url { url, .. } => Err(WeftError::Input(format!(
                "storage {verb}: this file value points at an external URL ({url}), not a stored file; only a stored file supports `{verb}`"
            ))),
        }
    }
}

/// What an emission waits for ([`ContextHandle::pulse_downstream`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// Nothing: it returns once sent.
    Sent,
    /// Its take. `pausable`: the run may pause while it waits (a call of
    /// a kept state); otherwise the firing holds the run ([`Holding`]).
    Taken { pausable: bool },
}

/// The runtime-facing handle. The engine crate implements this; the
/// `Node` trait's execute receives an `RunContext` that
/// delegates to an implementation.
#[async_trait::async_trait]
pub trait ContextHandle: Send + Sync {
    /// The plain (unsigned) outbound HTTP client behind `ctx.http()`
    /// and a connection-less `ctx.client(None)`. Defaulted to the
    /// process-wide plain client; a handle that answers HTTP itself
    /// (the fake test rig) overrides it, which is what makes the
    /// node's EVERY outbound byte flow through one seam.
    fn plain_http(&self) -> reqwest_middleware::ClientWithMiddleware {
        crate::access::client::plain_client()
    }

    /// Where what this try does outside the run is marked, when another
    /// try could follow it (`crate::retry::Effects`); `None` for a node
    /// without `_retry` and for a last try, which then cost nothing.
    fn effects(&self) -> Option<Arc<crate::retry::Effects>> {
        None
    }

    /// Backs [`RunContext::keep`]: the state this firing saved before
    /// (its last [`Self::save_state`]), or `initial` on its first run.
    /// Refused on a second call in one firing.
    async fn keep_state(&self, initial: Value) -> WeftResult<Value>;
    /// Write `state` as this firing's saved state, with the positions and
    /// counters the runtime keeps beside it (`crate::run::saved`), as of
    /// `at` ([`SaveAt`]). Pausing also marks the firing paused: the buses
    /// it holds stay open and keep its names, and anything it asks after
    /// is refused.
    async fn save_state(&self, state: Value, at: SaveAt) -> WeftResult<()>;
    /// The waiting helper this firing paused in, and where it stood, the
    /// first time it is asked after a resume ([`Kept::follow`]); `None`
    /// otherwise.
    fn resumed_helper(&self) -> Option<crate::run::saved::PausedHelper>;
    /// Backs [`Kept::wait`]: wait on `spec` under the firing's next wait
    /// number, and answer its value. A number the record already holds a
    /// wait for is that wait: its answer if it ended, else the call waits
    /// on it again; a wait of another kind under that number is a body
    /// that lost its place, refused. A new one is registered, then the
    /// run pauses on it when it can (`WeftError::Suspended`, the state
    /// saved by the caller) or holds it in this call while it cannot.
    async fn wait(&self, spec: SignalSpec) -> WeftResult<Value>;
    /// Where the firing's body is among its pause points: every read,
    /// wait, pull and yield is checked against it before it runs
    /// ([`Places`]).
    fn places(&self) -> &Places;
    /// Register an entry signal. `port_snapshot` is the trigger's
    /// delivered port values at registration time (built by
    /// `RunContext::register_signal`, never by node code); the
    /// dispatcher stores it with the signal and replays it onto the
    /// trigger's ports at every fire.
    async fn register_signal(&self, spec: SignalSpec, port_snapshot: Value) -> WeftResult<()>;
    /// The handle naming the endpoint `name` of the current node's own
    /// infra: its place, and `instance` (the run's) when the node exists
    /// once per instance. Refused for a per-instance node in a run for
    /// no instance. Used internally by [`RunContext::endpoint`].
    fn own_infra(
        &self,
        name: &str,
        instance: Option<&crate::instance::InstanceId>,
    ) -> WeftResult<crate::infra::InfraHandle>;
    /// Resolve where the endpoint a handle names answers: the current
    /// node's own, or one another infra node shared. Used internally by
    /// [`RunContext::endpoint_of`] to build an `EndpointHandle`;
    /// nodes shouldn't call this directly.
    async fn endpoint_address(
        &self,
        infra: &crate::infra::InfraHandle,
    ) -> WeftResult<crate::infra::EndpointAddress>;
    /// What this worker holds for its runs to share (`crate::shared`).
    fn shared(&self) -> Arc<crate::shared::Shared>;
    /// HTTP call against a pre-resolved endpoint URL. Used
    /// internally by [`EndpointHandle::call`]; nodes shouldn't
    /// call this directly. Takes the URL the handle cached at
    /// `ctx.endpoint(name).await?` time so this call costs one
    /// HTTP round-trip (the request), not two (resolve + request).
    async fn endpoint_call(
        &self,
        url: &str,
        method: EndpointMethod,
        path: &str,
        body: Option<Value>,
    ) -> WeftResult<Value>;
    /// Open the connection `access` references, for the calling
    /// firing: resolve it through the runtime (tenant wall, lazy
    /// refresh, required-permission backstop), build the signed-in
    /// client (metered when the service has a registered meter,
    /// relayed when the resolved credential carries a relay), and
    /// lease it to this firing (the runtime releases it when the
    /// node's body finishes; nothing node-facing closes it). Used
    /// internally by [`RunContext::open`]. Loud on a
    /// missing/revoked connection, a service mismatch, or a refusal
    /// to supply the runtime's own credential.
    async fn open_connection(
        &self,
        access: &crate::access::Access,
        window: std::time::Duration,
    ) -> WeftResult<crate::access::OpenedConnection>;
    /// Backs [`RunContext::after_node`]: put `call` on the run's record
    /// as owed by this firing, sent through `access` when it ends.
    async fn after_node(
        &self,
        call: crate::signal::CancelCall,
        access: Option<crate::primitive::AccessRef>,
    ) -> WeftResult<()>;
    /// Backs [`RunContext::publish_access`].
    async fn publish_access(
        &self,
        values: std::collections::BTreeMap<String, String>,
    ) -> WeftResult<crate::access::Access>;
    /// Backs [`RunContext::published_access`].
    async fn published_access(&self) -> WeftResult<Option<crate::access::Access>>;
    /// Backs [`RunContext::renew`]: [`Self::open_connection`], saying
    /// the values this firing was last handed for `access` stopped
    /// working, so the runtime renews them unless they were renewed since.
    async fn renew_connection(
        &self,
        access: &crate::access::Access,
        window: std::time::Duration,
    ) -> WeftResult<crate::access::OpenedConnection>;
    /// Backs [`RunContext::secret`]: keep `value` as a secret of this run
    /// under a fresh id (in memory, and sealed with the run's record when
    /// it is recorded), answering the id.
    fn keep_secret(&self, value: Value) -> WeftResult<crate::secret::SecretId>;
    /// Backs [`RunContext::reveal`]: the value the secret `id` holds.
    async fn reveal_secret(&self, id: crate::secret::SecretId) -> WeftResult<Value>;
    async fn log(&self, level: LogLevel, message: String) -> WeftResult<()>;
    /// Backs [`RunContext::tag_run`]. `tags` are already
    /// validated and non-empty.
    async fn tag_run(&self, tags: Vec<String>) -> WeftResult<()>;
    /// Backs [`RunContext::stop_tagged`]. `tag` is already
    /// validated.
    async fn stop_tagged(&self, tag: String, stop_self: StopSelf) -> WeftResult<()>;
    /// Backs the program calls (`ctx.infra(..)`, `ctx.trigger(..)`,
    /// `ctx.connections()`, `ctx.costs()`, `ctx.runs()`,
    /// `ctx.tokens()`): carries `call` to the runtime as this run and
    /// answers its value. When the call stops this run too
    /// (`StopSelf::Include`, the run among what it reaches) it does not
    /// return: the run waits for its own cancel. The call takes the
    /// firing's next program-call number
    /// ([`crate::run::saved::Counters::program_calls`]), which keys it:
    /// a resumed body makes its next call under the number it had before
    /// the pause, so a call carried twice is one call, answered as the
    /// first time.
    async fn program_call(&self, call: crate::program::ProgramCall, stop_self: StopSelf, project: Option<uuid::Uuid>) -> WeftResult<Value>;
    /// Backs `ctx.tokens().mint_for_instance`: an instance token for
    /// `instance` of `project` (one of the run's owner's; this run's own
    /// when `None`), working for `expires_in_secs`, reading the instance's
    /// own infra's displays when `displays`. The token's id is derived
    /// from the run, the firing and the firing's next program-call
    /// number, so a body that mints again under the same number replaces
    /// the token it minted, never leaves a second beside it.
    async fn mint_instance_token(
        &self,
        instance: &crate::instance::InstanceId,
        expires_in_secs: u64,
        displays: bool,
        project: Option<uuid::Uuid>,
    ) -> WeftResult<crate::program::MintedInstanceToken>;
    fn cancellation(&self) -> Arc<CancellationFlag>;

    /// The output port names this node declares in its metadata.
    /// The runtime already rejects emits on undeclared ports loudly;
    /// this exposes the declared set so a node that fans a dynamic
    /// object onto ports (an LLM JSON response, a forwarded HTTP
    /// body) can INTERSECT its keys with what it declared, emitting
    /// only the declared subset instead of tripping the
    /// undeclared-port error AFTER a paid/irreversible call. Generic
    /// surface: any node can read it; no node-specific knowledge in
    /// the engine.
    fn declared_output_ports(&self) -> &HashMap<String, WeftType>;

    /// Whether weft stores what this node sends on `port` as a file,
    /// because the program declared it `File`
    /// ([`crate::storage::fit::OutputShape::StoredWhole`]).
    fn stores_whole(&self, port: &str) -> bool;

    /// The input port names this node declares, with their resolved
    /// types: the metadata's ports plus the ones the weft source added
    /// (`ExecPython(photo: Image)`) on a node that accepts them. The
    /// bag holds what ARRIVED; this is what was DECLARED, so a node
    /// that binds every port by name (a script) can tell an input
    /// that received nothing from one that was never declared.
    fn declared_input_ports(&self) -> &HashMap<String, WeftType>;

    /// The output ports of this node that have at least one wire out
    /// of them in this run, read off the compiled graph (a port with
    /// no consumer in a run of part of the program counts as unwired).
    /// Backs [`RunContext::is_output_wired`].
    fn wired_output_ports(&self) -> &std::collections::HashSet<String>;

    /// See [`RunContext::is_output_read`].
    fn is_output_read(&self, port: &str) -> bool;

    /// The body returned as `end` (not paused): this firing's names leave
    /// every bus it is a member of ([`crate::bus::FiringBuses::leave`]),
    /// and a bus that leaves with nobody on it ends as `end`. The runtime
    /// calls it once per body; a node never does.
    fn leave_buses(&self, end: crate::bus::StreamEnd);

    /// Fire downstream with `output`. The engine turns each mentioned
    /// output port into pulses on its outgoing edges, at the firing's
    /// own frame stack. Each port can be emitted AT MOST ONCE per
    /// firing, EXCEPT a `Generator[T]` port, which accepts being
    /// emitted into repeatedly (each emission is one item of type `T`);
    /// a second emission on any other port errors loud. Bus values are
    /// carried as plain JSON markers (`{"__weft_bus__": {"id":
    /// "<uuid>", "mode": "journaled" | "ephemeral"}}`); the live
    /// channel is resolved per-consumer via the per-run
    /// `BusRegistry`.
    ///
    /// [`Delivery::Taken`] suspends the calling body until the emitted
    /// values were TAKEN (an ordinary port's consumer was dispatched; a
    /// generator item was pulled), failing loudly when that can never
    /// happen, or, `pausable`, with `WeftError::Suspended` (no token) when
    /// the run pauses meanwhile. An item of a stream this firing yielded
    /// before a pause is not sent again: the call waits for that item's
    /// take. See [`RunContext::yield_downstream`].
    async fn pulse_downstream(&self, output: crate::node::NodeOutput, delivery: Delivery) -> WeftResult<()>;

    /// Allow the stream on `port` (a declared `Generator[T]` output)
    /// to hold up to `items` un-taken items before a further emission
    /// fails, instead of the default
    /// [`crate::generator::DEFAULT_MAX_BUFFERED_ITEMS`]. Applies to
    /// emissions sent after the call. Errors loud on a port that is
    /// not a Generator output, or `items` of 0 (a cap of 0 could never
    /// accept even the first item).
    fn set_max_buffered_items(&self, port: &str, items: usize) -> WeftResult<()>;

    /// Emit a CLOSURE on `port` at the firing's own frame stack.
    /// Same one-emission-per-port rule as `pulse_downstream`: a port
    /// already emitted (whether via `pulse_downstream` or a prior
    /// `close_port`) errors loud. Ports never mentioned through either
    /// API get closed automatically at firing termination, so calling
    /// this is only necessary when a node wants to release downstream
    /// early while it keeps running on other work.
    async fn close_port(&self, port: &str) -> WeftResult<()>;

    /// Mint a fresh bus and register it in this run's
    /// `BusRegistry`. Returns `(creator-handle, marker-json)`. The
    /// marker is what the producer puts on its output port; consumers
    /// resolve the marker back to a fresh handle via [`Self::bus`].
    fn create_bus(
        &self,
        port: &str,
        opts: crate::bus::BusOptions,
    ) -> WeftResult<(crate::bus::BusHandle, Value)>;

    /// Resolve a Bus-marker JSON value to a fresh consumer handle on the
    /// live channel. Errors loud on every failure mode (not a marker,
    /// malformed uuid, no live bus with that id).
    fn bus(&self, marker: &Value) -> WeftResult<crate::bus::BusHandle>;

    /// Store a byte stream under `scope`; returns the stored-file
    /// value (see [`crate::storage::StoredFile`]). Implementations
    /// resolve the tenant's box endpoint, attach the caller's
    /// identity, and stream the body; they never buffer the whole
    /// file. `keep` is the file's access-renewed lifetime, in any scope
    /// but the asset one (on a run file it also survives the
    /// run). `declared_size` is the total byte size when the caller knows it
    /// up front (a buffered payload, a sized HTTP body); `None` for a
    /// genuinely unknown-length stream.
    async fn storage_put(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        data: crate::storage::ByteStream,
        mime_type: &str,
        filename: &str,
        keep: Option<crate::storage::KeepTtl>,
        declared_size: Option<u64>,
    ) -> WeftResult<Value>;

    /// Stream an HTTP(S) URL straight into `scope` storage and return
    /// the stored-file value. The implementation GETs the URL, fails
    /// loud on a non-success status, stores it as `mime` when given and
    /// as the response Content-Type (normalized) otherwise, and streams
    /// the body into storage without buffering the whole file.
    /// `filename` None lets the implementation derive one from the URL's
    /// last path segment.
    /// The capability node authors use instead of hand-rolling an HTTP
    /// client; lives on the trait (not `StorageHandle`) because the
    /// HTTP client is an engine dependency, not a core one.
    async fn storage_put_from_url(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        url: &str,
        mime: Option<&str>,
        filename: Option<&str>,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value>;

    /// Stream a stored file (optionally a byte range). The key
    /// encodes its own scope; the service enforces the wall from the
    /// caller's verified identity.
    async fn storage_get(
        &self,
        key: &str,
        range: Option<crate::storage::ByteRange>,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)>;

    /// Stream the bytes of a file that lives at an external URL (a file value
    /// whose handle is a `url`, not a bucket `key`). The worker GETs the URL
    /// directly and streams the body out; the fetch happens only in the
    /// worker (never in one of weft's services), so an arbitrary URL reaches
    /// only what the program's own code could already reach, the same as
    /// `storage_put_from_url`. `declared` carries
    /// the marker's mime/filename/size for the returned meta; the response's
    /// own Content-Type wins for the actual byte stream's kind. Lives on the
    /// trait (not `StorageHandle`) because the HTTP client is an engine
    /// dependency, not a core one.
    async fn storage_get_url(
        &self,
        url: &str,
        declared_mime: &str,
        declared_filename: &str,
        declared_size: u64,
        range: Option<crate::storage::ByteRange>,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)>;

    /// Delete a stored file by key.
    async fn storage_delete(&self, key: &str) -> WeftResult<()>;

    /// List files under `scope`'s prefix.
    async fn storage_list(
        &self,
        scope: &crate::storage::StorageScope,
    ) -> WeftResult<Vec<crate::storage::StoredFileMeta>>;

    /// One attempt at overwriting the stored file at `key` with `data`:
    /// same key, scope, name, type and lifetime; the content, its size
    /// and its version change. With `expected_version`, a file that is
    /// at another version is left alone ([`crate::storage::ReplaceOutcome::Stale`]);
    /// a file another write is changing right now is left alone too
    /// ([`crate::storage::ReplaceOutcome::Busy`]). `declared_size` as in
    /// [`Self::storage_put`]. The retrying lives in [`StorageHandle`].
    async fn storage_replace(
        &self,
        key: &str,
        expected_version: Option<u64>,
        data: crate::storage::ByteStream,
        declared_size: Option<u64>,
    ) -> WeftResult<crate::storage::ReplaceOutcome>;

    /// Record a change to a stored file this firing made, for the
    /// run's inspector. A run that keeps no journal records nothing.
    async fn record_file_edit(&self, edit: crate::storage::FileEdit) -> WeftResult<()>;

    /// Set a stored file's access-renewed deadline from now on
    /// (`KeepTtl::Never` clears it).
    async fn storage_keep(&self, key: &str, ttl: crate::storage::KeepTtl) -> WeftResult<()>;

    /// A link to `key` for `reach` (see `StorageHandle::internal_link`,
    /// `container_link` and `external_link`), living `ttl_secs` (`None`:
    /// the default).
    async fn storage_link(
        &self,
        key: &str,
        ttl_secs: Option<u64>,
        reach: crate::storage::LinkReach,
    ) -> WeftResult<crate::storage::LinkAnswer>;

    /// Copy the stored file at `key` into `scope` inside storage; returns
    /// the copy's stored-file value. `identity` and `keep` as in
    /// [`Self::storage_put`].
    async fn storage_copy(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        key: &str,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value>;

    /// A slot a page uploads one file through (`StorageHandle::upload_slot`).
    async fn storage_upload_slot(&self, request: &crate::storage::slot::UploadSlotRequest) -> WeftResult<String>;

    /// The files uploaded through each claim's slot, received by this
    /// run, once, each into a place of its type, in the claims' order:
    /// all of them or none. A refusal is a [`WeftError::Input`] naming
    /// the slot.
    async fn storage_claim_uploads(&self, claims: &[(&str, &crate::weft_type::WeftType)]) -> WeftResult<Vec<Value>>;

    /// The wake event's payload for this firing. `Some(value)` only
    /// when the engine dispatched this node as the FIRING TRIGGER of
    /// a fresh run (the HTTP body for a webhook, the SSE event
    /// JSON for an external feed, the form submission, the timer info
    /// for a scheduled tick). `None` everywhere else: non-trigger
    /// nodes, trigger setup phase, trigger nodes that weren't the one
    /// the listener routed this fire to, every dispatch after the
    /// kick is consumed. Node bodies that REQUIRE a payload should
    /// `ok_or_else` with a clear error; the language doesn't impose a
    /// payload contract.
    fn wake_payload(&self) -> Option<&Value>;

    /// The live caller connection attached to THIS run, if any.
    /// `Some` only on the one worker that received a `live_connection`
    /// request, for the life of that worker; `None` for every durable run
    /// and for every other worker. The engine wires the production
    /// connection (worker<->gateway socket) here when the caller attaches;
    /// tests wire a fake. Any node in the run shares the one `Arc`.
    fn caller_connection(&self) -> Option<Arc<dyn crate::caller::CallerConnection>>;

    /// Whose in-process waits this firing's are: the run's liveness hook
    /// and the firing itself, which its reads of its caller's next message
    /// register with (`crate::caller::CallerConnection::receive`). `None`
    /// outside a run's drive (a node test), where nothing watches its waits.
    fn waits_here(&self) -> Option<(std::sync::Weak<dyn crate::liveness::WaitLiveness>, crate::liveness::FiringLocation)> {
        None
    }
}

/// Which failures go to `_error`.
#[cfg(test)]
mod caught_failure_tests {
    use super::{catchable_message, caught_failure};
    use crate::error::WeftError;

    fn every_kind() -> Vec<(WeftError, bool)> {
        vec![
            (WeftError::NodeFailed("x".into()), true),
            (crate::error::temporary("x"), true),
            (WeftError::FileGone("x".into()), true),
            (WeftError::WaitGaveUp("x".into()), true),
            (WeftError::Runtime(anyhow::anyhow!("x")), true),
            (WeftError::NeedMissing("x".into()), true),
            (WeftError::Suspended { token: Some("x".into()) }, false),
            (WeftError::Suspended { token: None }, false),
            (WeftError::WaitSkipped("x".into()), false),
            (WeftError::Config("x".into()), false),
            (WeftError::Input("x".into()), false),
            (WeftError::Type("x".into()), false),
            (WeftError::Cancelled, false),
        ]
    }

    /// Caught only with `_error` wired, no stream open, and an outcome of
    /// the firing; every other combination stays a failure of the run.
    #[test]
    fn only_an_outcome_on_a_wired_node_with_no_open_stream_is_caught() {
        for (error, outcome) in every_kind() {
            for opened_a_stream in [false, true] {
                for wired in [false, true] {
                    let caught = caught_failure(catchable_message(&error), opened_a_stream, wired);
                    assert_eq!(caught.is_some(), outcome && !opened_a_stream && wired, "{error:?} stream={opened_a_stream} wired={wired}");
                    if let Some(message) = caught {
                        assert_eq!(message, if matches!(error, WeftError::NeedMissing(_)) { error.to_string() } else { "x".into() });
                    }
                }
            }
        }
    }

    /// A missing need is caught in the words the run records: the node's
    /// type and the way to meet the need, not only what is missing.
    #[test]
    fn a_caught_missing_need_keeps_its_node_and_remedy() {
        let error = WeftError::NeedMissing("python3".into());
        let (message, catchable) = super::node_failure(&error, "ExecPython", "greet", crate::needs::NeedsFrom::Machine);
        assert_eq!(catchable.as_deref(), Some(message.as_str()));
        assert!(message.contains("ExecPython") && message.contains("deps-install"), "{message}");
        let (_, caught) = super::node_failure(&WeftError::NodeFailed("x".into()), "ExecPython", "greet", crate::needs::NeedsFrom::Machine);
        assert_eq!(caught.as_deref(), Some("x"));
    }
}

/// Splitting an endpoint address: the one place that knows a default
/// port still counts as a port.
#[cfg(test)]
mod endpoint_address_tests {
    use super::{endpoint_host_and_port, endpoint_socket_address};

    #[test]
    fn an_address_splits_into_host_and_port() {
        assert_eq!(
            endpoint_host_and_port("http://db-sql.ns.svc.cluster.local:5432").unwrap(),
            ("db-sql.ns.svc.cluster.local".to_string(), 5432)
        );
        // A default port is written nowhere in the URL and must still
        // come back: reading it as "no port" would silently skip
        // everything keyed on having one.
        assert_eq!(
            endpoint_host_and_port("http://svc.ns.svc.cluster.local").unwrap(),
            ("svc.ns.svc.cluster.local".to_string(), 80)
        );
        // Brackets belong to the URL, not to the host a client dials.
        assert_eq!(
            endpoint_host_and_port("http://[::1]:5432").unwrap(),
            ("::1".to_string(), 5432)
        );
        assert!(endpoint_host_and_port("not a url").is_err());
    }

    /// The address a client actually dials. A UDP endpoint has
    /// nothing to connect to and says so with `None`; anything that
    /// is not a URL with a host and a port is refused rather than
    /// guessed at.
    #[test]
    fn an_endpoint_url_becomes_a_socket_address() {
        let dialled = |url| endpoint_socket_address(url).map(|a| a.unwrap_or_default());
        assert_eq!(
            dialled("http://db-sql.ns.svc.cluster.local:5432").unwrap(),
            "db-sql.ns.svc.cluster.local:5432"
        );
        assert_eq!(dialled("http://svc.ns.svc.cluster.local").unwrap(), "svc.ns.svc.cluster.local:80");
        // Bare in a connection's host field, bracketed in an address.
        assert_eq!(dialled("http://[::1]:5432").unwrap(), "[::1]:5432");
        assert_eq!(endpoint_socket_address("udp://silent.svc:9999").unwrap(), None);
        assert!(endpoint_socket_address("not a url").is_err());
    }
}

#[cfg(test)]
mod value_bag_tests {
    use super::*;
    use serde_json::json;

    fn inputs_bag(values: serde_json::Value) -> ValueBag {
        let order = values.as_object().unwrap().keys().cloned().collect();
        ValueBag::inputs(values.as_object().unwrap().clone(), Default::default(), order)
    }

    /// A wired `2.0` (what a whole-number widget accepts) reads into an
    /// integer type; a float reader and a raw reader still see `2.0`,
    /// and a fractional or out-of-range number is refused naming it.
    #[test]
    fn an_integral_float_reads_as_an_integer() {
        let bag = ValueBag::inputs(
            json!({
                "rows": 2.0, "neg": -3.0, "big": 1e19, "huge": 1e20, "half": 2.5,
                "list": [1.0, 2.0], "nested": {"n": 4.0, "s": "x"}
            })
            .as_object()
            .unwrap()
            .clone(),
            Default::default(),
            vec![],
        );
        assert_eq!(bag.get::<u64>("rows").unwrap(), 2);
        assert_eq!(bag.get::<i64>("neg").unwrap(), -3);
        assert_eq!(bag.get::<u64>("big").unwrap(), 10_000_000_000_000_000_000);
        assert_eq!(bag.opt::<u32>("rows").unwrap(), Some(2));
        assert_eq!(bag.list::<u8>("list").unwrap(), vec![1, 2]);
        #[derive(serde::Deserialize)]
        struct Nested {
            n: u64,
            s: String,
        }
        let nested: Nested = bag.get("nested").unwrap();
        assert_eq!((nested.n, nested.s.as_str()), (4, "x"));

        assert_eq!(bag.get::<f64>("rows").unwrap(), 2.0);
        assert_eq!(bag.get::<Value>("rows").unwrap(), json!(2.0), "a raw reader gets the value untouched");

        let err = bag.get::<u64>("half").unwrap_err().to_string();
        assert!(err.contains("input 'half'") && err.contains("2.5"), "{err}");
        let err = bag.get::<u64>("huge").unwrap_err().to_string();
        assert!(err.contains("input 'huge'") && err.contains("floating point"), "{err}");
        let err = bag.get::<i64>("big").unwrap_err().to_string();
        assert!(err.contains("input 'big'"), "past i64 is refused, never wrapped: {err}");
        let err = bag.get::<u64>("neg").unwrap_err().to_string();
        assert!(err.contains("input 'neg'"), "a negative never reads as unsigned: {err}");
    }

    /// A hole naming a port the node declared, which stayed silent this
    /// firing, reads null: `photo?: File` on a card sent with no
    /// picture. A hole naming no port at all still names the author's
    /// mistake, and says which mistake it is.
    #[test]
    fn a_declared_port_that_stayed_silent_reads_null_in_a_hole() {
        let bag = ValueBag::inputs(
            json!({ "name": "ada" }).as_object().unwrap().clone(),
            Default::default(),
            vec!["name".into(), "photo".into()],
        );
        let holes = vec!["name".to_string(), "photo".to_string()];
        let values = bag
            .for_holes(&holes, "query", |n| format!("${n}"), |n| format!("Q({n}: String)"))
            .expect("a declared but silent port is an answer, not a refusal");
        assert_eq!(values, vec![&json!("ada"), &Value::Null]);

        let undeclared = vec!["name".to_string(), "nowhere".to_string()];
        let err = bag
            .for_holes(&undeclared, "query", |n| format!("${n}"), |n| format!("Q({n}: String)"))
            .expect_err("a hole naming no port at all is refused")
            .to_string();
        assert!(err.contains("has no `nowhere` input"), "{err}");
    }

    /// The bag walks its inputs in the order the node declares them,
    /// which for a created port is the order it was written in source.
    /// A port that delivered nothing is absent, so the first pair is
    /// the first branch that actually spoke.
    #[test]
    fn in_order_follows_the_port_order() {
        let bag = ValueBag::inputs(
            json!({ "quick": "automatic", "checked": "reviewed" })
                .as_object()
                .unwrap()
                .clone(),
            Default::default(),
            vec!["checked".into(), "quick".into()],
        );
        assert_eq!(
            bag.in_order().unwrap().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            vec!["checked", "quick"],
            "written order decides, not the map's own order",
        );

        // The cut branch is not in the bag at all, so the survivor leads
        // even though it is written second.
        let one_branch = ValueBag::inputs(
            json!({ "quick": "automatic" }).as_object().unwrap().clone(),
            Default::default(),
            vec!["checked".into(), "quick".into()],
        );
        assert_eq!(
            one_branch.in_order().unwrap().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            vec!["quick"],
        );
    }

    /// `created` is every port the instance added, in written order,
    /// the silent ones included, and never one of the type's own
    /// settings, whether or not those carry a value.
    #[test]
    fn created_lists_every_added_port_in_written_order() {
        let bag = ValueBag::inputs(
            json!({ "code": "print(1)", "photo": "p" }).as_object().unwrap().clone(),
            ["code".to_string(), "timeout".to_string()].into_iter().collect(),
            vec!["code".into(), "timeout".into(), "photo".into(), "caption".into()],
        );
        assert_eq!(bag.created().map(String::as_str).collect::<Vec<_>>(), vec!["photo", "caption"]);
        assert_eq!(ValueBag::wake(None).created().count(), 0, "a wake bag has no port list");
    }

    /// Wake and nested bags carry no port list, so asking them for
    /// order is a programming error and must say so rather than
    /// iterate nothing.
    #[test]
    fn in_order_errors_on_a_bag_with_no_port_list() {
        assert!(ValueBag::wake(None).in_order().is_err());
        let bag = inputs_bag(json!({ "params": { "a": 1 } }));
        assert!(bag.nested("params").unwrap().in_order().is_err());
    }

    /// `list` normalizes the one-or-many wire shapes: absent/null =
    /// empty, single = one-item, array = itself; a wrong-typed element
    /// errors loud instead of vanishing.
    #[test]
    fn list_reads_one_or_many() {
        let bag = inputs_bag(json!({
            "one": "a",
            "many": ["a", "b"],
            "none": null,
            "mixed": ["a", 7],
        }));
        assert_eq!(bag.list::<String>("absent").unwrap(), Vec::<String>::new());
        assert_eq!(bag.list::<String>("none").unwrap(), Vec::<String>::new());
        assert_eq!(bag.list::<String>("one").unwrap(), vec!["a"]);
        assert_eq!(bag.list::<String>("many").unwrap(), vec!["a", "b"]);
        let err = bag.list::<String>("mixed").unwrap_err().to_string();
        assert!(err.contains("mixed"), "{err}");
    }

    /// `record` is `object` as one owned value, with the same loudness
    /// on a wake bag whose firing delivered no usable payload.
    #[test]
    fn record_hands_the_whole_bag_and_fails_on_a_broken_wake() {
        let bag = inputs_bag(json!({ "k": 1 }));
        assert_eq!(bag.record().unwrap(), json!({ "k": 1 }));
        let broken = ValueBag::wake(Some(&json!("not an object")));
        assert!(broken.record().is_err());
    }

    /// A ContextHandle for accessor tests: every runtime capability is
    /// unreachable (the accessors read only the bags), and the wake
    /// payload is absent.
    struct DeadHandle;
    #[async_trait::async_trait]
    impl ContextHandle for DeadHandle {
        async fn keep_state(&self, _: Value) -> WeftResult<Value> { unreachable!() }
        async fn save_state(&self, _: Value, _: SaveAt) -> WeftResult<()> { unreachable!() }
        fn resumed_helper(&self) -> Option<crate::run::saved::PausedHelper> { unreachable!() }
        async fn wait(&self, _: SignalSpec) -> WeftResult<Value> { unreachable!() }
        fn places(&self) -> &Places { unreachable!() }
        async fn register_signal(&self, _: SignalSpec, _: Value) -> WeftResult<()> { unreachable!() }
        fn own_infra(&self, _: &str, _: Option<&crate::instance::InstanceId>) -> WeftResult<crate::infra::InfraHandle> { unreachable!() }
        async fn endpoint_address(&self, _: &crate::infra::InfraHandle) -> WeftResult<crate::infra::EndpointAddress> { unreachable!() }
        fn shared(&self) -> Arc<crate::shared::Shared> { unreachable!() }
        async fn endpoint_call(&self, _: &str, _: EndpointMethod, _: &str, _: Option<Value>) -> WeftResult<Value> { unreachable!() }
        async fn open_connection(&self, _: &crate::access::Access, _: std::time::Duration) -> WeftResult<crate::access::OpenedConnection> { unreachable!() }
        async fn publish_access(&self, _: std::collections::BTreeMap<String, String>) -> WeftResult<crate::access::Access> { unreachable!() }
        async fn published_access(&self) -> WeftResult<Option<crate::access::Access>> { unreachable!() }
        async fn renew_connection(&self, _: &crate::access::Access, _: std::time::Duration) -> WeftResult<crate::access::OpenedConnection> { unreachable!() }
        async fn after_node(&self, _: crate::signal::CancelCall, _: Option<crate::primitive::AccessRef>) -> WeftResult<()> { unreachable!() }
        fn keep_secret(&self, _: Value) -> WeftResult<crate::secret::SecretId> { unreachable!() }
        async fn reveal_secret(&self, _: crate::secret::SecretId) -> WeftResult<Value> { unreachable!() }
        async fn log(&self, _: LogLevel, _: String) -> WeftResult<()> { unreachable!() }
        async fn tag_run(&self, _: Vec<String>) -> WeftResult<()> { unreachable!() }
        async fn stop_tagged(&self, _: String, _: StopSelf) -> WeftResult<()> { unreachable!() }
        async fn program_call(&self, _: crate::program::ProgramCall, _: StopSelf, _: Option<uuid::Uuid>) -> WeftResult<Value> { unreachable!() }
        async fn mint_instance_token(&self, _: &crate::instance::InstanceId, _: u64, _: bool, _: Option<uuid::Uuid>) -> WeftResult<crate::program::MintedInstanceToken> { unreachable!() }
        fn cancellation(&self) -> Arc<CancellationFlag> { unreachable!() }
        fn declared_output_ports(&self) -> &HashMap<String, WeftType> { unreachable!() }
        fn stores_whole(&self, _: &str) -> bool { unreachable!() }
        fn declared_input_ports(&self) -> &HashMap<String, WeftType> { unreachable!() }
        fn wired_output_ports(&self) -> &std::collections::HashSet<String> { unreachable!() }
        fn is_output_read(&self, _: &str) -> bool { unreachable!() }
        fn leave_buses(&self, _: crate::bus::StreamEnd) { unreachable!() }
        async fn pulse_downstream(&self, _: crate::node::NodeOutput, _: Delivery) -> WeftResult<()> { unreachable!() }
        fn set_max_buffered_items(&self, _: &str, _: usize) -> WeftResult<()> { unreachable!() }
        async fn close_port(&self, _: &str) -> WeftResult<()> { unreachable!() }
        fn create_bus(&self, _: &str, _: crate::bus::BusOptions) -> WeftResult<(crate::bus::BusHandle, Value)> { unreachable!() }
        fn bus(&self, _: &Value) -> WeftResult<crate::bus::BusHandle> { unreachable!() }
        async fn storage_put(&self, _: &crate::storage::StorageScope, _: Option<&str>, _: crate::storage::ByteStream, _: &str, _: &str, _: Option<crate::storage::KeepTtl>, _: Option<u64>) -> WeftResult<Value> { unreachable!() }
        async fn storage_put_from_url(&self, _: &crate::storage::StorageScope, _: Option<&str>, _: &str, _: Option<&str>, _: Option<&str>, _: Option<crate::storage::KeepTtl>) -> WeftResult<Value> { unreachable!() }
        async fn storage_get(&self, _: &str, _: Option<crate::storage::ByteRange>) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> { unreachable!() }
        async fn storage_get_url(&self, _: &str, _: &str, _: &str, _: u64, _: Option<crate::storage::ByteRange>) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> { unreachable!() }
        async fn storage_delete(&self, _: &str) -> WeftResult<()> { unreachable!() }
        async fn storage_list(&self, _: &crate::storage::StorageScope) -> WeftResult<Vec<crate::storage::StoredFileMeta>> { unreachable!() }
        async fn storage_replace(&self, _: &str, _: Option<u64>, _: crate::storage::ByteStream, _: Option<u64>) -> WeftResult<crate::storage::ReplaceOutcome> { unreachable!() }
        async fn record_file_edit(&self, _: crate::storage::FileEdit) -> WeftResult<()> { unreachable!() }
        async fn storage_keep(&self, _: &str, _: crate::storage::KeepTtl) -> WeftResult<()> { unreachable!() }
        async fn storage_link(&self, _: &str, _: Option<u64>, _: crate::storage::LinkReach) -> WeftResult<crate::storage::LinkAnswer> { unreachable!() }
        async fn storage_copy(&self, _: &crate::storage::StorageScope, _: Option<&str>, _: &str, _: Option<crate::storage::KeepTtl>) -> WeftResult<Value> { unreachable!() }
        async fn storage_upload_slot(&self, _: &crate::storage::slot::UploadSlotRequest) -> WeftResult<String> { unreachable!() }
        async fn storage_claim_uploads(&self, _: &[(&str, &crate::weft_type::WeftType)]) -> WeftResult<Vec<Value>> { unreachable!() }
        fn wake_payload(&self) -> Option<&Value> { None }
        fn caller_connection(&self) -> Option<Arc<dyn crate::caller::CallerConnection>> { None }
    }

    /// A handle whose STORAGE verbs work (one fixed stored file, a
    /// configurable external link); everything else stays dead. Exists to
    /// pin what the storage handle asks the runtime for.
    struct StorageProbeHandle {
        /// Whether the external link it answers is public.
        public: bool,
        /// Every call that reached the runtime boundary, in order.
        calls: std::sync::Mutex<Vec<String>>,
        /// The run's flag: a test cancels the run through it.
        cancel: Arc<CancellationFlag>,
        /// The node's declared inputs, for what reads their types.
        inputs: HashMap<String, WeftType>,
        /// The live caller, when the test attaches one.
        caller: Option<Arc<crate::caller::FakeCallerConnection>>,
    }

    impl StorageProbeHandle {
        fn new(public: bool) -> Self {
            Self { public, calls: Default::default(), cancel: CancellationFlag::new_arc(), inputs: HashMap::new(), caller: None }
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }

        fn note(&self, call: String) {
            self.calls.lock().unwrap().push(call);
        }
    }

    fn probe_meta(key: &str) -> crate::storage::StoredFileMeta {
        crate::storage::StoredFileMeta {
            key: key.to_string(),
            mime_type: "image/png".into(),
            size_bytes: 3,
            filename: "p.png".into(),
            expires_at_unix: None,
            keep_ttl_secs: None,
            created_at_unix: 0,
            version: crate::storage::FIRST_FILE_VERSION,
        }
    }

    #[async_trait::async_trait]
    impl ContextHandle for StorageProbeHandle {
        async fn keep_state(&self, _: Value) -> WeftResult<Value> { unreachable!() }
        async fn save_state(&self, _: Value, _: SaveAt) -> WeftResult<()> { unreachable!() }
        fn resumed_helper(&self) -> Option<crate::run::saved::PausedHelper> { unreachable!() }
        async fn wait(&self, _: SignalSpec) -> WeftResult<Value> { unreachable!() }
        fn places(&self) -> &Places { unreachable!() }
        async fn register_signal(&self, _: SignalSpec, _: Value) -> WeftResult<()> { unreachable!() }
        fn own_infra(&self, _: &str, _: Option<&crate::instance::InstanceId>) -> WeftResult<crate::infra::InfraHandle> { unreachable!() }
        async fn endpoint_address(&self, _: &crate::infra::InfraHandle) -> WeftResult<crate::infra::EndpointAddress> { unreachable!() }
        fn shared(&self) -> Arc<crate::shared::Shared> { unreachable!() }
        // A service that never answers.
        async fn endpoint_call(&self, _: &str, _: EndpointMethod, _: &str, _: Option<Value>) -> WeftResult<Value> { std::future::pending().await }
        async fn open_connection(&self, _: &crate::access::Access, _: std::time::Duration) -> WeftResult<crate::access::OpenedConnection> { unreachable!() }
        async fn publish_access(&self, _: std::collections::BTreeMap<String, String>) -> WeftResult<crate::access::Access> { unreachable!() }
        async fn published_access(&self) -> WeftResult<Option<crate::access::Access>> { unreachable!() }
        async fn renew_connection(&self, _: &crate::access::Access, _: std::time::Duration) -> WeftResult<crate::access::OpenedConnection> { unreachable!() }
        async fn after_node(&self, _: crate::signal::CancelCall, _: Option<crate::primitive::AccessRef>) -> WeftResult<()> { unreachable!() }
        fn keep_secret(&self, _: Value) -> WeftResult<crate::secret::SecretId> { unreachable!() }
        async fn reveal_secret(&self, _: crate::secret::SecretId) -> WeftResult<Value> { unreachable!() }
        async fn log(&self, _: LogLevel, _: String) -> WeftResult<()> { unreachable!() }
        async fn tag_run(&self, _: Vec<String>) -> WeftResult<()> { unreachable!() }
        async fn stop_tagged(&self, _: String, _: StopSelf) -> WeftResult<()> { unreachable!() }
        async fn program_call(&self, _: crate::program::ProgramCall, _: StopSelf, _: Option<uuid::Uuid>) -> WeftResult<Value> { unreachable!() }
        async fn mint_instance_token(&self, _: &crate::instance::InstanceId, _: u64, _: bool, _: Option<uuid::Uuid>) -> WeftResult<crate::program::MintedInstanceToken> { unreachable!() }
        fn cancellation(&self) -> Arc<CancellationFlag> { self.cancel.clone() }
        fn declared_output_ports(&self) -> &HashMap<String, WeftType> { unreachable!() }
        fn stores_whole(&self, _: &str) -> bool { unreachable!() }
        fn declared_input_ports(&self) -> &HashMap<String, WeftType> { &self.inputs }
        fn wired_output_ports(&self) -> &std::collections::HashSet<String> { unreachable!() }
        fn is_output_read(&self, _: &str) -> bool { unreachable!() }
        fn leave_buses(&self, _: crate::bus::StreamEnd) { unreachable!() }
        async fn pulse_downstream(&self, _: crate::node::NodeOutput, _: Delivery) -> WeftResult<()> { unreachable!() }
        fn set_max_buffered_items(&self, _: &str, _: usize) -> WeftResult<()> { unreachable!() }
        async fn close_port(&self, _: &str) -> WeftResult<()> { unreachable!() }
        fn create_bus(&self, _: &str, _: crate::bus::BusOptions) -> WeftResult<(crate::bus::BusHandle, Value)> { unreachable!() }
        fn bus(&self, _: &Value) -> WeftResult<crate::bus::BusHandle> { unreachable!() }
        async fn storage_put(&self, scope: &crate::storage::StorageScope, _: Option<&str>, data: crate::storage::ByteStream, mime: &str, filename: &str, _: Option<crate::storage::KeepTtl>, _: Option<u64>) -> WeftResult<Value> {
            // A stream that broke off fails the write, worded the way the
            // storage service words it.
            let bytes = crate::storage::collect_stream(data).await.map_err(|e| WeftError::NodeFailed(format!("storage put: {e}")))?;
            self.note(format!("put {scope:?} {filename}"));
            Ok(crate::storage::StoredFile {
                key: "run/c1/put1".into(),
                mime_type: mime.into(),
                size_bytes: bytes.len() as u64,
                filename: filename.into(),
                version: crate::storage::FIRST_FILE_VERSION,
                link_secs: None,
            }
            .to_value())
        }
        async fn storage_put_from_url(&self, _: &crate::storage::StorageScope, _: Option<&str>, _: &str, _: Option<&str>, _: Option<&str>, _: Option<crate::storage::KeepTtl>) -> WeftResult<Value> { unreachable!() }
        async fn storage_get(&self, key: &str, _: Option<crate::storage::ByteRange>) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
            self.note(format!("get {key}"));
            if key.ends_with("/gone") {
                return Err(crate::storage::file_gone(&crate::storage::gone_message(key)));
            }
            // `stalled`: a store that sends one chunk and then nothing.
            if key == "stalled" {
                let first = futures::stream::once(async { Ok(bytes::Bytes::from_static(b"p")) });
                return Ok((probe_meta(key), Box::pin(futures::StreamExt::chain(first, futures::stream::pending()))));
            }
            Ok((probe_meta(key), crate::storage::bytes_stream(bytes::Bytes::from_static(b"png"))))
        }
        async fn storage_get_url(&self, url: &str, _: &str, _: &str, _: u64, _: Option<crate::storage::ByteRange>) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
            self.note(format!("get_url {url}"));
            Ok((probe_meta(""), crate::storage::bytes_stream(bytes::Bytes::from_static(b"from the url"))))
        }
        async fn storage_delete(&self, _: &str) -> WeftResult<()> { unreachable!() }
        async fn storage_list(&self, _: &crate::storage::StorageScope) -> WeftResult<Vec<crate::storage::StoredFileMeta>> { unreachable!() }
        async fn storage_replace(&self, key: &str, expected: Option<u64>, data: crate::storage::ByteStream, _: Option<u64>) -> WeftResult<crate::storage::ReplaceOutcome> {
            let bytes = crate::storage::collect_stream(data).await.unwrap();
            self.note(format!("replace {key} {expected:?}"));
            Ok(crate::storage::ReplaceOutcome::Replaced(crate::storage::StoredFile {
                size_bytes: bytes.len() as u64,
                version: crate::storage::FIRST_FILE_VERSION + 1,
                ..crate::storage::StoredFile::from(&probe_meta(key))
            }))
        }
        async fn record_file_edit(&self, _: crate::storage::FileEdit) -> WeftResult<()> { Ok(()) }
        async fn storage_keep(&self, _: &str, _: crate::storage::KeepTtl) -> WeftResult<()> { unreachable!() }
        async fn storage_link(&self, key: &str, ttl_secs: Option<u64>, reach: crate::storage::LinkReach) -> WeftResult<crate::storage::LinkAnswer> {
            self.note(format!("link {key} {ttl_secs:?} {reach:?}"));
            // `<...>/gone`: a file the store no longer holds; `<...>/down`:
            // a store that does not answer.
            if key.ends_with("/gone") {
                return Err(crate::storage::file_gone(&crate::storage::gone_message(key)));
            }
            if key.ends_with("/down") {
                return Err(WeftError::NodeFailed(format!("storage: link: error sending request for {key}")));
            }
            let link = match reach {
                crate::storage::LinkReach::Internal => crate::storage::FileLink { url: format!("http://store/{key}"), public: false },
                crate::storage::LinkReach::Container => crate::storage::FileLink { url: format!("http://containers/{key}"), public: false },
                crate::storage::LinkReach::External => crate::storage::FileLink { url: format!("https://out/{key}"), public: self.public },
            };
            Ok(crate::storage::LinkAnswer { link, file: probe_meta(key) })
        }
        async fn storage_copy(&self, scope: &crate::storage::StorageScope, _: Option<&str>, key: &str, _: Option<crate::storage::KeepTtl>) -> WeftResult<Value> {
            self.note(format!("copy {key} {scope:?}"));
            Ok(crate::storage::StoredFile { key: "project/p1/copy1".into(), link_secs: None, ..crate::storage::StoredFile::from(&probe_meta(key)) }.to_value())
        }
        async fn storage_upload_slot(&self, request: &crate::storage::slot::UploadSlotRequest) -> WeftResult<String> {
            self.note(format!("slot {} {:?}", request.accepts, request.scope));
            Ok("weft-upload:s".into())
        }
        async fn storage_claim_uploads(&self, claims: &[(&str, &crate::weft_type::WeftType)]) -> WeftResult<Vec<Value>> {
            let named: Vec<String> = claims.iter().map(|(slot, fits)| format!("{slot} {fits}")).collect();
            self.note(format!("claim {}", named.join(", ")));
            Ok(claims.iter().enumerate().map(|(i, _)| crate::storage::StoredFile::from(&probe_meta(&format!("project/p1/up{i}"))).to_value()).collect())
        }
        fn wake_payload(&self) -> Option<&Value> { None }
        fn caller_connection(&self) -> Option<Arc<dyn crate::caller::CallerConnection>> {
            self.caller.clone().map(|caller| caller as Arc<dyn crate::caller::CallerConnection>)
        }
    }

    fn probe_ctx(handle: Arc<StorageProbeHandle>) -> RunContext {
        RunContext::new(
            uuid::Uuid::nil(),
            "node-1".into(),
            "TestNode".into(),
            None,
            crate::RunId::nil(),
            LoopFrames::default(),
            None,
            inputs_bag(json!({})),
            Phase::Fire,
            handle,
        )
    }

    /// A pure node keeps to its run: it stores files for this run alone,
    /// receives its caller's upload and hands out the external link its
    /// caller fetches; storing beyond the run, keeping a file past it,
    /// granting an upload or linking a file for node code is refused,
    /// naming the flag.
    #[tokio::test]
    async fn a_pure_node_keeps_to_its_runs_files_and_its_caller() {
        let probe = Arc::new(StorageProbeHandle::new(true));
        let pure = super::pure::PureHandle { inner: probe.clone(), node_id: "n".into() };
        let bytes = || crate::storage::bytes_stream(bytes::Bytes::from_static(b"x"));
        let run = crate::storage::StorageScope::Run;
        pure.storage_put(&run, None, bytes(), "text/plain", "a.txt", None, None).await.expect("this run's own file");
        for (scope, keep) in [(crate::storage::StorageScope::Project, None), (run.clone(), Some(crate::storage::KeepTtl::Never))] {
            let refused = pure.storage_put(&scope, None, bytes(), "text/plain", "a.txt", keep, None).await.expect_err("beyond the run");
            assert!(refused.to_string().contains("features.pure"), "{refused}");
            let refused = pure.storage_copy(&scope, None, "k", keep).await.expect_err("a copy beyond the run");
            assert!(refused.to_string().contains("features.pure"), "{refused}");
        }
        pure.storage_copy(&run, None, "k", None).await.expect("a copy for this run");
        let linked = pure.storage_link("k", None, crate::storage::LinkReach::External).await.unwrap();
        assert_eq!(linked.link.url, "https://out/k");
        assert!(pure.storage_link("k", None, crate::storage::LinkReach::Internal).await.is_err());
        assert!(pure.storage_link("k", None, crate::storage::LinkReach::Container).await.is_err());
        pure.storage_claim_uploads(&[("weft-upload:s", &crate::weft_type::WeftType::parse("File").unwrap())]).await.expect("its caller's upload");
        let slot = crate::storage::slot::UploadSlotRequest {
            max_bytes: 1,
            accepts: "File".into(),
            minutes: 1,
            scope: run.clone(),
            keep: None,
        };
        assert!(pure.storage_upload_slot(&slot).await.unwrap_err().to_string().contains("features.pure"));
        assert_eq!(
            probe.calls(),
            ["put Run a.txt", "copy k Run", "link k None External", "claim weft-upload:s File"],
            "only what stays with the run reached the runtime"
        );
    }

    /// A stored file is copied inside storage, under the HANDLE's scope:
    /// the runtime is asked for a copy, and no byte is read.
    #[tokio::test]
    async fn a_copy_is_made_inside_storage() {
        let probe = Arc::new(StorageProbeHandle::new(false));
        let copied = probe_ctx(probe.clone())
            .storage(crate::storage::StorageScope::Project)
            .copy(&crate::storage::FileHandle::key("run/c1/img1"), None)
            .await
            .expect("copy");
        let copied = crate::storage::StoredFile::from_value(&copied).unwrap();
        assert_eq!(copied.key, "project/p1/copy1", "the emitted reference is the runtime's new key");
        assert_eq!(probe.calls(), ["copy run/c1/img1 Project"]);
    }

    /// A handle's link lifetime rides on every value it stores, and every
    /// link made from that value asks for it; a value without one asks
    /// for the default.
    #[tokio::test]
    async fn a_link_lives_as_long_as_its_value_says() {
        let probe = Arc::new(StorageProbeHandle::new(true));
        let ctx = probe_ctx(probe.clone());
        let stored = ctx
            .storage(crate::storage::StorageScope::Run)
            .link_lifetime(std::time::Duration::from_secs(7200))
            .unwrap()
            .put(b"x".to_vec(), "text/plain", "a.txt", None)
            .await
            .unwrap();
        assert_eq!(stored["__weft_blob__"]["linkSecs"], json!(7200));
        let storage = ctx.storage(crate::storage::StorageScope::Run);
        let file = crate::storage::FileHandle::from_value(&stored).unwrap();
        assert_eq!(storage.internal_link(&file).await.unwrap().url, "http://store/run/c1/put1");
        assert_eq!(storage.container_link(&file).await.unwrap().url, "http://containers/run/c1/put1");
        storage.external_link(&crate::storage::FileHandle::key("run/c1/other")).await.unwrap();
        assert_eq!(
            probe.calls(),
            [
                "put Run a.txt",
                "link run/c1/put1 Some(7200) Internal",
                "link run/c1/put1 Some(7200) Container",
                "link run/c1/other None External"
            ]
        );
    }

    /// The slots of one claim reach the runtime in ONE call, in order, and
    /// every file received carries the handle's link lifetime; the
    /// one-slot claim is that same call with one slot; no slot asks the
    /// runtime nothing.
    #[tokio::test]
    async fn uploads_are_claimed_together_in_one_call() {
        let probe = Arc::new(StorageProbeHandle::new(true));
        let ctx = probe_ctx(probe.clone());
        let storage = ctx.storage(crate::storage::StorageScope::Run).link_lifetime(std::time::Duration::from_secs(600)).unwrap();
        let image = crate::weft_type::WeftType::parse("Image").unwrap();
        let video = crate::weft_type::WeftType::parse("Video").unwrap();
        let files = storage.claim_uploads(&[("weft-upload:a", &image), ("weft-upload:b", &video)]).await.unwrap();
        let files: Vec<crate::storage::StoredFile> = files.iter().map(|f| crate::storage::StoredFile::from_value(f).unwrap()).collect();
        let keys: Vec<&str> = files.iter().map(|f| f.key.as_str()).collect();
        assert_eq!(keys, ["project/p1/up0", "project/p1/up1"], "in the claims' order");
        assert!(files.iter().all(|f| f.link_secs == Some(600)), "{files:?}");
        let one = storage.claim_upload("weft-upload:c", &image).await.unwrap();
        assert_eq!(crate::storage::StoredFile::from_value(&one).unwrap().link_secs, Some(600));
        assert!(storage.claim_uploads(&[]).await.unwrap().is_empty(), "no slot, no call");
        assert_eq!(probe.calls(), ["claim weft-upload:a Image, weft-upload:b Video", "claim weft-upload:c Image"]);
    }

    /// A link lifetime no link can live is refused on the handle, before
    /// anything is stored.
    #[test]
    fn a_handle_refuses_a_link_lifetime_no_link_can_live() {
        let ctx = probe_ctx(Arc::new(StorageProbeHandle::new(true)));
        for lifetime in [
            std::time::Duration::from_millis(500),
            std::time::Duration::from_secs(crate::storage::MAX_LINK_SECS + 1),
            std::time::Duration::from_secs(10 * 365 * 24 * 3600),
        ] {
            let refused = ctx.storage(crate::storage::StorageScope::Run).link_lifetime(lifetime).err().expect("out of range");
            assert!(matches!(refused, WeftError::Input(_)), "{refused:?}");
            assert!(refused.to_string().contains("a link lives 1 second to 7 days"), "{refused}");
        }
        let refused = ctx.storage(crate::storage::StorageScope::Run).link_lifetime(std::time::Duration::from_millis(500)).err().expect("too short");
        assert!(refused.to_string().contains("not under a second"), "half a second is said as it is: {refused}");
        for lifetime in [1, crate::storage::MAX_LINK_SECS] {
            assert!(ctx.storage(crate::storage::StorageScope::Run).link_lifetime(std::time::Duration::from_secs(lifetime)).is_ok());
        }
    }

    /// Rewriting a file keeps the link lifetime its value carried, and a
    /// handle with a lifetime of its own sets it, as a put does: on a
    /// replace, on an edit that changes the bytes, and on one that leaves
    /// them as they were.
    #[tokio::test]
    async fn a_rewritten_file_keeps_its_link_lifetime() {
        let ctx = probe_ctx(Arc::new(StorageProbeHandle::new(true)));
        let lasting = crate::storage::FileHandle::Key { key: "project/p1/f1".into(), link_secs: Some(7200) };
        let plain = ctx.storage(crate::storage::StorageScope::Project);
        let set = ctx.storage(crate::storage::StorageScope::Project).link_lifetime(std::time::Duration::from_secs(60)).unwrap();
        let secs = |value: &Value| crate::storage::StoredFile::from_value(value).unwrap().link_secs;

        assert_eq!(secs(&plain.replace(&lasting, b"new".to_vec()).await.unwrap()), Some(7200));
        assert_eq!(secs(&plain.edit(&lasting, |_| Ok(b"new".to_vec())).await.unwrap()), Some(7200));
        assert_eq!(secs(&plain.edit(&lasting, |old| Ok(old.to_vec())).await.unwrap()), Some(7200), "unchanged");
        assert_eq!(secs(&plain.replace(&crate::storage::FileHandle::key("project/p1/f1"), b"new".to_vec()).await.unwrap()), None);

        assert_eq!(secs(&set.replace(&lasting, b"new".to_vec()).await.unwrap()), Some(60));
        assert_eq!(secs(&set.edit(&lasting, |_| Ok(b"new".to_vec())).await.unwrap()), Some(60));
        assert_eq!(secs(&set.edit(&lasting, |old| Ok(old.to_vec())).await.unwrap()), Some(60), "unchanged");
    }

    /// `MediaForm::Url` is a preference: the slot takes the file's
    /// external link when the internet can open it and falls back to
    /// inline bytes when it cannot.
    #[tokio::test]
    async fn externalize_url_form_falls_back_to_inline_without_a_public_link() {
        use crate::storage::media::ExternalizePolicy;
        let file = crate::storage::StoredFile::from(&probe_meta("project/p1/img1"));
        let ty = WeftType::parse("Image").unwrap();
        let out = probe_ctx(Arc::new(StorageProbeHandle::new(true)))
            .storage(crate::storage::StorageScope::Project)
            .externalize(&file.to_value(), &ty, ExternalizePolicy::urls())
            .await
            .unwrap();
        assert_eq!(out, json!("https://out/project/p1/img1"));
        let out = probe_ctx(Arc::new(StorageProbeHandle::new(false)))
            .storage(crate::storage::StorageScope::Project)
            .externalize(&file.to_value(), &ty, ExternalizePolicy::urls())
            .await
            .unwrap();
        let s = out.as_str().unwrap();
        assert!(s.starts_with("data:image/png;base64,"), "{s}");
    }

    /// A value naming files stored long ago: the ones still there come
    /// out external, a file the store no longer holds comes back in the
    /// list with its slot untouched and its own failure, whichever form
    /// its kind takes, and a store that does not answer fails the call.
    #[tokio::test]
    async fn externalize_existing_hands_back_the_files_that_are_gone() {
        use crate::storage::media::{ExternalizePolicy, MediaForm};
        let image = |key: &str| crate::storage::StoredFile::from(&probe_meta(key)).to_value();
        let ty = WeftType::parse("List[Image]").unwrap();
        let storage = probe_ctx(Arc::new(StorageProbeHandle::new(true))).storage(crate::storage::StorageScope::Project);
        let gone = image("run/r1/gone");
        let value = json!([image("project/p1/img1"), gone, gone]);

        for policy in [ExternalizePolicy::urls(), ExternalizePolicy { image: MediaForm::Inline, ..ExternalizePolicy::urls() }] {
            let (out, missing) = storage.externalize_existing(&value, &ty, policy).await.unwrap();
            assert!(out[0].is_string(), "{out}");
            assert_eq!((&out[1], &out[2]), (&gone, &gone), "the slot keeps its stored-file value");
            assert_eq!(missing.len(), 1, "each distinct file once");
            assert_eq!(missing[0].file.value, gone);
            assert_eq!(missing[0].file.kind, crate::weft_type::FileKind::Image);
            assert!(matches!(&missing[0].failure, WeftError::FileGone(said) if said.starts_with("storage: File 'run/r1/gone' is no longer available")), "{:?}", missing[0].failure);
        }

        let failed = storage.externalize(&value, &ty, ExternalizePolicy::urls()).await.unwrap_err();
        assert!(matches!(failed, WeftError::FileGone(_)), "the plain verb fails with the file's failure: {failed:?}");

        let down = json!([gone, image("project/p1/down")]);
        let failed = storage.externalize_existing(&down, &ty, ExternalizePolicy::urls()).await.unwrap_err();
        assert!(matches!(&failed, WeftError::NodeFailed(said) if said.contains("error sending request")), "{failed:?}");
    }

    /// A file value whose handle is a url (what `@asset("https://...")`
    /// builds to) reads through the same `get_bytes` as a stored one: the
    /// worker's handle fetches the url, once, and storage is never asked.
    #[tokio::test]
    async fn a_url_file_is_read_from_its_url_once_and_never_from_storage() {
        let probe = Arc::new(StorageProbeHandle::new(true));
        let storage = probe_ctx(probe.clone()).storage(crate::storage::StorageScope::Project);
        let file = crate::storage::FileHandle::Url {
            url: "https://cdn.example/a.bin".into(),
            mime_type: "application/octet-stream".into(),
            filename: "a.bin".into(),
            size_bytes: 12,
        };
        let (_, bytes) = storage.get_bytes(&file).await.unwrap();
        assert_eq!(&bytes[..], b"from the url");
        assert_eq!(probe.calls(), ["get_url https://cdn.example/a.bin"]);
    }

    /// `external_file` answers the link, mime and filename together: a
    /// public link with the file's RECORD (no byte read), else the inline
    /// bytes; a url-backed file answers from its own value.
    #[tokio::test]
    async fn external_file_carries_the_link_or_the_bytes_with_the_meta() {
        let stored = crate::storage::FileHandle::key("project/p1/img1");
        let probe = Arc::new(StorageProbeHandle::new(true));
        let ctx = probe_ctx(probe.clone());
        let storage = ctx.storage(crate::storage::StorageScope::Project);
        let out = storage.external_file(&stored).await.unwrap();
        assert_eq!(out.url, "https://out/project/p1/img1");
        assert_eq!((out.mime_type.as_str(), out.filename.as_str()), ("image/png", "p.png"));
        assert_eq!(probe.calls(), ["link project/p1/img1 None External"], "one call, and no byte was read");
        let external = crate::storage::FileHandle::Url {
            url: "https://cdn.example/a.mp3".into(),
            mime_type: "audio/mpeg".into(),
            filename: "a.mp3".into(),
            size_bytes: 9,
        };
        let out = storage.external_file(&external).await.unwrap();
        assert_eq!(out.url, "https://cdn.example/a.mp3");
        assert_eq!((out.mime_type.as_str(), out.filename.as_str()), ("audio/mpeg", "a.mp3"));

        let ctx = probe_ctx(Arc::new(StorageProbeHandle::new(false)));
        let out = ctx.storage(crate::storage::StorageScope::Project).external_file(&stored).await.unwrap();
        assert_eq!(out.url, crate::storage::media::data_url("image/png", b"png"));
        assert_eq!(out.filename, "p.png");
    }

    /// A slot is held to what a slot can be before the runtime is asked,
    /// and lands in the handle's scope.
    #[tokio::test]
    async fn an_upload_slot_is_checked_and_lands_in_the_handles_scope() {
        let probe = Arc::new(StorageProbeHandle::new(true));
        let ctx = probe_ctx(probe.clone());
        let slot = ctx.storage(crate::storage::StorageScope::Project).upload_slot(1 << 30, "Video", 60, None).await.unwrap();
        assert_eq!(slot, "weft-upload:s");
        let refused = ctx.storage(crate::storage::StorageScope::Project).upload_slot(1, "String", 60, None).await.unwrap_err();
        assert!(refused.to_string().contains("file type"), "{refused}");
        let refused = ctx.storage(crate::storage::StorageScope::Asset).upload_slot(1, "File", 60, None).await.unwrap_err();
        assert!(refused.to_string().contains("lands in"), "{refused}");
        assert_eq!(probe.calls(), ["slot Video Project"]);
    }

    // A cancelled run ends what its ctx handed out on its own: an
    // endpoint call to a service that never answers, a storage read
    // whose store went quiet, and a write fed by a stream that never
    // ends, each with the cancelled error rather than a failure.
    crate::stress_test!(
        name: a_cancelled_run_ends_an_endpoint_call_and_its_storage_streams,
        runs: 8,
        worker_threads: 4,
        async fn body() {
            let probe = Arc::new(StorageProbeHandle::new(true));
            let ctx = probe_ctx(probe.clone());
            let endpoint = EndpointHandle {
                handle: ctx.handle.clone(),
                infra: crate::infra::InfraHandle::new("db", "api", None),
                url: "http://svc:80".into(),
                public_url: None,
            };
            let call = tokio::spawn(async move { endpoint.call(EndpointMethod::Get, "/slow", None).await.map(|_| ()) });
            let reader = ctx.clone();
            let read = tokio::spawn(async move {
                reader.storage(crate::storage::StorageScope::Run).get_bytes(&crate::storage::FileHandle::key("stalled")).await.map(|_| ())
            });
            let writer = ctx.clone();
            let write = tokio::spawn(async move {
                let endless: crate::storage::ByteStream = Box::pin(futures::stream::pending());
                writer.storage(crate::storage::StorageScope::Run).put_stream(endless, "text/plain", "t.txt", None).await.map(|_| ())
            });
            probe.cancel.cancel_because(crate::run::CancelCause::User);
            for (what, task) in [("the endpoint call", call), ("the storage read", read), ("the storage write", write)] {
                let ended = tokio::time::timeout(std::time::Duration::from_secs(5), task).await.expect("it ended").unwrap();
                assert!(matches!(ended, Err(WeftError::Cancelled)), "{what}: {ended:?}");
            }
        }
    );

    /// A typed receive stores a picture the caller sent inline in a place
    /// its type declares a file, and refuses a stored-file object the
    /// caller made up, before anything is stored.
    #[tokio::test]
    async fn a_typed_receive_stores_an_inline_picture_and_refuses_a_forged_file() {
        let probe = Arc::new(StorageProbeHandle::new(true));
        let ctx = probe_ctx(probe.clone());
        let declared = WeftType::parse("{ img: Image, note: String }").unwrap();
        let png: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR";
        let sent = json!({ "img": crate::storage::media::data_url("image/png", png), "note": "hi" });
        let taken = crate::caller::InboundMessage::Json(sent).into_value(&ctx, &declared, "body", None).await.unwrap().unwrap();
        let stored = crate::storage::FileHandle::from_value(&taken["img"]).unwrap();
        assert_eq!(stored, crate::storage::FileHandle::key("run/c1/put1"), "the picture became a stored file: {taken}");
        assert_eq!(taken["note"], "hi");
        assert_eq!(probe.calls(), ["put Run body"]);

        let forged = json!({ "img": WeftType::file_marker(crate::weft_type::FileKind::Image, json!({ "key": "project/p1/secret.png", "mimeType": "image/png" })), "note": "hi" });
        let refused = crate::caller::InboundMessage::Json(forged).into_value(&ctx, &declared, "body", None).await.unwrap().unwrap_err();
        assert!(refused.contains("stored-file object"), "{refused}");
        assert_eq!(probe.calls().len(), 1, "nothing more stored");
    }

    /// A typed send links a file where the input's type places one, and
    /// leaves whole a `JsonDict` that merely holds a file's marker key:
    /// the type decides what is a file, never the key.
    #[tokio::test]
    async fn a_typed_send_links_a_file_by_its_type_and_leaves_a_dict_alone() {
        let mut probe = StorageProbeHandle::new(true);
        probe.inputs.insert("body".into(), WeftType::parse("{ report: Blob, meta: JsonDict }").unwrap());
        let probe = Arc::new(probe);
        let ctx = probe_ctx(probe.clone());
        let file = crate::storage::StoredFile::from(&probe_meta("run/c1/r")).to_value();
        let lookalike = file.clone();
        let value = json!({ "report": file, "meta": lookalike });
        let chunk = crate::caller::OutboundChunk::of_input(&ctx, "body", value, crate::signal::DataType::Json).await.unwrap();
        let crate::caller::OutboundChunk::Json(sent) = chunk else { panic!("a json chunk: {chunk:?}") };
        assert_eq!(
            sent["report"],
            json!({ "url": "https://out/run/c1/r", "mimeType": "image/png", "filename": "p.png", "sizeBytes": 3 })
        );
        assert_eq!(sent["meta"], lookalike, "a JsonDict is not a file, whatever key it holds");
    }

    fn ctx(inputs_json: serde_json::Value) -> RunContext {
        RunContext::new(
            uuid::Uuid::nil(),
            "node-1".into(),
            "TestNode".into(),
            None,
            crate::RunId::nil(),
            LoopFrames::default(),
            None,
            inputs_bag(inputs_json),
            Phase::Fire,
            Arc::new(DeadHandle),
        )
    }

    /// The bag accessor family: required, optional, defaulted, raw;
    /// error stamping and the loud wrong-type-behind-a-default rule.
    #[test]
    fn bag_resolves_and_stamps_errors() {
        let c = ctx(json!({"url": "http://x", "n": "not-a-number", "keep": true}));
        assert_eq!(c.inputs.get::<String>("url").unwrap(), "http://x");
        assert!(c.inputs.get::<bool>("keep").unwrap());
        assert_eq!(c.inputs.opt::<String>("missing").unwrap(), None);
        assert_eq!(c.inputs.get_or("ttl_days", 30u64).unwrap(), 30);
        assert_eq!(c.inputs.get::<Value>("url").unwrap(), json!("http://x"));
        assert!(c.inputs.raw("missing").is_none());

        // Wrong type stamps an input error naming the input.
        let e = c.inputs.get::<u64>("n").unwrap_err();
        assert!(matches!(&e, WeftError::Input(m) if m.contains("input 'n'")), "{e}");
        // Absent required values name their side.
        let e = c.inputs.get::<String>("missing").unwrap_err().to_string();
        assert!(e.contains("missing required input 'missing'"), "{e}");
        // A defaulted knob still errors loud on a present wrong type.
        assert!(c.inputs.get_or("n", 5u64).is_err());
        // Explicit null reads as absent for opt.
        let c = ctx(json!({"x": null}));
        assert_eq!(c.inputs.opt::<String>("x").unwrap(), None);
    }

    /// A required wake-field read with no payload is a loud error,
    /// never a default; the whole-record read fails loud too.
    #[test]
    fn wake_without_a_payload_fails_loud() {
        let c = ctx(json!({}));
        let e = c.wake.get::<Value>("anything").unwrap_err().to_string();
        assert!(e.contains("missing required wake field 'anything'"), "{e}");
        let e = c.wake.object().unwrap_err().to_string();
        assert!(e.contains("no wake payload was delivered"), "{e}");
    }

    /// An object payload's top-level fields land in the wake bag with
    /// the full accessor family; a non-object payload has no named
    /// fields and stays reachable raw.
    #[test]
    fn wake_bag_reads_object_payload_fields() {
        let bag = ValueBag::wake(Some(&json!({"scheduledTime": "t1", "n": 3})));
        assert_eq!(bag.get::<String>("scheduledTime").unwrap(), "t1");
        assert_eq!(bag.get_or("absent", 7u64).unwrap(), 7);
        assert!(bag.get::<String>("n").is_err(), "present wrong type errors loud");

        let non_object = ValueBag::wake(Some(&json!([1, 2])));
        let e = non_object.get::<Value>("x").unwrap_err().to_string();
        assert!(e.contains("missing required wake field 'x'"), "{e}");
        let e = non_object.object().unwrap_err().to_string();
        assert!(e.contains("wake payload is not an object"), "{e}");
    }

    /// `nested`: an object-valued input read as its own bag. Absent =
    /// an empty bag (defaulted reads all answer); a present non-object
    /// value errors loud, never a silent empty.
    #[test]
    fn nested_reads_an_object_input_as_a_bag() {
        let bag = inputs_bag(json!({"config": {"model": "m", "temperature": 0.2}, "bad": 5}));
        let cfg = bag.nested("config").unwrap();
        assert_eq!(cfg.get::<String>("model").unwrap(), "m");
        assert_eq!(cfg.get_or("absent", 7u64).unwrap(), 7);

        let empty = bag.nested("missing").unwrap();
        assert_eq!(empty.get_or("model", "default".to_string()).unwrap(), "default");

        let e = bag.nested("bad").unwrap_err().to_string();
        assert!(e.contains("not an object"), "{e}");
    }

    /// The whole-record read: the inputs bag always answers; a wake
    /// bag answers exactly the payload's fields.
    #[test]
    fn object_hands_out_the_whole_bag() {
        assert_eq!(inputs_bag(json!({"a": 1})).object().unwrap().len(), 1);
        assert_eq!(inputs_bag(json!({})).object().unwrap().len(), 0);
        let wake = ValueBag::wake(Some(&json!({"a": 1, "b": 2})));
        assert_eq!(wake.object().unwrap().len(), 2);
    }
}

#[cfg(test)]
mod node_input_bag_tests {
    use super::*;
    use serde_json::json;

    /// A minimal NodeDefinition: declared inputs (name, optional default)
    /// + body config.
    fn node(inputs: &[(&str, Option<Value>)], config: serde_json::Value) -> crate::project::NodeDefinition {
        serde_json::from_value(json!({
            "id": "n1", "nodeType": "Test", "label": null,
            "config": config, "position": {"x": 0.0, "y": 0.0},
            "inputs": inputs.iter().map(|(name, default)| json!({
                "name": name, "portType": "String", "required": false,
                "default": default
            })).collect::<Vec<_>>(),
            "outputs": [], "features": {}, "scope": [], "groupBoundary": null,
            "requiresInfra": false, "images": []
        }))
        .expect("test node")
    }

    fn delivered(values: serde_json::Value) -> serde_json::Map<String, Value> {
        values.as_object().unwrap().clone()
    }

    /// A node whose one input carries a stamped access widget.
    fn access_node(optional: bool, config: serde_json::Value) -> crate::project::NodeDefinition {
        serde_json::from_value(json!({
            "id": "n1", "nodeType": "Test", "label": null,
            "config": config, "position": {"x": 0.0, "y": 0.0},
            "inputs": [{
                "name": "account", "portType": "Access", "required": false,
                "widget": { "kind": "access", "service": "slack", "optional": optional }
            }],
            "outputs": [], "features": {}, "scope": [], "groupBoundary": null,
            "requiresInfra": false, "images": []
        }))
        .expect("test access node")
    }

    /// The four arms of [`ValueBag::access`]: picked, optional and
    /// unpicked, required and unpicked (errors naming the service),
    /// and a non-access input (its own loud error).
    #[test]
    fn access_reads_the_pick_through_the_stamped_port() {
        let picked = access_node(false, json!({}));
        let handle = json!({"account": {"id": "g-1", "identity": "Q"}});
        let bag = node_input_bag(&picked, &Vec::new(), delivered(handle), &[]).expect("bag");
        let marker = bag.access("account").expect("read").expect("picked");
        assert_eq!(marker.service(), "slack");

        let optional = access_node(true, json!({}));
        let bag = node_input_bag(&optional, &Vec::new(), delivered(json!({})), &[]).expect("bag");
        assert!(bag.access("account").expect("read").is_none(), "optional + unpicked = None");

        let required = access_node(false, json!({}));
        let bag = node_input_bag(&required, &Vec::new(), delivered(json!({})), &[]).expect("bag");
        let err = bag.access("account").unwrap_err().to_string();
        assert!(err.contains("no slack connection picked"), "{err}");

        let plain = node(&[("prompt", None)], json!({}));
        let bag = node_input_bag(&plain, &Vec::new(), delivered(json!({})), &[]).expect("bag");
        let err = bag.access("prompt").unwrap_err().to_string();
        assert!(err.contains("not an access (connection picker) input"), "{err}");
    }

    /// Only what the ready paths delivered reaches the bag: a constant
    /// written for a port arrives through `port_literals` like a wire,
    /// and whatever is left in `config` is not a port's value.
    #[test]
    fn only_delivered_values_reach_the_bag() {
        let n = node(&[("to", None)], json!({"label": "x", "to": "braces"}));
        let bag = node_input_bag(&n, &Vec::new(), delivered(json!({"to": 10})), &[]).expect("bag");
        assert_eq!(bag.get::<u64>("to").unwrap(), 10, "the delivered value is the value");
        assert!(bag.raw("label").is_none(), "config is not an input home");
        assert_eq!(bag.object().unwrap().len(), 1);
    }

    /// No name is special: an OBJECT wired to an input (a config node's
    /// output, an input that happens to be named `config`) arrives as
    /// that object, never spread into the bag. The node reads it and
    /// decides what to do with it.
    #[test]
    fn a_wired_object_arrives_as_that_object() {
        let n = node(&[("prompt", None), ("config", None)], json!({}));
        let bag = node_input_bag(&n, &Vec::new(),
            delivered(json!({
                "prompt": "hi",
                "config": {"model": "from-config-node", "temperature": 0.2}
            })),
            &[],
        )
        .expect("bag");
        assert_eq!(
            bag.get::<Value>("config").unwrap(),
            json!({"model": "from-config-node", "temperature": 0.2}),
            "the object is data on its input, not spread"
        );
        assert!(bag.raw("model").is_none(), "no key of the object leaks into the bag");
    }

    /// Defaults fill last: an absent declared input gets its default;
    /// wires and braces values beat it; a CLOSED wired input stays
    /// absent (the closure is not masked by the default).
    #[test]
    fn defaults_fill_last_and_never_mask_a_closure() {
        let n = node(
            &[("method", Some(json!("GET"))), ("model", Some(json!("base")))],
            json!({}),
        );
        let bag = node_input_bag(&n, &Vec::new(), delivered(json!({"model": "wired"})), &[]).expect("bag");
        assert_eq!(bag.get::<String>("method").unwrap(), "GET", "absent input reads its default");
        assert_eq!(bag.get::<String>("model").unwrap(), "wired", "a wired value beats the default");
        // The default shows through the whole-record read too: the bag
        // is one consistent view, get/object/iter never disagree.
        assert_eq!(bag.object().unwrap().get("method"), Some(&json!("GET")));

        let bag =
            node_input_bag(&n, &Vec::new(), delivered(json!({})), &["method".to_string()]).expect("bag");
        assert!(bag.raw("method").is_none(), "a closed input is not defaulted");

        // A null on a plain String port is no value: the default fills it.
        let bag = node_input_bag(&n, &Vec::new(), delivered(json!({"method": null})), &[]).expect("bag");
        assert_eq!(bag.get::<String>("method").unwrap(), "GET");
        // On a nullable port the null IS the value and stays.
        let nullable: crate::project::NodeDefinition = serde_json::from_value(json!({
            "id": "n1", "nodeType": "Test", "label": null,
            "config": {}, "position": {"x": 0.0, "y": 0.0},
            "inputs": [{ "name": "note", "portType": "String | Null", "required": false, "default": "hi" }],
            "outputs": [], "features": {}, "scope": [], "groupBoundary": null,
            "requiresInfra": false, "images": []
        })).unwrap();
        let bag = node_input_bag(&nullable, &Vec::new(), delivered(json!({"note": null})), &[]).expect("bag");
        assert_eq!(bag.raw("note"), Some(&json!(null)), "null is data on a nullable port");
    }

    /// Compiler/editor plumbing keys living in the config blob
    /// (`parentId`, `_`-reserved) never reach the bag: node bodies
    /// only ever see their own inputs.
    #[test]
    fn internal_config_keys_never_reach_the_bag() {
        let n = node(
            &[("url", None)],
            json!({"parentId": "g1", "_label": "My node", "_tags": ["a"]}),
        );
        let bag = node_input_bag(&n, &Vec::new(), delivered(json!({"url": "http://x"})), &[]).expect("bag");
        assert_eq!(bag.get::<String>("url").unwrap(), "http://x");
        assert!(bag.raw("parentId").is_none(), "parentId is compiler plumbing, not input data");
        assert!(bag.raw("_label").is_none(), "_-reserved keys are editor plumbing, not input data");
        assert!(bag.raw("_tags").is_none());
        assert_eq!(bag.object().unwrap().len(), 1, "the whole-record read agrees");
    }

    /// Connection inputs get their metadata threaded onto the bag
    /// value: an access input's stored `{id, identity}` becomes the
    /// full Access marker (service from the stamped widget). A
    /// remote_select's PASTED raw id (a plain string) passes through
    /// untouched; the object pick form is covered by
    /// `a_remote_select_pick_object_unwraps_to_the_bare_id`.
    #[test]
    fn connection_widgets_thread_their_metadata_into_the_bag() {
        let n: crate::project::NodeDefinition = serde_json::from_value(json!({
            "id": "n1", "nodeType": "SlackAccess", "label": null,
            "config": {},
            "position": {"x": 0.0, "y": 0.0}, "scope": [],
            "inputs": [
                {"name": "account", "portType": "Access", "required": false,
                 "widget": {"kind": "access", "service": "slack"}},
                {"name": "channel", "portType": "String", "required": false,
                 "widget": {"kind": "remote_select", "access": "account", "sources": [
                     {"kind": "list", "get": "https://x/list", "items": "channels",
                      "label": "name", "value": "id"}]}},
            ],
            "outputs": [],
        }))
        .expect("node json");
        let written = json!({
            "account": {"id": "grant-1", "identity": "Q @ Acme"},
            "channel": "C42"
        });
        let bag = node_input_bag(&n, &Vec::new(), delivered(written), &[]).expect("bag");

        let access: crate::access::Access = bag.get("account").unwrap();
        assert_eq!(access.access_id(), "grant-1");
        assert_eq!(access.service(), "slack");
        assert_eq!(access.identity(), Some("Q @ Acme"));

        assert_eq!(bag.get::<String>("channel").unwrap(), "C42", "a pasted raw id, untouched");
    }

    /// A remote_select's stored `{id, label}` pick object arrives at
    /// the node as the BARE id string (the label is an editor-side
    /// display cache); a pick object without a string id fails the
    /// bag build loud. An access widget without its compiler-stamped
    /// service is a broken node spec and fails loud too.
    #[test]
    fn a_remote_select_pick_object_unwraps_to_the_bare_id() {
        let make = |service: Value| -> crate::project::NodeDefinition {
            serde_json::from_value(json!({
                "id": "n1", "nodeType": "SlackSendMessage", "label": null,
                "config": {},
                "position": {"x": 0.0, "y": 0.0}, "scope": [],
                "inputs": [
                    {"name": "account", "portType": "Access", "required": false,
                     "widget": {"kind": "access", "service": service}},
                    {"name": "channel", "portType": "String", "required": false,
                     "widget": {"kind": "remote_select", "access": "account", "sources": [
                         {"kind": "list", "get": "https://x/list", "items": "channels",
                          "label": "name", "value": "id"}]}},
                ],
                "outputs": [],
            }))
            .expect("node json")
        };

        let n = make(json!("slack"));
        let pick = json!({"channel": {"id": "C42", "label": "#general"}});
        let bag = node_input_bag(&n, &Vec::new(), delivered(pick), &[]).expect("bag");
        assert_eq!(bag.get::<String>("channel").unwrap(), "C42", "the object form unwraps");

        let bad = json!({"channel": {"label": "#general"}});
        let e = node_input_bag(&n, &Vec::new(), delivered(bad), &[]).unwrap_err();
        assert!(e.contains("string `id`"), "{e}");

        let n = make(json!(null));
        let picked = json!({"account": {"id": "00000000-0000-0000-0000-000000000001"}});
        let e = node_input_bag(&n, &Vec::new(), delivered(picked), &[]).unwrap_err();
        assert!(e.contains("no service stamp"), "{e}");
        // A node checking no caller leaves its widget unstamped and the
        // field empty, and runs.
        node_input_bag(&n, &Vec::new(), delivered(json!({})), &[]).expect("an empty unstamped field is no connection");
    }

    /// A CONSUMER input declaring `requiresScopes` stamps them onto a
    /// wired access marker, so resolution can hold a verified
    /// connection to them; the emitting access node never carries them.
    #[test]
    fn required_permissions_are_stamped_by_the_consumer() {
        let n: crate::project::NodeDefinition = serde_json::from_value(json!({
            "id": "n1", "nodeType": "ListFiles", "label": null,
            "config": {},
            "position": {"x": 0.0, "y": 0.0}, "scope": [],
            "inputs": [
                {"name": "account", "portType": "Access", "required": true,
                 "requiresScopes": ["drive.readonly"]},
            ],
            "outputs": [],
        }))
        .expect("node json");
        let wired = crate::access::Access::new("grant-1", "google", None).to_value();
        let bag = node_input_bag(&n, &Vec::new(), delivered(json!({"account": wired})), &[]).expect("bag");
        let access: crate::access::Access = bag.get("account").unwrap();
        assert_eq!(access.required_permissions(), ["drive.readonly".to_string()]);
    }

    /// An unconnected access input stays ABSENT (a loud missing-input
    /// read), never a half-built marker; a wired raw id on a
    /// remote_select passes through.
    #[test]
    fn unconnected_access_stays_absent_and_wired_ids_pass_through() {
        let n: crate::project::NodeDefinition = serde_json::from_value(json!({
            "id": "n1", "nodeType": "SlackAccess", "label": null,
            "config": {},
            "position": {"x": 0.0, "y": 0.0}, "scope": [],
            "inputs": [
                {"name": "account", "portType": "Access", "required": false,
                 "widget": {"kind": "access", "service": "slack"}},
                {"name": "channel", "portType": "String", "required": false,
                 "widget": {"kind": "remote_select", "access": "account", "sources": [
                     {"kind": "list", "get": "https://x/list", "items": "channels",
                      "label": "name", "value": "id"}]}},
            ],
            "outputs": [],
        }))
        .expect("node json");
        let bag = node_input_bag(&n, &Vec::new(), delivered(json!({"channel": "C-wired"})), &[]).expect("bag");
        assert!(bag.raw("account").is_none(), "unconnected = absent, reads fail loud");
        assert_eq!(bag.get::<String>("channel").unwrap(), "C-wired");
    }

    /// `custom()` hands back the instance's DATA inputs only: the node
    /// type's own spec-declared settings are excluded, without the node
    /// body hardcoding its setting names.
    #[test]
    fn custom_excludes_the_specs_own_settings() {
        let n: crate::project::NodeDefinition = serde_json::from_value(json!({
            "id": "n1", "nodeType": "ExecPython", "label": null,
            "config": {},
            "position": {"x": 0.0, "y": 0.0}, "scope": [],
            "inputs": [
                {"name": "code", "portType": "String", "required": true, "fromSpec": true},
                {"name": "a", "portType": "Number", "required": false},
            ],
            "outputs": [],
        }))
        .expect("node json");
        let bag = node_input_bag(&n, &Vec::new(), delivered(json!({"code": "return {}", "a": 7})), &[]).expect("bag");
        let data: Vec<&str> = bag.custom().map(|(k, _)| k.as_str()).collect();
        assert_eq!(data, vec!["a"], "settings are excluded, instance ports remain");
        let settings: Vec<&str> = bag.declared().map(|(k, _)| k.as_str()).collect();
        assert_eq!(settings, vec!["code"], "declared() is the exact complement");
        assert!(bag.raw("code").is_some(), "the setting is still readable by name");
        assert_eq!(bag.get::<u64>("a").unwrap(), 7, "named reads cover custom ports too");
    }
}
