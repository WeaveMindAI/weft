//! Per-node self-tests: the `Node::tests()` surface plus the two rigs
//! that run them.
//!
//! A node declares its tests in a `tests.rs` next to its `mod.rs`
//! (`pub fn tests() -> Vec<NodeTest>`), bridged through the node's
//! `impl Node` (`fn tests(&self) { tests::tests() }`). Three tiers:
//!
//! - **basic**: pure logic, no ctx, no I/O. A plain `fn() -> WeftResult<()>`.
//! - **fake**: the node's full `run` body against a [`FakeRig`]: canned
//!   provider responses, in-memory storage, canned signals. No
//!   credentials, no cost. The TOP tier for trigger and infra nodes:
//!   the live rig only drives a plain `run` body, so a live
//!   declaration on them is refused by the runner.
//! - **live**: the node's body against a [`LiveRig`] whose handle is
//!   the PRODUCTION runtime handle (real connection resolution,
//!   relaying, metering, billing). Needs a grant for the declared
//!   service and may spend money, so runners require an explicit
//!   opt-in before running one.
//!
//! Discovery is the node registry the running binary already has: walk
//! `NodeCatalog::all()`, ask each node for its list. No metadata
//! mirror, no inventory.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::access::{Access, CredentialOwner, OpenedConnection};
use crate::cancellation::CancellationFlag;
use crate::context::{ContextHandle, EndpointMethod, RunContext, LogLevel, ValueBag};
use crate::error::{WeftError, WeftResult};
use crate::frames::LoopFrames;
use crate::node::{InputSpec, Node, NodeMetadata, NodeOutput};
use crate::primitive::{AwaitEnd, SignalSpec};
use crate::run::saved::{Counters, Positions, SavedState};
use crate::storage::fit::{FileDeclarations, Fitted, Outlet, OutputShape};
use crate::weft_type::WeftType;

// ----- The test declaration ------------------------------------------

/// Which rig a test runs against. Serialized (lowercase) in the test
/// binary's `list` output and in run-result payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TestTier {
    Basic,
    Fake,
    Live,
}

impl TestTier {
    /// Stable lowercase tag, matching the serde form.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Basic => "basic",
            Self::Fake => "fake",
            Self::Live => "live",
        }
    }
}

/// The serializable face of one declared test: what `list` prints and
/// what UIs build their buttons from.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeTestInfo {
    pub name: String,
    pub tier: TestTier,
    /// Live only: the services whose connections the test needs, none
    /// to several.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<String>,
    /// Live only: the test's declared parameters, in the same shape as
    /// node inputs, so a runner renders and collects them with the
    /// machinery it already has for inputs (widgets included). Each
    /// spec's `name` is the fixture name the test reads
    /// (`rig.fixture("NAME")`), prefilled locally from
    /// `WEFT_NODE_TEST_<NAME>`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fixtures: Vec<InputSpec>,
}

// ----- The runner's wire shapes ---------------------------------------
//
// One definition serves every consumer of the test binary's stdout
// (the engine runner writes them, the CLI and the dispatcher's process
// harvester read them), so the protocol cannot fork.

/// One node's `list` entry: its declared tests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeTestsListing {
    #[serde(rename = "nodeType")]
    pub node_type: String,
    pub tests: Vec<NodeTestInfo>,
}

/// The `list` subcommand's whole output.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestListing {
    pub nodes: Vec<NodeTestsListing>,
}

/// One finished run's report.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestReport {
    pub node: String,
    pub test: String,
    pub tier: TestTier,
    pub passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Live only: the runs the run's cost is recorded
    /// under (the pinned pre-registered run when one was supplied,
    /// throwaways otherwise).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run_ids: Vec<String>,
}

/// `POST /projects/{id}/node-tests/run`: run one live test on the
/// install, in the package's test image.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunNodeTestRequest {
    pub image_ref: String,
    pub node: String,
    pub test: String,
    /// Present for a live test: the connection (grant) id for each
    /// service it declares, by service (empty for a test that declares
    /// none). Absent for a basic or fake one.
    #[serde(default)]
    pub live_connections: Option<BTreeMap<String, String>>,
    /// Live-test fixture variables (`WEFT_NODE_TEST_*`), handed to the
    /// test with the request.
    #[serde(default)]
    pub fixtures: BTreeMap<String, String>,
}

/// What starting a node-test run answers: the task to wait on.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunNodeTestResponse {
    pub task_id: String,
}

/// What a wait on a started node-test run answers
/// (`GET /projects/{id}/node-tests/runs/{task}`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeTestRunStatus {
    pub status: crate::task::TaskStatus,
    /// The runner's report, present once the task completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<TestReport>,
    /// The task's error, present when the RUN ITSELF failed (a failing
    /// test is a completed task whose report says `passed: false`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The `run-all` subcommand's whole output.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunAllReport {
    pub tests: Vec<TestReport>,
    pub passed: bool,
}

/// The marker the runner prints in front of its JSON report line, so
/// readers find the report by identity instead of by position.
// A position-based protocol ("last non-empty line") broke whenever a
// log line landed after the report: process logs merge stdout and stderr
// into one stream, so a late tracing line from the runner's own
// teardown could shadow a report that was printed correctly.
pub const REPORT_SENTINEL: &str = "WEFT-TEST-REPORT ";

/// The runner's stdout protocol: exactly one JSON document, on the
/// last line starting with [`REPORT_SENTINEL`] (anything else is
/// stdout noise a node body or an interleaved log might have
/// printed). Every reader extracts through here so the protocol has
/// one definition.
pub fn report_line(stdout: &str) -> Option<&str> {
    stdout
        .lines()
        .rev()
        .map(str::trim)
        .find_map(|l| l.strip_prefix(REPORT_SENTINEL))
}

/// The in-flight cap for a `--parallel` flag: absent runs one at a
/// time, bare (`Some(0)`) runs everything at once, a number caps the
/// concurrency. One definition so the runner and every caller that
/// forwards the flag agree.
pub fn concurrency_limit(parallel: Option<usize>, total: usize) -> usize {
    match parallel {
        None => 1,
        Some(0) => total.max(1),
        Some(n) => n,
    }
}

/// The services a live test declares ([`NodeTest::live`]): one name, or
/// a list of them (empty for none).
pub trait LiveServices {
    fn named(self) -> Vec<&'static str>;
}

impl LiveServices for &'static str {
    fn named(self) -> Vec<&'static str> {
        vec![self]
    }
}

impl<const N: usize> LiveServices for [&'static str; N] {
    fn named(self) -> Vec<&'static str> {
        let mut named: Vec<&'static str> = Vec::new();
        for service in self {
            assert!(!named.contains(&service), "a live test declares service '{service}' twice");
            named.push(service);
        }
        named
    }
}

enum TestFn {
    Basic(fn() -> WeftResult<()>),
    Fake(Box<dyn Fn(FakeRig) -> BoxFuture<'static, WeftResult<()>> + Send + Sync>),
    Live(Box<dyn Fn(LiveRig) -> BoxFuture<'static, WeftResult<()>> + Send + Sync>),
}

/// One declared test of one node. Built through the tier constructors
/// ([`Self::basic`] / [`Self::fake`] / [`Self::live`]); the tier and
/// the run function can never disagree because the constructor sets
/// both.
pub struct NodeTest {
    pub name: &'static str,
    pub tier: TestTier,
    /// Live only: the services whose connections this test needs
    /// (none to several). Empty on basic/fake.
    pub services: Vec<&'static str>,
    /// Live only: the declared parameters this test reads through
    /// `rig.fixture`, as node-input specs (see
    /// [`NodeTestInfo::fixtures`]). Declared with [`Self::with_fixture`].
    pub fixtures: Vec<InputSpec>,
    run: TestFn,
}

/// How long one fake-tier test may run before the runner gives up on
/// it and fails it by name. Generous next to any honest fake (they do
/// no real I/O and finish in milliseconds), short next to a person
/// waiting on a suite that has silently stopped.
pub const FAKE_TEST_DEADLINE_SECS: u64 = 30;

impl NodeTest {
    /// A pure-logic test: no ctx, no I/O.
    pub fn basic(name: &'static str, run: fn() -> WeftResult<()>) -> Self {
        Self {
            name,
            tier: TestTier::Basic,
            services: Vec::new(),
            fixtures: Vec::new(),
            run: TestFn::Basic(run),
        }
    }

    /// A fake-tier test: the body receives a fresh [`FakeRig`],
    /// declares canned responses/signals on it, runs the node through
    /// it, and asserts on the outcome + the request log.
    pub fn fake<F, Fut>(name: &'static str, run: F) -> Self
    where
        F: Fn(FakeRig) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = WeftResult<()>> + Send + 'static,
    {
        Self {
            name,
            tier: TestTier::Fake,
            services: Vec::new(),
            fixtures: Vec::new(),
            run: TestFn::Fake(Box::new(move |rig| Box::pin(run(rig)))),
        }
    }

    /// A live-tier test: the body receives a [`LiveRig`] carrying the
    /// production handle and one resolved connection per service of
    /// `services`: one service (`"slack"`), several (`["slack",
    /// "openai"]`), or none (`[]`, for a node that needs no connection
    /// but must run for real). May spend real money; runners gate it
    /// behind an explicit opt-in.
    pub fn live<F, Fut>(name: &'static str, services: impl LiveServices, run: F) -> Self
    where
        F: Fn(LiveRig) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = WeftResult<()>> + Send + 'static,
    {
        Self {
            name,
            tier: TestTier::Live,
            services: services.named(),
            fixtures: Vec::new(),
            run: TestFn::Live(Box::new(move |rig| Box::pin(run(rig)))),
        }
    }

    /// Declare a parameter this live test reads through `rig.fixture`.
    /// One call per fixture the body reads; chain after [`Self::live`].
    /// Loud on any other tier (basic/fake tests read no fixtures, so a
    /// declaration there is an authoring error), and on a duplicate
    /// name.
    pub fn with_fixture(mut self, spec: InputSpec) -> Self {
        assert!(
            self.tier == TestTier::Live,
            "test '{}' is {}-tier; only live tests read fixtures, so only live tests \
             declare them",
            self.name,
            self.tier.as_str()
        );
        assert!(
            !self.fixtures.iter().any(|f| f.name == spec.name),
            "test '{}' declares fixture '{}' twice",
            self.name,
            spec.name
        );
        self.fixtures.push(spec);
        self
    }

    pub fn info(&self) -> NodeTestInfo {
        NodeTestInfo {
            name: self.name.to_string(),
            tier: self.tier,
            services: self.services.iter().map(|service| service.to_string()).collect(),
            fixtures: self.fixtures.clone(),
        }
    }

    /// Run a basic test. Loud error on any other tier: the caller
    /// picked the wrong runner, not the test. A panicking assertion
    /// fails THIS test (an error carrying the panic message), never
    /// the whole runner.
    pub fn run_basic(&self) -> WeftResult<()> {
        match &self.run {
            TestFn::Basic(f) => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
                    Ok(result) => result,
                    Err(payload) => Err(panic_error(self.name, payload)),
                }
            }
            _ => Err(WeftError::Config(format!(
                "test '{}' is {}-tier, not basic",
                self.name,
                self.tier.as_str()
            ))),
        }
    }

    /// Run a fake test against a fresh rig that knows `services`, the
    /// recipes of the services the package's nodes publish, so a node that
    /// publishes is refused what the store would refuse. Panics fail
    /// this one test, and so does hanging: a test that never returns
    /// fails by NAME after [`FAKE_TEST_DEADLINE_SECS`] instead of
    /// stalling the suite.
    ///
    /// The bound is here and not in each test because the shapes that
    /// hang are the rig's own (a cursor parked on a bus nothing closes,
    /// a caller nobody attaches), and without it the runner is killed
    /// from outside with no test named at all, which leaves bisecting
    /// by hand as the only way to find the culprit.
    pub async fn run_fake(&self, services: Arc<PublishedServices>) -> WeftResult<()> {
        self.run_fake_within(services, std::time::Duration::from_secs(FAKE_TEST_DEADLINE_SECS)).await
    }

    /// [`Self::run_fake`] with the bound named, so a test of the bound
    /// itself does not have to wait it out.
    pub async fn run_fake_within(
        &self,
        services: Arc<PublishedServices>,
        deadline: std::time::Duration,
    ) -> WeftResult<()> {
        match &self.run {
            TestFn::Fake(f) => {
                let body = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
                    f(FakeRig::for_package(services)),
                ));
                match tokio::time::timeout(deadline, body).await {
                    Ok(Ok(result)) => result,
                    Ok(Err(payload)) => Err(panic_error(self.name, payload)),
                    Err(_) => Err(WeftError::NodeFailed(format!(
                        "test '{}' did not finish within {}s. Something in \
                         it is waiting for what it never gets: a cursor reading a bus nothing \
                         closes, a caller nobody attaches, a signal nobody answers. Close the bus \
                         (or attach the caller) on every path the test takes",
                        self.name,
                        deadline.as_secs_f64(),
                    ))),
                }
            }
            _ => Err(WeftError::Config(format!(
                "test '{}' is {}-tier, not fake",
                self.name,
                self.tier.as_str()
            ))),
        }
    }

    /// Run a live test against the rig the runner composed (production
    /// handle + resolved grant). Panics fail this one test.
    pub async fn run_live(&self, rig: LiveRig) -> WeftResult<()> {
        match &self.run {
            TestFn::Live(f) => {
                match futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(f(rig)))
                    .await
                {
                    Ok(result) => result,
                    Err(payload) => Err(panic_error(self.name, payload)),
                }
            }
            _ => Err(WeftError::Config(format!(
                "test '{}' is {}-tier, not live",
                self.name,
                self.tier.as_str()
            ))),
        }
    }
}

/// A plain text fixture spec for [`NodeTest::with_fixture`]: `name` is
/// the fixture name the test reads (`rig.fixture(name)`, prefilled
/// from `WEFT_NODE_TEST_<name>` locally), `label`/`description` are
/// what a runner shows when collecting the value.
pub fn fixture_spec(name: &str, label: &str, description: &str) -> InputSpec {
    InputSpec {
        name: name.to_string(),
        input_type: WeftType::Primitive(crate::weft_type::WeftPrimitive::String),
        required: true,
        accepts: None,
        widget: None,
        default: None,
        label: Some(label.to_string()),
        placeholder: None,
        description: Some(description.to_string()),
        requires_scopes: None,
        requires_values: None,
        keeps_blank: false,
    }
}

/// A fixture spec cloned off one of the node's own inputs, renamed to
/// `fixture_name`: the test inherits the input's widget (a
/// remote-select picker, say) so a runner collects the fixture the
/// same way it collects that input. Loud when the manifest declares no
/// such input (an authoring error, caught the moment `tests()` runs).
pub fn fixture_spec_like(
    manifest: &NodeMetadata,
    input_name: &str,
    fixture_name: &str,
) -> InputSpec {
    let input = manifest
        .inputs
        .iter()
        .find(|i| i.name == input_name)
        .unwrap_or_else(|| {
            panic!(
                "node '{}' declares no input '{input_name}' to model fixture \
                 '{fixture_name}' on (declared: {:?})",
                manifest.node_type,
                manifest.inputs.iter().map(|i| i.name.as_str()).collect::<Vec<_>>()
            )
        });
    InputSpec {
        name: fixture_name.to_string(),
        // A fixture always needs a value; the node input's own default
        // is the node's business, not the test's.
        required: true,
        default: None,
        ..input.clone()
    }
}

/// Run a live test's `body`, then ALWAYS run `cleanup`, whatever the
/// body did: returned, `?`-errored, or panicked on an assertion. A live
/// test creates real resources in the connected account, and a bare
/// `?` or a failed `assert!` between the create and the delete would
/// otherwise leak the artifact on every failing run. Wrapping the two
/// halves here makes the leak impossible by construction: the delete is
/// not a statement the body can jump over.
///
/// The body's own outcome wins the report (its `?` error or panic is
/// what the author wants to see); a cleanup that then also fails is
/// appended so a leaked-and-uncleanable artifact is never silent. On a
/// clean body, a cleanup failure is the whole result.
///
/// Use it around the WHOLE create-to-assert span: create inside the
/// body, delete inside `cleanup`, and put assertions in the body so a
/// failed one still triggers cleanup.
pub async fn with_cleanup<T, B, Bf, C, Cf>(body: B, cleanup: C) -> WeftResult<T>
where
    B: FnOnce() -> Bf,
    Bf: std::future::Future<Output = WeftResult<T>>,
    C: FnOnce() -> Cf,
    Cf: std::future::Future<Output = WeftResult<()>>,
{
    let body_result =
        match futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body())).await {
            Ok(r) => r,
            Err(payload) => Err(panic_error("live body", payload)),
        };
    let cleanup_result = cleanup().await;
    match (body_result, cleanup_result) {
        (Err(body_err), Err(cleanup_err)) => Err(WeftError::NodeFailed(format!(
            "{body_err}; AND cleanup then failed, leaving an artifact behind: {cleanup_err}"
        ))),
        (Err(body_err), Ok(())) => Err(body_err),
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(cleanup_err)) => Err(cleanup_err),
    }
}

/// A panicked test body as a test failure, with the assertion's own
/// message.
fn panic_error(test: &str, payload: Box<dyn std::any::Any + Send>) -> WeftError {
    let message = if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "<non-string panic payload>".to_string()
    };
    WeftError::NodeFailed(format!("test '{test}' panicked: {message}"))
}

impl std::fmt::Debug for NodeTest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeTest")
            .field("name", &self.name)
            .field("tier", &self.tier)
            .field("services", &self.services)
            .field("fixtures", &self.fixtures.iter().map(|f| f.name.as_str()).collect::<Vec<_>>())
            .finish()
    }
}

// ----- The rig outcome ------------------------------------------------

/// What one node run through a rig produced: the body's result plus
/// every emitted output, merged across `pulse_downstream` calls (each
/// port appears at most once; the rigs enforce the production
/// one-emission-per-port rule).
pub struct RigOutcome {
    /// The node body's own result. Tests that expect success `?` it
    /// via [`Self::ok`]; tests that expect a refusal match it.
    pub result: WeftResult<()>,
    /// Emitted output values by port.
    pub outputs: serde_json::Map<String, Value>,
    /// Ports the body closed explicitly (`ctx.close_port`).
    pub closed_ports: Vec<String>,
    /// The declared infrastructure, on a `run_provision_infra`
    /// outcome. `None` on the ctx-driven verbs (run / setup_trigger).
    pub infra_spec: Option<crate::infra::InfraSpec>,
    /// The run id the body's ctx carried (`ctx.run_id`): minted fresh for
    /// each run, and kept for a body run again after it saved or crashed
    /// (`FakeRig::crash_at_next_save`), which is the same firing of the
    /// same run; `None` when no body ran with a ctx (`run_provision_infra`,
    /// or inputs refused before the body).
    pub run_id: Option<crate::RunId>,
}

impl RigOutcome {
    /// The outcome with its result unwrapped: `outcome.ok()?` is the
    /// standard first line of a happy-path test, erroring with the
    /// body's own failure when the run did not succeed.
    pub fn ok(self) -> WeftResult<Self> {
        match self.result {
            Ok(()) => Ok(Self { result: Ok(()), ..self }),
            Err(e) => Err(e),
        }
    }

    /// Whether the run paused in the body ([`FakeRig::signal_paused`]): a
    /// next `rig.run` of the node carries the firing on.
    pub fn paused(&self) -> bool {
        matches!(self.result, Err(WeftError::Suspended { .. }))
    }

    /// The message the body refused with: the mirror of [`Self::ok`],
    /// for a test whose whole point is that the node says no. A run
    /// that SUCCEEDED here is the failure, and says so.
    pub fn failure(self) -> WeftResult<String> {
        match self.result {
            Err(e) => Ok(e.to_string()),
            Ok(()) => Err(WeftError::NodeFailed(format!(
                "the node was expected to refuse, but it succeeded and emitted {:?}",
                self.outputs.keys().collect::<Vec<_>>()
            ))),
        }
    }

    /// The value emitted on `port`, loud when the body never emitted it.
    pub fn output(&self, port: &str) -> WeftResult<&Value> {
        self.outputs.get(port).ok_or_else(|| {
            WeftError::NodeFailed(format!(
                "the node emitted nothing on port '{port}' (emitted: {:?})",
                self.outputs.keys().collect::<Vec<_>>()
            ))
        })
    }

    /// The declared infrastructure, loud when this outcome did not
    /// come from a `run_provision_infra` call.
    pub fn infra_spec(&self) -> WeftResult<&crate::infra::InfraSpec> {
        self.infra_spec.as_ref().ok_or_else(|| {
            WeftError::NodeFailed(
                "this outcome carries no infra spec (only run_provision_infra produces one)"
                    .to_string(),
            )
        })
    }
}

// ----- The fake rig ---------------------------------------------------

/// One request the node sent through the rig's HTTP surface: a
/// connection client, `ctx.http()`, a connection-less
/// `ctx.client(None)`, or the rig's own URL fetches (put_from_url).
#[derive(Debug, Clone)]
pub struct SentRequest {
    /// Uppercase method (`"POST"`).
    pub method: String,
    /// The full address the request went to, query included
    /// (`"https://slack.com/api/chat.postMessage?limit=5"`), after the
    /// connection's own steps aimed it: what tells apart a node calling
    /// the right path on the wrong host.
    pub url: String,
    /// URL path (`"/api/chat.postMessage"`), no query.
    pub path: String,
    /// Raw query string, if any.
    pub query: Option<String>,
    /// The request body as text (lossily decoded), if the request
    /// carried one, buffered or streamed: a streamed body is read whole.
    pub body_text: Option<String>,
    /// The body parsed as JSON, when it parses.
    pub body: Option<Value>,
    /// True when the body was streamed (an upload from storage) rather
    /// than buffered; `body_text` holds it either way.
    pub body_streamed: bool,
    /// The request's headers, names lowercased (`("content-type",
    /// "application/json")`). Non-UTF-8 values are lossily decoded.
    pub headers: Vec<(String, String)>,
}

impl SentRequest {
    /// The first value of a header, by case-insensitive name.
    pub fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers.iter().find(|(k, _)| *k == name).map(|(_, v)| v.as_str())
    }
}

/// What a declared question is answered with, call after call: the one
/// answer model behind a canned route ([`FakeRig::respond_to`],
/// [`FakeRig::respond_in_order`]) and an endpoint's answers
/// ([`FakeRig::answer_endpoint`]).
#[derive(Clone)]
enum Answers<T> {
    /// The same answer to every call.
    Every(T),
    /// One answer per call, in the order declared; a call past the last
    /// has none, and fails.
    InOrder(VecDeque<T>),
}

impl<T: Clone> Answers<T> {
    /// The answer to the next call, if one is left.
    fn next(&mut self) -> Option<T> {
        match self {
            Self::Every(answer) => Some(answer.clone()),
            Self::InOrder(left) => left.pop_front(),
        }
    }
}

/// What a request's body must hold for a route to answer it
/// ([`Route::when_body`], [`Route::when_body_text`]).
#[derive(Clone, Debug, PartialEq)]
enum BodyCondition {
    /// The body is JSON holding every field of this, at any depth
    /// written (an object is matched field by field, anything else by
    /// equality).
    Json(Value),
    /// The body, as text, contains this.
    Text(String),
}

impl BodyCondition {
    fn holds(&self, body_text: Option<&str>, body: Option<&Value>) -> bool {
        match self {
            Self::Json(wanted) => body.is_some_and(|body| json_holds(body, wanted)),
            Self::Text(wanted) => body_text.is_some_and(|text| text.contains(wanted.as_str())),
        }
    }
}

/// Whether `body` holds everything `wanted` writes: objects field by
/// field (extra fields in `body` are fine), anything else by equality.
fn json_holds(body: &Value, wanted: &Value) -> bool {
    match (body, wanted) {
        (Value::Object(body), Value::Object(wanted)) => {
            wanted.iter().all(|(key, wanted)| body.get(key).is_some_and(|held| json_holds(held, wanted)))
        }
        _ => body == wanted,
    }
}

/// Which requests a canned answer is for: a method, an address, and
/// optionally what the body holds.
///
/// The address is a path (`"/v1/items"`, answering that path on ANY
/// host) or a full address (`"https://api.example.com/v1/items"`,
/// answering only that host), each with or without a query. A full
/// address wins over a path when both match.
#[derive(Clone, Debug)]
pub struct Route {
    method: String,
    address: String,
    when: Option<BodyCondition>,
}

impl Route {
    pub fn new(method: &str, address: &str) -> Self {
        Self { method: method.to_string(), address: address.to_string(), when: None }
    }

    /// Answer only a request whose JSON body holds every field of
    /// `fields` (`json!({ "model": "small" })` matches a body with that
    /// model and anything else beside it). Several routes on one address
    /// may each carry their own condition; one without a condition
    /// answers whatever the others did not.
    pub fn when_body(mut self, fields: Value) -> Self {
        self.when = Some(BodyCondition::Json(fields));
        self
    }

    /// Answer only a request whose body, read as text, contains `text`:
    /// for a form, XML, or any body that is not JSON.
    pub fn when_body_text(mut self, text: &str) -> Self {
        self.when = Some(BodyCondition::Text(text.to_string()));
        self
    }

    fn describe(&self) -> String {
        match &self.when {
            None => format!("{} {}", self.method, self.address),
            Some(BodyCondition::Json(fields)) => format!("{} {} with a body holding {fields}", self.method, self.address),
            Some(BodyCondition::Text(text)) => format!("{} {} with a body containing \"{text}\"", self.method, self.address),
        }
    }
}

/// What a canned route answers one call with ([`FakeRig::respond_to`],
/// [`FakeRig::respond_in_order`]).
#[derive(Clone)]
pub struct Answer(CannedRoute);

impl Answer {
    /// A 200 with `body` as JSON.
    pub fn json(body: Value) -> Self {
        Self::status(200, body)
    }

    /// `body` as JSON under `status`.
    pub fn status(status: u16, body: Value) -> Self {
        Self::raw(status, "application/json", serde_json::to_vec(&body).expect("canned JSON serializes"))
    }

    /// Raw bytes under an explicit content type.
    pub fn raw(status: u16, content_type: &str, body: impl Into<bytes::Bytes>) -> Self {
        assert!(
            !(300..=399).contains(&status),
            "a redirect is declared with Answer::redirect(status, location), which the rig follows \
             the way the real client does"
        );
        Self(CannedRoute::Respond(CannedResponse {
            status,
            content_type: content_type.to_string(),
            headers: Vec::new(),
            body: body.into(),
        }))
    }

    /// This answer with one more response header.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        check_canned_header(name, value, "an Answer");
        match &mut self.0 {
            CannedRoute::Respond(response) => response.headers.push((name.to_string(), value.to_string())),
            CannedRoute::FailConnection => panic!("a failed connection answers nothing, so it carries no header"),
        }
        self
    }

    /// A redirect to `location` (a full address, or a path on the same
    /// host), under `status` (301, 302, 303, 307 or 308). The rig follows
    /// it as the real client does: the next request goes to `location`
    /// and needs its own route; a 301 or 302 turns a POST, and a 303
    /// anything but a HEAD, into a GET without its body; a hop to another
    /// host, port or scheme loses `Authorization` and `Cookie`; and every
    /// hop's address is held to the same private-address check as the
    /// first.
    pub fn redirect(status: u16, location: &str) -> Self {
        assert!(
            matches!(status, 301 | 302 | 303 | 307 | 308),
            "{status} is not a redirect the client follows (301, 302, 303, 307, 308)"
        );
        check_canned_header("location", location, "Answer::redirect");
        Self(CannedRoute::Respond(CannedResponse {
            status,
            content_type: "text/plain".to_string(),
            headers: vec![("location".to_string(), location.to_string())],
            body: bytes::Bytes::new(),
        }))
    }

    /// The call fails before any response, as against a server that is
    /// down ([`FakeRig::fail_connection`]).
    pub fn connection_failure() -> Self {
        Self(CannedRoute::FailConnection)
    }
}

/// A canned response header, checked where it is declared: left to the
/// response builder, a bad name surfaces only when a request hits the
/// route, as the node's own HTTP error, and a route no request hits
/// never reports it at all.
fn check_canned_header(name: &str, value: &str, on: &str) {
    assert!(
        !name.eq_ignore_ascii_case("content-type"),
        "the content type is the `content_type` argument; declaring it again as a \
         header would give the response two"
    );
    assert!(
        http::header::HeaderName::from_bytes(name.as_bytes()).is_ok(),
        "'{name}' is not a valid header name (declared on {on})"
    );
    // `from_bytes`, as the response builder and the real client read
    // one: a provider may send a latin-1 value, and a rig that refused
    // it would refuse what production serves.
    assert!(
        http::header::HeaderValue::from_bytes(value.as_bytes()).is_ok(),
        "the value of header '{name}' is not a valid header value (declared on {on})"
    );
}

/// One declaration on a [`RouteKey`]: the body it is for, and its
/// answers.
struct DeclaredRoute {
    when: Option<BodyCondition>,
    answers: Answers<CannedRoute>,
}

/// What one canned route does when a request hits it.
#[derive(Clone)]
enum CannedRoute {
    /// Answer with this response.
    Respond(CannedResponse),
    /// Fail the call before any response, the way an unreachable server
    /// does ([`FakeRig::fail_connection`]).
    FailConnection,
}

#[derive(Clone)]
struct CannedResponse {
    status: u16,
    content_type: String,
    /// Response headers beyond the content type, as declared (a
    /// provider that answers with the created id in a header, an
    /// ETag, a `Location`).
    headers: Vec<(String, String)>,
    body: bytes::Bytes,
}

/// One canned route's CANONICAL key: method, the host it is for when
/// it was declared with a full address (`None` = any host), path, and
/// the declared query as a decoded, order-normalized parameter MULTISET
/// (`None` = declared bare). Canonical at declaration time so the duplicate
/// guard and the matcher agree by construction: two declarations that
/// differ only in parameter order (or encoding) are the same route,
/// and repeated parameters stay distinct instead of collapsing.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct RouteKey {
    method: String,
    /// `scheme://host[:port]` as a URL's origin writes it.
    origin: Option<String>,
    path: String,
    query: Option<Vec<(Vec<u8>, Vec<u8>)>>,
}

impl RouteKey {
    fn declared(method: &str, address: &str) -> Self {
        let method = method.to_ascii_uppercase();
        if address.starts_with("http://") || address.starts_with("https://") {
            let url = reqwest::Url::parse(address)
                .unwrap_or_else(|e| panic!("'{address}' is not an address a route can be declared on: {e}"));
            return Self {
                method,
                origin: Some(url.origin().ascii_serialization()),
                path: url.path().to_string(),
                query: url.query().map(query_params),
            };
        }
        assert!(
            address.starts_with('/'),
            "a route is declared on a path (\"/v1/items\") or a full address \
             (\"https://api.example.com/v1/items\"), not '{address}'"
        );
        let (path, query) = match address.split_once('?') {
            Some((p, q)) => (p.to_string(), Some(query_params(q))),
            None => (address.to_string(), None),
        };
        Self { method, origin: None, path, query }
    }
}

/// A query string as its decoded, sorted parameter multiset. `+` and
/// percent-escapes decode first (via `percent_encoding`, the decoder
/// under the URL stack's form parsing; its lossy-UTF-8 pair iterator
/// would merge distinct binary tokens, so components decode here one
/// by one) so `q=a%20b` and `q=a+b` are one parameter; repeats are
/// kept (sorted), so `id=1&id=2` never collapses onto `id=2`.
/// Components stay BYTES end to end: an opaque binary token (`%FF%FE`
/// vs `%FE%FF`) compares byte-exact, so two genuinely different
/// queries can never merge; text rendering happens only in error
/// messages (see [`render_query`]).
fn query_params(query: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    fn decode(s: &str) -> Vec<u8> {
        percent_encoding::percent_decode(s.replace('+', " ").as_bytes()).collect()
    }
    let mut params: Vec<(Vec<u8>, Vec<u8>)> = query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| match p.split_once('=') {
            Some((k, v)) => (decode(k), decode(v)),
            None => (decode(p), Vec::new()),
        })
        .collect();
    params.sort();
    params
}

/// Display-only rendering of a canonical parameter multiset for error
/// messages (lossy is fine here; matching never goes through this).
fn render_query(params: &[(Vec<u8>, Vec<u8>)]) -> String {
    params
        .iter()
        .map(|(k, v)| {
            format!("{}={}", String::from_utf8_lossy(k), String::from_utf8_lossy(v))
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// One stored file in the fake's in-memory storage.
struct StoredEntry {
    /// The wall it was stored inside, resolved (a `Instance { of: None }`
    /// names the run's instance): what `storage_list` filters on.
    scope: crate::storage::StorageScope,
    meta: crate::storage::StoredFileMeta,
    bytes: bytes::Bytes,
}

/// A file a page uploaded through a slot ([`FakeRig::uploaded`]), and,
/// once a run received it, that run and the key the file was stored
/// under.
struct UploadedEntry {
    scope: crate::storage::StorageScope,
    filename: String,
    mime_type: String,
    bytes: bytes::Bytes,
    received: Option<(crate::RunId, String)>,
}

impl FakeState {
    /// `scope` with the run's own instance named: a `Instance { of: None }`
    /// in a run for no instance fails as it does in a real run.
    fn resolve_scope(&self, scope: &crate::storage::StorageScope) -> WeftResult<crate::storage::StorageScope> {
        match scope {
            crate::storage::StorageScope::Instance { of: None } => {
                let instance = self.instance.lock().unwrap().clone().ok_or_else(|| {
                    WeftError::NodeFailed(
                        "instance storage in a run for no instance: name the instance, or give the run one with rig.instance(..)".into(),
                    )
                })?;
                Ok(crate::storage::StorageScope::instance_of(instance))
            }
            other => Ok(other.clone()),
        }
    }

    /// The stored-file value an identified put in `scope` (resolved)
    /// already minted, if any.
    fn identified(&self, scope: &crate::storage::StorageScope, identity: &str) -> Option<Value> {
        let identities = self.identities.lock().unwrap();
        let (_, key) = identities.iter().find(|((s, i), _)| s == scope && i == identity)?;
        let storage = self.storage.lock().unwrap();
        let entry = storage.get(key).expect("an identified key is stored");
        Some(crate::storage::StoredFile::from(&entry.meta).to_value())
    }

    /// Every file stored in `scope`, sorted by key: what a list answers.
    fn files_in(&self, scope: &crate::storage::StorageScope) -> WeftResult<Vec<crate::storage::StoredFileMeta>> {
        let scope = self.resolve_scope(scope)?;
        let mut metas: Vec<_> = self
            .storage
            .lock()
            .unwrap()
            .values()
            .filter(|e| e.scope == scope)
            .map(|e| e.meta.clone())
            .collect();
        metas.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(metas)
    }

    /// Store `bytes` as a new file in `scope` (already resolved), with no
    /// lifetime of its own.
    fn insert_file(
        &self,
        scope: crate::storage::StorageScope,
        filename: &str,
        mime_type: &str,
        bytes: bytes::Bytes,
    ) -> crate::storage::StoredFile {
        let key = self.mint_storage_key(&scope, filename);
        let meta = crate::storage::StoredFileMeta {
            key: key.clone(),
            mime_type: mime_type.to_string(),
            size_bytes: bytes.len() as u64,
            filename: filename.to_string(),
            expires_at_unix: None,
            keep_ttl_secs: None,
            created_at_unix: 0,
            version: crate::storage::FIRST_FILE_VERSION,
        };
        let stored = crate::storage::StoredFile::from(&meta);
        self.storage.lock().unwrap().insert(key, StoredEntry { scope, meta, bytes });
        stored
    }

    /// A fresh key inside `scope` (already resolved).
    fn mint_storage_key(&self, scope: &crate::storage::StorageScope, filename: &str) -> String {
        let wall = match scope {
            crate::storage::StorageScope::Run => "run".to_string(),
            crate::storage::StorageScope::Project => "project".to_string(),
            crate::storage::StorageScope::Shared { name } => format!("shared/{name}"),
            crate::storage::StorageScope::Asset => "asset".to_string(),
            crate::storage::StorageScope::Instance { of } => {
                format!("instance/{}", of.as_ref().expect("a resolved instance scope names its instance"))
            }
        };
        format!("node-test/{wall}/{}-{filename}", self.next_storage_key.fetch_add(1, Ordering::SeqCst))
    }
}

/// The recipes of the services a node package's nodes publish or take
/// a connection to, by service name, as the build resolves them: against the WHOLE catalog,
/// the way the compiler stamps a publishing node's definition
/// ([`crate::access::spec::published_recipe`]), baked into the node-test
/// binary by its emitter. A publish in a test is held to the recipe
/// found here, the way a real one is held to the recipe its definition
/// carries, so a package publishing a service another package declares
/// tests the same as one declaring its own. A connection a test opens is
/// sent through the recipe found here too (its `auth` steps), so a
/// request reaches the canned routes as a real one reaches the provider.
#[derive(Debug, Clone, Default)]
pub struct PublishedServices(BTreeMap<String, crate::access::spec::AccessSpec>);

impl PublishedServices {
    /// These recipes, by their service. Handed two of one service, the
    /// last wins; the emitter resolves one per service.
    pub fn new(specs: impl IntoIterator<Item = crate::access::spec::AccessSpec>) -> Self {
        Self(specs.into_iter().map(|spec| (spec.service.clone(), spec)).collect())
    }

    /// The recipes the emitter baked, as the JSON of a `Vec<AccessSpec>`.
    pub fn from_json(json: &str) -> Result<Self, String> {
        let specs: Vec<crate::access::spec::AccessSpec> = serde_json::from_str(json)
            .map_err(|e| format!("the published services baked into this test binary do not read: {e}"))?;
        Ok(Self::new(specs))
    }

    /// The recipe a node publishing `service` carries, if the build
    /// resolved one.
    pub fn get(&self, service: &str) -> Option<&crate::access::spec::AccessSpec> {
        self.0.get(service)
    }
}

/// Shared state behind the fake rig and its handle. Dumb by rule:
/// plain maps, append-only logs, zero provider logic.
/// What a renewal of a fake connection hands, or why its provider refuses it.
type Renewal = Result<BTreeMap<String, String>, String>;

struct FakeState {
    /// Canned provider responses keyed by their canonical
    /// [`RouteKey`]. `respond` declares them; the connection client's
    /// answering middleware matches an exact query parameter set
    /// first, then the bare path.
    routes: Mutex<HashMap<RouteKey, Vec<DeclaredRoute>>>,
    /// The private addresses a run on this rig may call: the rig's own
    /// list, standing for the program's `[network] private_hosts`
    /// ([`FakeRig::allow_private_host`]), plus every address the test
    /// declared an endpoint at. Everything else private is refused as a
    /// worker refuses it.
    private_hosts: Arc<crate::outside::PrivateHosts>,
    /// Every request sent through the rig's HTTP surface, in order.
    requests: Mutex<Vec<SentRequest>>,
    /// Canned wait endings (an answer, a wait given up or skipped, or a
    /// pause there), popped in order.
    signals: Mutex<VecDeque<CannedWait>>,
    /// The wake payload for the NEXT `run` (a firing trigger's
    /// `ctx.wake`). Taken (consumed) when a run starts.
    wake: Mutex<Option<Value>>,
    /// Which instance every run on this rig is for (`ctx.instance()`), set
    /// with `rig.instance(..)`. `None`: a run for no instance in particular.
    instance: Mutex<Option<crate::instance::InstanceId>>,
    /// The live caller the run is attached to (`attach_caller`), what
    /// `ctx.caller()` and its protocol-typed forms answer. `None` = a
    /// run with nobody on the line, which is what every node not behind
    /// a Route or Socket sees.
    caller: Mutex<Option<Arc<dyn crate::caller::CallerConnection>>>,
    /// Every `register_signal` call: (spec, port snapshot).
    registered_signals: Mutex<Vec<(SignalSpec, Value)>>,
    /// Every signal the node waited on (`state.wait`), in order. What a
    /// node waits ON is as much of its behaviour as what it emits (a
    /// form is the thing a person reads), so a test can look at it.
    awaited_signals: Mutex<Vec<SignalSpec>>,
    /// Stored values the fake's opened connections answer
    /// (`conn.value(name)`), keyed by service then value name.
    connection_values: Mutex<BTreeMap<String, BTreeMap<String, String>>>,
    /// The way to sign in each service's connection was made with
    /// (`conn.way()`), keyed by service; a service with none was signed
    /// in another way.
    connection_ways: Mutex<BTreeMap<String, String>>,
    /// The services whose connection a visitor made
    /// ([`FakeRig::visitor_connection`]).
    visitor_connections: Mutex<std::collections::BTreeSet<String>>,
    /// What a renewal of each service's connection hands (`ctx.renew`),
    /// or why the service refuses it, keyed by service
    /// ([`FakeRig::connection_renewal`]).
    connection_renewals: Mutex<BTreeMap<String, Renewal>>,
    /// How many renewals reached each service's provider.
    connection_renewed: Mutex<BTreeMap<String, usize>>,
    /// Services this run published a connection for, each with the
    /// identity the publish resolved, so `published_access` answers
    /// "already published" exactly when the node did publish (None on
    /// the first run), carrying the identity a real one carries.
    published: Mutex<BTreeMap<String, Option<String>>>,
    /// The recipes of the services the package's nodes publish, which
    /// a publish is held to the way the store holds a real one.
    services: Arc<PublishedServices>,
    /// Declared granted permissions by service. A service with no
    /// declaration skips the required-permissions check entirely (a
    /// real granted set can also be unknowable); a declared set is
    /// checked against the access's required permissions.
    connection_permissions: Mutex<BTreeMap<String, Vec<String>>>,
    /// Declared output types: what a program declares on a narrowable
    /// output (or an added one) in a real graph.
    output_types: Mutex<HashMap<String, WeftType>>,
    /// Output ports the case wires downstream (`FakeRig::wire_output`),
    /// what the compiled graph supplies in production.
    wired_outputs: Mutex<HashSet<String>>,
    /// Output ports the case says nothing reads (`FakeRig::unread_output`).
    unread_outputs: Mutex<HashSet<String>>,
    /// What the rig's runs share (`ctx.shared`), the way a worker's runs
    /// do: one rig is one worker, and nothing goes idle while it lives.
    shared: Arc<crate::shared::Shared>,
    /// Declared custom input ports, what the compiler merges onto a
    /// node with `canAddInputPorts` from the source's inline list.
    /// Custom input ports in the order the case declared them, which
    /// is the order the rig delivers them in (a compiled node's created
    /// ports come in written order; this stands in for it).
    input_types: Mutex<Vec<(String, WeftType)>>,
    /// Live buses opened during a run, keyed by their serialized
    /// marker, so the marker resolves back (in the node and in the
    /// test's post-run read).
    buses: Mutex<HashMap<String, crate::bus::BusHandle>>,
    /// The bus each node body created on each output port, by its body's
    /// key and the port: a run of that body again creating its bus there
    /// gets the same bus, as production keys it by firing and port.
    created_buses: Mutex<HashMap<(String, String), String>>,
    /// In-memory storage, keyed by minted key. A key carries its scope
    /// (`node-test/<scope>/..`) and the entry its resolved scope, so a
    /// list sees only its own wall.
    storage: Mutex<HashMap<String, StoredEntry>>,
    /// `(resolved scope, identity)` of every identified put, to the key
    /// it minted: a second put of the same identity in the same scope
    /// answers that key and stores nothing, like the real service.
    identities: Mutex<Vec<((crate::storage::StorageScope, String), String)>>,
    /// Whether the open internet opens the links the fake hands out
    /// (`FakeRig::public_links`); off, as on a local install with no
    /// tunnel, so a node shows what it does without one.
    public_links: std::sync::atomic::AtomicBool,
    /// Every upload slot the node asked for, in order.
    slots: Mutex<Vec<crate::storage::slot::UploadSlotRequest>>,
    /// The files pages uploaded, by slot ([`FakeRig::uploaded`]).
    uploads: Mutex<HashMap<String, UploadedEntry>>,
    /// Every change a run made to a stored file (`ctx.storage().edit` /
    /// `replace`), in order: what production journals for the inspector.
    file_edits: Mutex<Vec<crate::storage::FileEdit>>,
    /// Mint for storage keys.
    next_storage_key: AtomicU64,
    /// Every `ctx.log` line, in order.
    logs: Mutex<Vec<(LogLevel, String)>>,
    /// Every tag the node put on its run, in call order, one
    /// entry per `ctx.tag_run` call.
    run_tags: Mutex<Vec<Vec<String>>>,
    /// Every call the node owes when it ends (`ctx.after_node`), in the
    /// order it first registered each, with the connection it goes
    /// through. The fake sends none; a test reads them to see the node
    /// registered its clean-up.
    owed_calls: Mutex<Vec<(crate::signal::CancelCall, Option<crate::primitive::AccessRef>)>>,
    /// Every `ctx.stop_tagged` the node asked for, in order. The fake
    /// stops nothing (there are no sibling runs here); it records the
    /// ask so a test can assert the node steered the right tag the
    /// right way.
    stops: Mutex<Vec<(String, crate::tag::StopSelf)>>,
    /// Every program call the node made (`ctx.infra(..)`,
    /// `ctx.trigger(..)`, `ctx.connections()`, ...), in order.
    program_calls: Mutex<Vec<(crate::program::ProgramCall, crate::tag::StopSelf)>>,
    /// Answers declared for program calls, by the call's journal name
    /// (`weft.infra.status`), each used once, in order.
    program_answers: Mutex<HashMap<String, VecDeque<Value>>>,
    /// Every instance token the node minted: the instance and its life.
    minted_tokens: Mutex<Vec<MintedToken>>,
    /// The run's secrets by id: the ones the node made (`ctx.secret`) and
    /// the ones a test handed it (`FakeRig::secret`), what `ctx.reveal`
    /// reads.
    secrets: Mutex<BTreeMap<crate::secret::SecretId, Value>>,
    /// The infra endpoints the node can reach, by (place, endpoint
    /// name): its own (at `NODE_UNDER_TEST_ID`, declared by
    /// `declare_endpoint`) and the ones other infra nodes shared with it
    /// (declared by `declare_infra`). An undeclared one fails the way an
    /// unprovisioned one does in a real run.
    endpoints: Mutex<BTreeMap<EndpointKey, String>>,
    /// The outside address of a declared endpoint of the node's own.
    /// Declared by `declare_public_url`; absent reads as an endpoint
    /// that is not public.
    public_urls: Mutex<BTreeMap<EndpointKey, String>>,
    /// Canned answers, keyed by WHICH endpoint was called as well as
    /// the method and path, and popped in order.
    ///
    /// A queue rather than one standing answer, because the
    /// interesting nodes ask the same question twice and act on the
    /// answer CHANGING (a service that says no and then yes). Keyed by
    /// the endpoint because a node with two of them calling the wrong
    /// one is a real bug, and a fake that answered either identically
    /// would pass it.
    endpoint_answers: Mutex<BTreeMap<(EndpointKey, EndpointMethod, String), Answers<CannedAnswer>>>,
    /// Every endpoint call the node made, in order.
    endpoint_calls: Mutex<Vec<EndpointCall>>,
    /// Per node body, the state it last saved (`ctx.keep`), keyed the way
    /// production keys a firing (a node's run and its trigger setup are
    /// two firings there, and two node types never share one). It lives on
    /// the RIG, not on one run's handle, so a second `rig.run(..)` of the
    /// same node on the same rig picks the firing up as production does
    /// after a pause ([`FakeRig::signal_paused`]) or a crash: the body gets
    /// its saved state back, its counters start where they were saved, its
    /// bus cursors where they stood, and a stream input skips what it took.
    /// That is what lets a test prove a node's exactly-once step: a post
    /// that must not go out twice.
    kept: Mutex<BTreeMap<String, KeptBody>>,
    cancellation: Arc<CancellationFlag>,
    /// [`FakeRig::stop_after_calls`]: the number of outbound calls
    /// (HTTP requests and endpoint calls together) after which the
    /// rig presses stop. `None` until a test asks.
    stop_after_calls: Mutex<Option<usize>>,
    /// [`FakeRig::crash_at_next_save`]: the next save any body makes is
    /// lost, the body ending there as on a worker that died.
    crash_at_save: std::sync::atomic::AtomicBool,
    /// [`FakeRig::with_retry`]: bodies run as tries another could follow.
    retried: std::sync::atomic::AtomicBool,
    /// What the last body run that way did ([`FakeRig::would_repeat`]).
    effects: Mutex<Option<Arc<crate::retry::Effects>>>,
}

/// What one node body keeps across `rig.run`s ([`FakeState::kept`]):
/// the state it last saved, with the line its run paused at
/// ([`FakeRig::signal_paused`]), which its next run comes back to, and
/// the run it is part of.
#[derive(Default, Clone)]
struct KeptBody {
    saved: Option<SavedState>,
    /// The run the body's firing belongs to, once it saved or the rig
    /// crashed it ([`FakeRig::crash_at_next_save`]): its next `rig.run`
    /// is that firing run again, in the same run (`ctx.run_id`,
    /// `ctx.firing_key()`). `None` until then, and the body's first run
    /// is a new run, as every `rig.run` of a body that never saved is.
    run_id: Option<crate::RunId>,
}

/// How the node's next wait ends on the rig ([`FakeRig::signal`] and its
/// siblings).
enum CannedWait {
    Ends(AwaitEnd),
    /// The run pauses there, as production pauses it when every node
    /// waits ([`FakeRig::signal_paused`]).
    Pauses,
}

/// An infra endpoint in the fake: the infra node's place, and the
/// endpoint's name.
type EndpointKey = (String, String);

/// The fake's key for an endpoint of the node's OWN infra.
fn own_endpoint(name: &str) -> EndpointKey {
    (NODE_UNDER_TEST_ID.to_string(), name.to_string())
}

/// One call a node made to an infra endpoint, as the fake recorded it.
#[derive(Debug, Clone, PartialEq)]
pub struct EndpointCall {
    /// The infra node the call went to: `NODE_UNDER_TEST_ID` for the
    /// node's own, else the place given to `declare_infra`.
    pub place: String,
    /// The endpoint the call went to, by the name the node resolved.
    pub endpoint: String,
    pub method: EndpointMethod,
    pub path: String,
    pub body: Option<Value>,
}

/// What the fake answers one endpoint call with: a body, or the
/// refusal a real service gives. Both are declarable, because a node
/// that only ever sees success is a node whose failure handling is
/// untested, and a real service answers 503 while it is still coming
/// up.
#[derive(Debug, Clone)]
enum CannedAnswer {
    Body(Value),
    Refusal { status: u16, body: String },
}

impl FakeState {
    /// The canned-answer client every fake-run HTTP surface hands out
    /// (connections, `ctx.http()`): the process-wide base client (the
    /// middleware short-circuits before any socket opens, but the
    /// shared pool keeps the one-base-client rule intact) wrapped in
    /// the answering middleware.
    fn canned_client(self: &Arc<Self>) -> reqwest_middleware::ClientWithMiddleware {
        self.answering(None, self.private_hosts.clone())
    }

    /// The base client, signed in by `auth`, over the canned answers, which
    /// follow the redirects themselves when no sign-in does. They are its
    /// last layer, so what a try does is watched right before them.
    fn answering(
        self: &Arc<Self>,
        auth: Option<crate::access::client::AuthMiddleware>,
        hosts: Arc<crate::outside::PrivateHosts>,
    ) -> reqwest_middleware::ClientWithMiddleware {
        let follows = auth.is_none();
        let base = reqwest_middleware::ClientBuilder::new(crate::access::client::base_client().clone());
        let base = match auth {
            Some(auth) => base.with(auth).build(),
            None => base.build(),
        };
        let watched = match self.effects.lock().unwrap().clone() {
            Some(effects) => crate::retry::watch(base, effects, None),
            None => base,
        };
        reqwest_middleware::ClientBuilder::from_client(watched).with(CannedAnswerMiddleware { state: self.clone(), hosts, follows }).build()
    }

    /// Who typed the values of `service`'s connection.
    fn typed_by(&self, service: &str) -> crate::access::client::TypedBy {
        match self.visitor_connections.lock().unwrap().contains(service) {
            true => crate::access::client::TypedBy::AVisitor,
            false => crate::access::client::TypedBy::WhoRunsTheProgram,
        }
    }

    /// The client a connection to `service` hands a node: the canned
    /// answers behind the recipe's own steps (`service.auth`: its
    /// headers, query parameters, `path_prefix`, `base_url`, signing),
    /// resolved against the connection's values, so a request reaches
    /// the canned routes aimed and dressed as a real one reaches the
    /// provider. A value the steps name that the test did not declare
    /// stands in as `fake-<name>` (`https://fake-<name>.test` where it is
    /// the whole base address), which a test sees in what was sent. A
    /// service whose recipe the build did not bake (a rig made with
    /// `FakeRig::new`) gets the canned answers bare.
    fn connection_client(
        self: &Arc<Self>,
        service: &str,
        values: &BTreeMap<String, String>,
    ) -> WeftResult<reqwest_middleware::ClientWithMiddleware> {
        let Some(spec) = self.services.get(service) else { return Ok(self.canned_client()) };
        let mut values = values.clone();
        for step in &spec.auth {
            let names = crate::access::spec::worker_value_names_of(std::slice::from_ref(step)).map_err(WeftError::Config)?;
            for name in names {
                if values.contains_key(&name) {
                    continue;
                }
                let whole_base = matches!(
                    step,
                    crate::access::spec::AuthStep::BaseUrl { value } if value.0.starts_with(&format!("{{{name}}}"))
                );
                let stand_in = if whole_base {
                    format!("https://fake-{}.test", name.to_ascii_lowercase())
                } else {
                    format!("fake-{name}")
                };
                values.insert(name, stand_in);
            }
        }
        let steps = crate::access::client::resolve_steps(&spec.auth, &values)
            .map_err(|e| WeftError::Config(format!("the '{service}' connection's steps do not resolve: {e}")))?;
        // The address a connection's owner typed is reachable by that
        // connection without the program listing it, as on a worker,
        // and by nothing else. The sign-in layer follows the redirects,
        // as on a worker, so the canned answers under it follow none.
        let hosts = crate::access::client::connection_hosts(&self.private_hosts, &steps, self.typed_by(service));
        Ok(self.answering(Some(crate::access::client::AuthMiddleware::new(steps)), hosts))
    }

    /// A publish of `service`'s connection, held to the store's own
    /// check against the recipe the build resolved for it
    /// ([`crate::access::spec::publishable_connection`]) and stored as
    /// the store stores it: the values the next open answers, and the
    /// identity a later `published_access` carries, which is returned.
    /// The ONE place both the node's publish and a test's declared
    /// earlier publish ([`FakeRig::published_connection`]) go through.
    fn publish(&self, service: &str, values: BTreeMap<String, String>) -> WeftResult<Option<String>> {
        let spec = self.services.get(service).ok_or_else(|| {
            WeftError::Config(format!(
                "this node publishes a '{service}' connection, but the build resolved no recipe \
                 for that service; the fake rig knows only the services the package's nodes \
                 publish (a rig built with `FakeRig::new` knows none: run the node on the rig \
                 the test was handed, or on `rig.fresh()`)"
            ))
        })?;
        // The store's check (`publish_grant`), and its refusal reaches
        // the node the way a real one does.
        let crate::access::spec::PublishableConnection { values, identity, way } =
            crate::access::spec::publishable_connection(spec, values)
                .map_err(|e| WeftError::NodeFailed(format!("publish the '{service}' connection: {e}")))?;
        self.connection_values.lock().unwrap().insert(service.to_string(), values);
        self.connection_ways.lock().unwrap().insert(service.to_string(), way);
        self.published.lock().unwrap().insert(service.to_string(), identity.clone());
        Ok(identity)
    }

    fn new(services: Arc<PublishedServices>) -> Arc<Self> {
        Arc::new(Self {
            routes: Mutex::new(HashMap::new()),
            private_hosts: Arc::new(crate::outside::PrivateHosts::of_a_test_rig()),
            requests: Mutex::new(Vec::new()),
            signals: Mutex::new(VecDeque::new()),
            wake: Mutex::new(None),
            instance: Mutex::new(None),
            caller: Mutex::new(None),
            registered_signals: Mutex::new(Vec::new()),
            awaited_signals: Mutex::new(Vec::new()),
            connection_values: Mutex::new(BTreeMap::new()),
            connection_ways: Mutex::new(BTreeMap::new()),
            visitor_connections: Mutex::default(),
            connection_renewals: Mutex::new(BTreeMap::new()),
            connection_renewed: Mutex::new(BTreeMap::new()),
            published: Mutex::new(BTreeMap::new()),
            services,
            connection_permissions: Mutex::new(BTreeMap::new()),
            output_types: Mutex::new(HashMap::new()),
            wired_outputs: Mutex::new(HashSet::new()),
            unread_outputs: Mutex::new(HashSet::new()),
            shared: crate::shared::Shared::new(std::time::Duration::MAX),
            input_types: Mutex::new(Vec::new()),
            buses: Mutex::new(HashMap::new()),
            created_buses: Mutex::new(HashMap::new()),
            storage: Mutex::new(HashMap::new()),
            identities: Mutex::new(Vec::new()),
            public_links: std::sync::atomic::AtomicBool::new(false),
            slots: Mutex::new(Vec::new()),
            uploads: Mutex::new(HashMap::new()),
            file_edits: Mutex::new(Vec::new()),
            next_storage_key: AtomicU64::new(0),
            logs: Mutex::new(Vec::new()),
            run_tags: Mutex::new(Vec::new()),
            owed_calls: Mutex::new(Vec::new()),
            stops: Mutex::new(Vec::new()),
            program_calls: Mutex::new(Vec::new()),
            program_answers: Mutex::new(HashMap::new()),
            minted_tokens: Mutex::new(Vec::new()),
            secrets: Mutex::new(BTreeMap::new()),
            endpoints: Mutex::new(BTreeMap::new()),
            public_urls: Mutex::new(BTreeMap::new()),
            endpoint_answers: Mutex::new(BTreeMap::new()),
            endpoint_calls: Mutex::new(Vec::new()),
            kept: Mutex::new(BTreeMap::new()),
            cancellation: Arc::new(CancellationFlag::new()),
            stop_after_calls: Mutex::new(None),
            crash_at_save: std::sync::atomic::AtomicBool::new(false),
            retried: std::sync::atomic::AtomicBool::new(false),
            effects: Mutex::new(None),
        })
    }

    /// Press stop (cancel as a person would) once the node has made as
    /// many outbound calls as [`FakeRig::stop_after_calls`] asked for.
    /// Called after every recorded call, and when the test asks.
    fn press_stop_if_due(&self) {
        let Some(limit) = *self.stop_after_calls.lock().unwrap() else { return };
        let made = self.requests.lock().unwrap().len() + self.endpoint_calls.lock().unwrap().len();
        if made >= limit {
            self.cancellation.cancel_because(crate::run::CancelCause::User);
        }
    }
}

/// One instance token a node minted through the rig
/// ([`FakeRig::minted_tokens`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MintedToken {
    pub instance: crate::instance::InstanceId,
    /// How many seconds it was made to live.
    pub expires_in_secs: u64,
    /// The id the run chose for it.
    pub id: uuid::Uuid,
    /// The project it was minted for: `None` for the run's own.
    pub project: Option<uuid::Uuid>,
}

/// The fake-tier harness handle. A test declares canned responses and
/// signals, runs the node, then asserts on the outcome and the request
/// log. Cheap to clone (shared state).
///
/// What the fake supports is exactly what a node body reaches through
/// its ctx seam: connection clients (answered from the canned routes,
/// every request recorded), in-memory storage, canned wake/await
/// signals, output capture, logs. Anything it does not support yet
/// fails loud naming the missing capability, never a silent no-op.
#[derive(Clone)]
pub struct FakeRig {
    state: Arc<FakeState>,
}

impl FakeRig {
    /// A fresh, empty rig that knows no service, so a node run on it
    /// cannot publish a connection. A test that needs a second rig for
    /// a node that publishes takes [`Self::fresh`] off the one it was
    /// handed.
    pub fn new() -> Self {
        Self::for_package(Arc::default())
    }

    /// A fresh, empty rig that knows `services`, the recipes of the
    /// services the package's nodes publish. Built by the runner
    /// ([`NodeTest::run_fake`]); tests receive it.
    pub fn for_package(services: Arc<PublishedServices>) -> Self {
        Self { state: FakeState::new(services) }
    }

    /// A fresh, empty rig knowing the same services as this one.
    pub fn fresh(&self) -> Self {
        Self::for_package(self.state.services.clone())
    }

    /// Declare a canned 200 response: any request the node sends on a
    /// rig-opened connection whose method matches and whose `path?query`
    /// (or bare path) equals `path` is answered with `body` as JSON.
    pub fn respond(&self, method: &str, path: &str, body: Value) {
        self.respond_status(method, path, 200, body);
    }

    /// [`Self::respond`] with an explicit status, for testing how the
    /// node handles a provider refusal.
    pub fn respond_status(&self, method: &str, path: &str, status: u16, body: Value) {
        self.respond_raw(
            method,
            path,
            status,
            "application/json",
            serde_json::to_vec(&body).expect("canned JSON serializes"),
        );
    }

    /// A canned response with raw bytes and an explicit content type,
    /// for providers that answer XML / CSV / binary. Each (method,
    /// path) is declared exactly once; a second declaration panics
    /// loudly instead of silently replacing the first (two pages of a
    /// paginated flow must differ in their query, never overwrite).
    pub fn respond_raw(
        &self,
        method: &str,
        path: &str,
        status: u16,
        content_type: &str,
        body: impl Into<bytes::Bytes>,
    ) {
        self.respond_with_headers(method, path, status, content_type, &[], body);
    }

    /// [`Self::respond_raw`] with response headers, for a provider whose
    /// answer lives partly outside the body: a create that hands the new
    /// id back in a header (`x-restli-id`), an `ETag`, a `Location`.
    /// `headers` are `(name, value)` pairs; the content type is its own
    /// argument and must not be repeated here.
    pub fn respond_with_headers(
        &self,
        method: &str,
        path: &str,
        status: u16,
        content_type: &str,
        headers: &[(&str, &str)],
        body: impl Into<bytes::Bytes>,
    ) {
        // Production's client follows redirects, so a node never sees
        // a 3xx it can follow; a raw one would exercise a path
        // production does not have.
        assert!(
            !(300..=399).contains(&status),
            "a redirect is declared with rig.respond_to(Route::new(..), Answer::redirect(status, \
             location)), which the rig follows the way the real client does"
        );
        for (name, value) in headers {
            check_canned_header(name, value, &format!("{method} {path}"));
        }
        self.declare(Route::new(method, path), Answers::Every(CannedRoute::Respond(CannedResponse {
            status,
            content_type: content_type.to_string(),
            headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            body: body.into(),
        })));
    }

    /// Declare what `route` answers, on every call. The general form of
    /// [`Self::respond`] and its siblings: the route may name a full
    /// address and carry a body condition ([`Route`]), and the answer
    /// may be a redirect or a failed connection ([`Answer`]).
    pub fn respond_to(&self, route: Route, answer: Answer) {
        self.declare(route, Answers::Every(answer.0));
    }

    /// Declare what `route` answers call after call: the first call gets
    /// the first answer, the second the next. A call past the last
    /// answer fails, naming the route, so a node that asks once more
    /// than the test expects is caught. For a node that asks the same
    /// question until the answer changes (a job polled until it is
    /// done, a call retried after a 429).
    pub fn respond_in_order(&self, route: Route, answers: impl IntoIterator<Item = Answer>) {
        let answers: VecDeque<CannedRoute> = answers.into_iter().map(|answer| answer.0).collect();
        assert!(!answers.is_empty(), "{} is declared with no answer; give it at least one", route.describe());
        self.declare(route, Answers::InOrder(answers));
    }

    /// Let runs on this rig call a private address, the way a program
    /// does by listing it under `[network] private_hosts` in its
    /// `weft.toml`: `"localhost:11434"`, `"10.0.0.5"`, `"db.internal"`.
    /// Without it, a call to a loopback, private or link-local address
    /// is refused before any canned route is looked at, as on a worker.
    /// An address the test declared an endpoint at needs none.
    pub fn allow_private_host(&self, host: &str) {
        self.state
            .private_hosts
            .allow(host)
            .unwrap_or_else(|e| panic!("'{host}' is not a host a program can list: {e}"));
    }

    /// Declare that a request matching (method, path) FAILS before any
    /// response, the way a call to a server that is down or unreachable
    /// does: the node's `send()` returns an error, with no status and no
    /// body. For testing how a node handles a provider it cannot reach
    /// at all, as opposed to one that answers with an error status
    /// ([`Self::respond_status`]). Matched and declared exactly like
    /// [`Self::respond`], and like it, once per route. The error is the
    /// rig's own, so `is_connect()` on it is false; test what the node
    /// does with a failed call, not how the error classifies itself.
    pub fn fail_connection(&self, method: &str, path: &str) {
        self.declare(Route::new(method, path), Answers::Every(CannedRoute::FailConnection));
    }

    fn declare(&self, route: Route, answers: Answers<CannedRoute>) {
        // Keys are canonical (decoded, order-normalized query
        // multiset), so two spellings of one route collide here
        // instead of shadowing each other at match time.
        let key = RouteKey::declared(&route.method, &route.address);
        // The duplicate check releases the lock before asserting, so a
        // refused declaration never poisons the routes mutex.
        let already_declared = {
            let routes = self.state.routes.lock().unwrap();
            routes.get(&key).is_some_and(|declared| declared.iter().any(|d| d.when == route.when))
        };
        assert!(
            !already_declared,
            "a canned response for {} is already declared (query \
             parameter ORDER and encoding do not distinguish routes); each route \
             is declared once. For a route that answers differently call after call, \
             declare its answers together with rig.respond_in_order(..)",
            route.describe()
        );
        self.state.routes.lock().unwrap().entry(key).or_default().push(DeclaredRoute { when: route.when, answers });
    }

    /// Queue a canned answer for the node's next wait (`state.wait`).
    /// Multiple calls queue in order; a wait on an empty queue fails
    /// loud ("the test declared no signal").
    pub fn signal(&self, payload: Value) {
        self.state.signals.lock().unwrap().push_back(CannedWait::Ends(AwaitEnd::Answered { value: payload }));
    }

    /// Make the node's next wait fail the way a wait the
    /// run could not pause on fails once its hold runs out
    /// (`WeftError::WaitGaveUp`), queued in order with [`Self::signal`]:
    /// how a test checks what the node does with a wait given up.
    pub fn signal_given_up(&self) {
        let error = "the wait was given up (`rig.signal_given_up()`)".to_string();
        self.state.signals.lock().unwrap().push_back(CannedWait::Ends(AwaitEnd::GaveUp { error }));
    }

    /// Make the node's next wait end the way a person
    /// skipping it does (the `/skip` door, `WeftError::WaitSkipped`),
    /// queued in order with [`Self::signal`]: in production the node's
    /// firing then ends skipped with every output closed.
    pub fn signal_skipped(&self) {
        self.state.signals.lock().unwrap().push_back(CannedWait::Ends(AwaitEnd::Skipped));
    }

    /// Make the node's next wait pause the run there, the way production
    /// pauses it when every node waits, queued in order with
    /// [`Self::signal`]: the body saves its state as the pause leaves it
    /// and stops ([`RigOutcome::paused`]), and a next `rig.run` of the node
    /// picks the firing up at that wait, where it takes the next answer
    /// queued. How a test proves that a node carries on across a pause
    /// without doing again what it did before it.
    pub fn signal_paused(&self) {
        self.state.signals.lock().unwrap().push_back(CannedWait::Pauses);
    }

    /// Make every run on this rig a run for this instance, what
    /// `ctx.instance()` answers, the way an instance's firing, instance token or
    /// `Weft-Instance` header would in production. A blank or malformed id
    /// panics: it is a mistake in the test.
    pub fn instance(&self, id: &str) {
        let id = crate::instance::InstanceId::new(id).unwrap_or_else(|why| panic!("rig.instance({id:?}): {why}"));
        *self.state.instance.lock().unwrap() = Some(id);
    }

    /// Set the wake payload (`ctx.wake`) for the NEXT run: what a
    /// firing trigger received from its provider. Consumed by that run.
    pub fn wake(&self, payload: Value) {
        *self.state.wake.lock().unwrap() = Some(payload);
    }

    /// Attach a scripted live caller for the next runs: what a Route or
    /// Socket trigger's run carries. Build it with
    /// `FakeCallerConnection::connected(config)`, script its handshake,
    /// body and inbound messages, run the node, then assert on its
    /// recorded calls (`heads`, `chunks`, `close_reason`, `calls`).
    pub fn attach_caller(&self, conn: Arc<crate::caller::FakeCallerConnection>) {
        *self.state.caller.lock().unwrap() = Some(conn);
    }

    /// Mint a live bus the test feeds itself, and its marker to place
    /// on a `Bus` input: `inputs = json!({"bus": marker})`. The same
    /// registry the run's `ctx.bus` resolves markers through, so the
    /// node under test reads what the test sent. The producer side of
    /// what [`Self::bus`] reads back after a run.
    pub fn seed_bus(
        &self,
        opts: crate::bus::BusOptions,
    ) -> WeftResult<(crate::bus::BusHandle, Value)> {
        let handle = crate::bus::BusHandle::create_with_options(opts)
            .map_err(|e| WeftError::NodeFailed(format!("create bus: {e}")))?;
        let marker = handle.marker();
        self.state
            .buses
            .lock()
            .unwrap()
            .insert(marker.to_string(), handle.new_handle());
        Ok((handle, marker))
    }

    /// A connection marker for `service`, to place on an access input:
    /// `inputs = json!({"account": rig.access("slack"), ...})`. Opening
    /// it answers a client whose requests hit the canned routes.
    pub fn access(&self, service: &str) -> Value {
        Access::new("fake-connection", service, None).to_value()
    }

    /// Declare the type of an output port, what a program declares on a
    /// narrowable output (`-> (response: Verdict)`) or an added one in a
    /// real graph (`ctx.output_type` reads it). Held to the same rule the
    /// compiler applies, so an output that is not narrowable takes only
    /// its own type.
    pub fn output_type(&self, port: &str, ty: WeftType) {
        self.state.output_types.lock().unwrap().insert(port.to_string(), ty);
    }

    /// Wire output `port` downstream, what a wire out of it in the
    /// graph does in production (`ctx.is_output_wired` reads it). A
    /// rig run wires nothing by default, so a case testing a failure
    /// caught on `_error` wires that port first.
    pub fn wire_output(&self, port: &str) {
        self.state.wired_outputs.lock().unwrap().insert(port.to_string());
    }

    /// Say that nothing in the program reads output `port`. A value too
    /// heavy for a wire, with no safe place to cut, is then left out and
    /// the node goes on, as in a run. Every output counts as read unless
    /// the case says so, so a node that sends too much is caught.
    pub fn unread_output(&self, port: &str) {
        self.state.unread_outputs.lock().unwrap().insert(port.to_string());
    }

    /// The port of a server on this machine that accepts every
    /// connection and hangs up at once, for a case that needs a server
    /// which is there and will not talk. A closed port is no substitute:
    /// on some machines (WSL among them) a dial to one hangs until its
    /// timeout instead of being refused.
    pub fn hang_up_server(&self) -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
        let port = listener.local_addr().expect("a bound port").port();
        std::thread::spawn(move || {
            for connection in listener.incoming() {
                drop(connection);
            }
        });
        port
    }

    /// Declare a custom input port with its type, what the compiler
    /// merges onto a node written `ExecPython(photo: Image)`
    /// (`ctx.declared_inputs` reads it). Ports the metadata declares
    /// need no declaration. Declared ports are delivered in declaration
    /// order, after the metadata's own, the way a compiled node holds
    /// its created ports in the order they were written.
    pub fn input_type(&self, port: &str, ty: WeftType) {
        let mut declared = self.state.input_types.lock().unwrap();
        match declared.iter_mut().find(|(name, _)| name == port) {
            Some(entry) => entry.1 = ty,
            None => declared.push((port.to_string(), ty)),
        }
    }

    /// What the node published as `service`'s connection, or `None` if
    /// it has not published one. For a test asserting on a node that
    /// opens something it runs itself.
    pub fn published_values(&self, service: &str) -> Option<BTreeMap<String, String>> {
        if !self.state.published.lock().unwrap().contains_key(service) {
            return None;
        }
        Some(
            self.state
                .connection_values
                .lock()
                .unwrap()
                .get(service)
                .cloned()
                .unwrap_or_default(),
        )
    }

    /// Declare that this node published `service`'s connection on an
    /// earlier run, holding these values. The second-run state: the
    /// node finds its own connection instead of asking the thing it
    /// runs for credentials again. Held to the check a publish is
    /// ([`crate::access::spec::publishable_connection`]), so a test never
    /// starts from a connection no real run could have published; a set
    /// it refuses is a mistake in the test, and panics.
    pub fn published_connection(&self, service: &str, values: &[(&str, &str)]) {
        let values: BTreeMap<String, String> =
            values.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        self.state
            .publish(service, values)
            .unwrap_or_else(|e| panic!("no run could have published this '{service}' connection: {e}"));
    }

    /// Declare that this node's own infrastructure answers on `name`
    /// at `url`. Without this, `ctx.endpoint(name)` fails the way it
    /// does when the infra is not running.
    pub fn declare_endpoint(&self, name: &str, url: &str) {
        self.declare_at(own_endpoint(name), url);
    }

    /// Declare that the infra node at `place` shares its endpoint
    /// `endpoint`, answering at `url`, and get the `Infra` handle it
    /// would emit, to place on the input the node reads it from. Answer
    /// its calls with [`Self::answer_infra`].
    pub fn declare_infra(&self, place: &str, endpoint: &str, url: &str) -> Value {
        assert_ne!(
            place, NODE_UNDER_TEST_ID,
            "'{place}' is the node under test; declare its own endpoints with declare_endpoint"
        );
        self.declare_at((place.to_string(), endpoint.to_string()), url);
        crate::infra::InfraHandle::new(place, endpoint, None).to_value()
    }

    fn declare_at(&self, key: EndpointKey, url: &str) {
        let mut endpoints = self.state.endpoints.lock().unwrap();
        // Two endpoints on one address would make a call ambiguous,
        // and the fake would answer the wrong one's canned reply
        // while the test went green. In a real project two endpoints
        // never share an address either.
        if let Some(((place, taken), _)) =
            endpoints.iter().find(|(taken, declared)| **taken != key && *declared == url)
        {
            panic!("endpoint '{taken}' of '{place}' is already declared at {url}; give '{}' its own", key.1);
        }
        // An address weft hands a node is reachable without the program
        // listing it, as a real infra endpoint is.
        self.state.private_hosts.allow_url(url);
        endpoints.insert(key, url.to_string());
    }

    /// Declare that the endpoint `name` (already declared with
    /// `declare_endpoint`) is public and reached from outside at `url`:
    /// what `ctx.endpoint(name)?.public_url()` answers.
    pub fn declare_public_url(&self, name: &str, url: &str) {
        assert!(
            self.state.endpoints.lock().unwrap().contains_key(&own_endpoint(name)),
            "declare endpoint '{name}' with declare_endpoint before giving it a public url"
        );
        self.state.public_urls.lock().unwrap().insert(own_endpoint(name), url.to_string());
    }

    /// Declare what the NEXT call to `path` on the `endpoint` endpoint
    /// answers. Call it once per expected call, in order.
    ///
    /// A call with no answer left fails, which is the point: the test
    /// says exactly what the node is expected to ask, so an extra
    /// question it should not have needed to ask surfaces instead of
    /// being quietly answered.
    pub fn answer_endpoint(
        &self,
        endpoint: &str,
        method: EndpointMethod,
        path: &str,
        answer: Value,
    ) {
        self.queue_answer(own_endpoint(endpoint), method, path, CannedAnswer::Body(answer));
    }

    /// Declare what the NEXT call to `path` on the endpoint `endpoint`
    /// another infra node shared (see [`Self::declare_infra`]) answers.
    /// Call it once per expected call, in order, like `answer_endpoint`.
    pub fn answer_infra(
        &self,
        place: &str,
        endpoint: &str,
        method: EndpointMethod,
        path: &str,
        answer: Value,
    ) {
        self.queue_answer((place.to_string(), endpoint.to_string()), method, path, CannedAnswer::Body(answer));
    }

    /// Declare that the next call to `path` on `endpoint` is REFUSED
    /// with this status and body, the way a real service refuses one
    /// it is not ready for.
    pub fn refuse_endpoint(
        &self,
        endpoint: &str,
        method: EndpointMethod,
        path: &str,
        status: u16,
        body: &str,
    ) {
        self.queue_answer(
            own_endpoint(endpoint),
            method,
            path,
            CannedAnswer::Refusal { status, body: body.to_string() },
        );
    }

    fn queue_answer(
        &self,
        endpoint: EndpointKey,
        method: EndpointMethod,
        path: &str,
        answer: CannedAnswer,
    ) {
        let mut answers = self.state.endpoint_answers.lock().unwrap();
        match answers.entry((endpoint, method, path.to_string())).or_insert_with(|| Answers::InOrder(VecDeque::new())) {
            Answers::InOrder(queued) => queued.push_back(answer),
            Answers::Every(_) => unreachable!("an endpoint's answers are always declared one per call"),
        }
    }

    /// Press stop, the way a person does with `weft stop` or the
    /// editor's Stop button, once the node has made `calls` outbound
    /// calls (HTTP requests and endpoint calls, counted together). The
    /// call that reaches the count still gets its answer; the next call
    /// through ctx ends with the cancelled error, as a node's own wait
    /// raced with `ctx.cancellation().race(..)` does. `0` presses it
    /// before the run starts. The stop stays
    /// pressed for every later run on this rig, as a cancelled run's
    /// flag does.
    pub fn stop_after_calls(&self, calls: usize) {
        *self.state.stop_after_calls.lock().unwrap() = Some(calls);
        self.state.press_stop_if_due();
    }

    /// Crash the worker at the next save a body makes (`state.save()`,
    /// the save closing a `once`, a pause's): the save never lands and
    /// the body ends there, failed, as on a worker that died. The next
    /// `rig.run` of that body is the same firing run again, in the same
    /// run (the same `ctx.run_id` and `ctx.firing_key()`), from the state
    /// it saved before this one, if any. For a test of what a body does
    /// twice when a crash lands between a call and the save of its
    /// result (the gap `Kept::once` leaves).
    pub fn crash_at_next_save(&self) {
        self.state.crash_at_save.store(true, Ordering::SeqCst);
    }

    /// Run every body from here on as a node whose program set `_retry`,
    /// with a try left: a failure that may pass by itself says so
    /// (`outcome.result.unwrap_err().temporary()`), and
    /// [`Self::would_repeat`] answers what the body had already done. The
    /// rig runs the one try; whether another follows is the engine's.
    pub fn with_retry(&self) {
        self.state.retried.store(true, Ordering::SeqCst);
    }

    /// What the last body run did that running it again would do twice,
    /// in words, after [`Self::with_retry`]: `None` when nothing stands in
    /// the way of another try.
    pub fn would_repeat(&self) -> Option<String> {
        self.state.effects.lock().unwrap().as_ref().and_then(|effects| effects.first())
    }

    /// Every call the node made to an infra endpoint, its own or a
    /// shared one, in order.
    pub fn endpoint_calls(&self) -> Vec<EndpointCall> {
        self.state.endpoint_calls.lock().unwrap().clone()
    }

    /// Declare a stored value `service`'s opened connection answers
    /// (`conn.value(name)` / `conn.opt_value(name)`), e.g. an IMAP host.
    pub fn connection_value(&self, service: &str, name: &str, value: &str) {
        self.state
            .connection_values
            .lock()
            .unwrap()
            .entry(service.to_string())
            .or_default()
            .insert(name.to_string(), value.to_string());
    }

    /// Declare the way to sign in `service`'s connection was made with
    /// (`conn.way()`), for a node whose service offers several. A
    /// connection with none declared was signed in another way: its
    /// `way()` answers `None`.
    pub fn connection_way(&self, service: &str, way: &str) {
        self.state.connection_ways.lock().unwrap().insert(service.to_string(), way.to_string());
    }

    /// Make `service`'s connection one a visitor of the program made, for
    /// the runs that follow. An address typed in it opens nothing private,
    /// where one in the author's own connection does.
    pub fn visitor_connection(&self, service: &str) {
        self.state.visitor_connections.lock().unwrap().insert(service.to_string());
    }

    /// What `service`'s connection stores now: the values declared with
    /// [`Self::connection_value`], as the renewals (`ctx.renew`) left them.
    pub fn stored_connection_values(&self, service: &str) -> BTreeMap<String, String> {
        self.state.connection_values.lock().unwrap().get(service).cloned().unwrap_or_default()
    }

    /// Declare what renewing `service`'s connection hands (`ctx.renew`):
    /// `Ok(values)` laid over what it stores, the way the provider's
    /// answer replaces the token; `Err(why)`, the provider refusing it.
    /// With none declared, the connection stands for one weft cannot
    /// renew (a pasted key), and a renewal of it fails as production's
    /// does.
    pub fn connection_renewal(&self, service: &str, renewal: Result<&[(&str, &str)], &str>) {
        let renewal = renewal
            .map(|values| values.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())
            .map_err(str::to_string);
        self.state.connection_renewals.lock().unwrap().insert(service.to_string(), renewal);
    }

    /// How many renewals of `service`'s connection reached its provider:
    /// one per renewal of values still held, none for a node handed what
    /// another renewal already stored.
    pub fn connection_renewals(&self, service: &str) -> usize {
        self.state.connection_renewed.lock().unwrap().get(service).copied().unwrap_or(0)
    }

    /// Declare the permissions `service`'s connection has granted.
    /// Opening then checks the consuming input's required permissions
    /// against this set; with no declaration the check is skipped (a
    /// real granted set can also be unknowable, and required VALUES
    /// are always checked regardless).
    pub fn connection_permissions(&self, service: &str, granted: &[&str]) {
        self.state
            .connection_permissions
            .lock()
            .unwrap()
            .insert(service.to_string(), granted.iter().map(|s| s.to_string()).collect());
    }

    /// Run the node's `run` body: build the ctx from the node's own
    /// manifest (declared inputs/outputs) + `inputs` (a JSON object of
    /// input name -> value), capture everything it emits.
    pub async fn run(&self, node: &dyn Node, inputs: Value) -> RigOutcome {
        self.run_body_as(node, RUN_BODY, inputs).await
    }

    /// Run the node's `run` body as the infra setup right after its
    /// infrastructure is applied runs it: `ctx.is_setup()` answers true,
    /// and its state is its own, apart from [`Self::run`]'s.
    pub async fn run_infra_setup(&self, node: &dyn Node, inputs: Value) -> RigOutcome {
        self.run_body_as(node, INFRA_SETUP_BODY, inputs).await
    }

    /// The node's `run` body, run as `body`.
    async fn run_body_as(&self, node: &dyn Node, body: RigBody, inputs: Value) -> RigOutcome {
        // `_feeds_alive` is LOAD-BEARING despite never being read: it
        // OWNS the run's generator feeds (the registry keeps only a
        // `Weak`, so these `Arc`s are what keep the markers
        // resolvable) and unregisters them when the body returns.
        // Binding it bare `_` would drop it immediately and every
        // `ctx.inputs.get::<Generator<T>>` read would fail "not live".
        let (handle, ctx, _feeds_alive) = match self.build_ctx(node, body, inputs) {
            Ok(triple) => triple,
            Err(e) => {
                return RigOutcome { result: Err(e), outputs: Default::default(), closed_ports: Vec::new(), infra_spec: None, run_id: None }
            }
        };
        let run_id = ctx.run_id;
        let declares = node.manifest().features.declares_outside_work;
        let effects = self.state.retried.load(Ordering::SeqCst).then(|| crate::retry::Effects::of_try(declares));
        *self.state.effects.lock().unwrap() = effects.clone();
        let result = crate::retry::watched(effects, crate::shared::pool::whole(node.run(ctx))).await;
        RigOutcome { run_id: Some(run_id), ..handle.into_outcome(result) }
    }

    /// Run an infra node's `provision_infra` body with throwaway
    /// identities. The declared spec is behind
    /// [`RigOutcome::infra_spec`] for assertions.
    pub async fn run_provision_infra(&self, node: &dyn Node, inputs: Value) -> RigOutcome {
        let empty = || RigOutcome {
            result: Ok(()),
            outputs: Default::default(),
            closed_ports: Vec::new(),
            infra_spec: None,
            run_id: None,
        };
        // Keeps the run's generator feeds registered (see `run`).
        let (bag, _feeds_alive) = match manifest_input_bag(node.manifest(), &self.state.input_types.lock().unwrap(), inputs, &Default::default()) {
            Ok(pair) => pair,
            Err(e) => return RigOutcome { result: Err(e), ..empty() },
        };
        let ictx = crate::infra::InfraProvisionContext::new(
            uuid::Uuid::new_v4(),
            NODE_UNDER_TEST_ID.to_string(),
            "node-test".to_string(),
        );
        match node.provision_infra(ictx, bag).await {
            Ok(spec) => RigOutcome { infra_spec: Some(spec), ..empty() },
            Err(e) => RigOutcome { result: Err(e), ..empty() },
        }
    }

    /// Run the node's `setup_trigger` body (a trigger registering its
    /// wake signal). Assert on [`Self::registered_signals`] after.
    pub async fn run_setup_trigger(&self, node: &dyn Node, inputs: Value) -> RigOutcome {
        // Keeps the run's generator feeds registered (see `run`).
        let (handle, ctx, _feeds_alive) = match self.build_ctx(node, SETUP_TRIGGER_BODY, inputs) {
            Ok(triple) => triple,
            Err(e) => {
                return RigOutcome { result: Err(e), outputs: Default::default(), closed_ports: Vec::new(), infra_spec: None, run_id: None }
            }
        };
        let run_id = ctx.run_id;
        let result = crate::shared::pool::whole(node.setup_trigger(ctx)).await;
        RigOutcome { run_id: Some(run_id), ..handle.into_outcome(result) }
    }

    /// The firing a body of `node` is to the rig ([`FakeState::kept`]):
    /// what production keys by (run, node, frames), here one per node
    /// TYPE and body kind, because a rig runs one instance of a type at a
    /// time (`NODE_UNDER_TEST_ID` is every node's id here). Two structs
    /// returning one manifest are one node to the rig.
    fn body_key(node: &dyn Node, body: &RigBody) -> String {
        format!("{}/{}", node.manifest().node_type, body.key)
    }

    fn build_ctx(
        &self,
        node: &dyn Node,
        body: RigBody,
        inputs: Value,
    ) -> WeftResult<(CaptureBox, RunContext, RegisteredFeeds)> {
        let manifest = node.manifest();
        let custom = self.state.input_types.lock().unwrap().clone();
        // A body run again picks up where it saved, as production's
        // firing does: its state, its counters, the waits it made, and
        // its stream inputs past what it took.
        let body_key = Self::body_key(node, &body);
        let kept = self.state.kept.lock().unwrap().get(&body_key).cloned().unwrap_or_default();
        let (positions, counters) = match &kept.saved {
            Some(saved) => (saved.positions.clone(), saved.counters),
            None => Default::default(),
        };
        let (bag, feeds) = manifest_input_bag(manifest, &custom, inputs, &positions)?;
        let wake = self.state.wake.lock().unwrap().take();
        // The same gate production applies before a trigger's body
        // runs: a firing payload has to be exactly what the node
        // declared it wakes with. A test that wakes a trigger with a
        // payload the node could never receive proves nothing, and
        // that is not hypothetical: every Slack trigger's test woke it
        // without the `type` field Slack puts on every event, so the
        // node passed its tests and failed on the first real message.
        if manifest.features.is_trigger {
            if let Some(payload) = &wake {
                crate::node::check_fire_payload(&manifest.fires_with, Some(payload))
                    .map_err(WeftError::NodeFailed)?;
            }
        }
        // Declared types play the program's role for narrowable and
        // added ports; the metadata's types stand otherwise. The output map is
        // derived from the BAG (defaults applied), never the raw case
        // inputs: the node reads the bag, so a `portsFromConfig` field
        // with a manifest default must shape the outputs the same way
        // it shapes the run.
        let config = Value::Object(bag.object()?.clone());
        // The node type's own rules (`validate` in its metadata), on the
        // values the test handed it: a combination the compiler or the
        // run refuses for a node in a program is refused here with the
        // same message, before the body.
        crate::rules::check_in_rig(
            &manifest.validate,
            &manifest.node_type,
            NODE_UNDER_TEST_ID,
            bag.object()?,
            &self.state.wired_outputs.lock().unwrap(),
        )?;
        let mut outputs = declared_output_map(manifest, &config);
        let treated = declare_output_types(
            manifest,
            &config,
            &mut outputs,
            &self.state.output_types.lock().unwrap(),
            self.state.unread_outputs.lock().unwrap().clone(),
        )?;
        // A body that saved, or that the rig crashed, is its firing run
        // again, in its run; any other `rig.run` is a new run.
        let run_id = kept.run_id.unwrap_or_else(crate::RunId::new_v4);
        let handle = Arc::new(TestHandle {
            state: self.state.clone(),
            run_id,
            capture: Capture {
                buses: Arc::new(
                    match &kept.saved {
                        Some(_) => crate::bus::FiringBuses::resumed(positions.buses.clone()),
                        None => crate::bus::FiringBuses::default(),
                    }
                    .cancelled_by(self.state.cancellation.clone()),
                ),
                ..Capture::new(outputs, treated, self.state.wired_outputs.lock().unwrap().clone())
            },
            declared_inputs: declared_input_map(manifest, &custom),
            wake,
            publishes: manifest.publishes.clone(),
            feeds: feeds.0.iter().map(|(_, feed)| feed.clone()).collect(),
            yielded_before: positions.yielded,
            resumed_helper: Mutex::new(kept.saved.as_ref().and_then(|saved| saved.helper.clone())),
            places: crate::context::Places::new(NODE_UNDER_TEST_ID),
            saved: kept.saved,
            kept_once: AtomicBool::new(false),
            counters: Mutex::new(counters),
            wait_in_flight: Mutex::new(None),
            body_key,
            handed: Mutex::new(HashMap::new()),
        });
        let instance = self.state.instance.lock().unwrap().clone();
        let ctx = test_context(manifest, bag, instance, run_id, body.phase, handle.clone());
        Ok((CaptureBox::Fake(handle), ctx, feeds))
    }

    /// Seed a stored file and get its stored-file value, to place on a
    /// file input: `inputs = json!({"file": rig.store_file("a.pdf",
    /// "application/pdf", bytes)})`. The same shape `ctx.storage`
    /// verbs mint during a run.
    pub fn store_file(&self, filename: &str, mime_type: &str, bytes: impl Into<Vec<u8>>) -> Value {
        self.store_file_in(&crate::storage::StorageScope::Run, filename, mime_type, bytes)
    }

    /// [`Self::store_file`] inside `scope`: an instance's files
    /// (`StorageScope::instance_of(..)`), the project's, a shared space's.
    /// Only that scope's `storage_list` sees it. The run's own instance
    /// (`StorageScope::instance()`) needs `rig.instance(..)` first, and
    /// panics without one.
    pub fn store_file_in(
        &self,
        scope: &crate::storage::StorageScope,
        filename: &str,
        mime_type: &str,
        bytes: impl Into<Vec<u8>>,
    ) -> Value {
        let scope = self.state.resolve_scope(scope).expect("store_file_in: the scope names no instance");
        self.state.insert_file(scope, filename, mime_type, bytes::Bytes::from(bytes.into())).to_value()
    }

    /// Delete the stored file `file` names (a stored-file value), as its
    /// run or its project being deleted, its deadline or a person would:
    /// every value naming it then names a file that is gone, which
    /// storage answers with [`WeftError::FileGone`]. Panics when the
    /// store holds no such file.
    pub fn delete_file(&self, file: &Value) {
        let key = crate::storage::StoredFile::from_value(file).expect("delete_file: not a stored-file value").key;
        self.state.storage.lock().unwrap().remove(&key).unwrap_or_else(|| panic!("delete_file: no stored file under key {key}"));
        self.state.identities.lock().unwrap().retain(|(_, minted)| *minted != key);
    }

    /// The metadata the run stored under `key` (from an emitted
    /// stored-file value's `key` field), for asserting storage-side
    /// facts the wire value does not carry (the lifetime in
    /// `keep_ttl_secs`, the deadline in `expires_at_unix`). Loud when nothing was stored under that key.
    pub fn stored_meta(&self, key: &str) -> WeftResult<crate::storage::StoredFileMeta> {
        self.state
            .storage
            .lock()
            .unwrap()
            .get(key)
            .map(|e| e.meta.clone())
            .ok_or_else(|| {
                WeftError::NodeFailed(format!("no stored file under key {key}"))
            })
    }

    /// Every file stored in `scope` (what `ctx.storage(scope).list()`
    /// answers), sorted by key: for asserting WHERE a node stored a file,
    /// or that it stored no second one.
    pub fn stored_files(&self, scope: &crate::storage::StorageScope) -> WeftResult<Vec<crate::storage::StoredFileMeta>> {
        self.state.files_in(scope)
    }

    /// Every change the runs made to a stored file, in order, as the
    /// inspector would show them (the file, the versions, the diff).
    pub fn file_edits(&self) -> Vec<crate::storage::FileEdit> {
        self.state.file_edits.lock().unwrap().clone()
    }

    /// Make the links the fake hands out ones the open internet opens
    /// (`FileLink::public`), as on a cloud install or one with a tunnel.
    /// Off by default.
    pub fn public_links(&self) {
        self.state.public_links.store(true, Ordering::SeqCst);
    }

    /// A page uploaded `bytes` through `slot` (any string written as a
    /// slot, `weft-upload:<anything>`), landing in `scope` once a run
    /// receives it: what `uploadFile` does before the page calls a route.
    pub fn uploaded(&self, slot: &str, scope: crate::storage::StorageScope, filename: &str, mime_type: &str, bytes: impl Into<Vec<u8>>) {
        assert!(crate::storage::slot::is_slot(slot), "'{slot}' is not written as an upload slot");
        self.state.uploads.lock().unwrap().insert(
            slot.to_string(),
            UploadedEntry {
                scope,
                filename: filename.to_string(),
                mime_type: mime_type.to_string(),
                bytes: bytes::Bytes::from(bytes.into()),
                received: None,
            },
        );
    }

    /// Every upload slot the node asked for, in order.
    pub fn upload_slots(&self) -> Vec<crate::storage::slot::UploadSlotRequest> {
        self.state.slots.lock().unwrap().clone()
    }

    /// The content stored under `key` (an emitted stored-file value's
    /// `key` field), for asserting what a node wrote. Loud when nothing
    /// is stored under that key.
    pub fn stored_bytes(&self, key: &str) -> WeftResult<bytes::Bytes> {
        self.state
            .storage
            .lock()
            .unwrap()
            .get(key)
            .map(|e| e.bytes.clone())
            .ok_or_else(|| WeftError::NodeFailed(format!("no stored file under key {key}")))
    }

    /// The live bus behind an emitted marker (`outcome.outputs["stream"]`),
    /// for reading what the run sent, from outside the node (read it with
    /// `HarnessRead`). Loud when the run opened no bus behind that marker.
    pub fn bus(&self, marker: &Value) -> WeftResult<crate::bus::BusHandle> {
        self.state
            .buses
            .lock()
            .unwrap()
            .get(&marker.to_string())
            .map(|h| crate::bus::BusHandle::from_inner(h.inner_arc(), None, None))
            .ok_or_else(|| {
                WeftError::NodeFailed(
                    "no bus behind this marker (the run never opened one)".to_string(),
                )
            })
    }

    /// Every request sent through the rig's HTTP surface (connection
    /// clients, `ctx.http()`, connection-less `ctx.client(None)`, the
    /// rig's own URL fetches), in order.
    pub fn requests(&self) -> Vec<SentRequest> {
        self.state.requests.lock().unwrap().clone()
    }

    /// Assert a request matching (method, path) went through the rig's
    /// HTTP surface (any client the rig hands out), loud with the full
    /// log when none did.
    pub fn assert_sent(&self, method: &str, path: &str) {
        let requests = self.requests();
        let hit = requests
            .iter()
            .any(|r| r.method == method.to_ascii_uppercase() && r.path == path);
        assert!(
            hit,
            "no request matched {method} {path}; sent: {:?}",
            requests
                .iter()
                .map(|r| format!("{} {}", r.method, r.path))
                .collect::<Vec<_>>()
        );
    }

    /// Every `register_signal` the node made: (spec, port snapshot).
    pub fn registered_signals(&self) -> Vec<(SignalSpec, Value)> {
        self.state.registered_signals.lock().unwrap().clone()
    }

    /// Every signal the node PARKED on, in order. A form node's park is
    /// what a person ends up reading, so this is how a test looks at it.
    pub fn awaited_signals(&self) -> Vec<SignalSpec> {
        self.state.awaited_signals.lock().unwrap().clone()
    }

    /// Every `ctx.log` line, in order.
    pub fn logs(&self) -> Vec<(LogLevel, String)> {
        self.state.logs.lock().unwrap().clone()
    }

    /// Hand `node`'s run body `state` as the state it saved before (with
    /// its counters at zero), as a firing picked up after a pause or a
    /// crash gets it: for a test of a resume whose first run the rig
    /// cannot play (a step it cannot fake).
    pub fn seed_state(&self, node: &dyn Node, state: Value) {
        self.state.kept.lock().unwrap().entry(Self::body_key(node, &RUN_BODY)).or_default().saved =
            Some(SavedState { state, positions: Positions::default(), counters: Counters::default(), helper: None });
    }

    /// The state `node`'s run body last saved (`ctx.keep`), as JSON:
    /// what a second `rig.run(..)` of the node on this rig hands back to
    /// its body. `None` before it saved anything.
    pub fn saved_state(&self, node: &dyn Node) -> Option<Value> {
        self.state.kept.lock().unwrap().get(&Self::body_key(node, &RUN_BODY)).and_then(|kept| kept.saved.as_ref()).map(|saved| saved.state.clone())
    }

    /// Every tag the node put on its run, one list per
    /// `ctx.tag_run` call, in call order.
    pub fn run_tags(&self) -> Vec<Vec<String>> {
        self.state.run_tags.lock().unwrap().clone()
    }

    /// Every call the node owes when it ends (`ctx.after_node`), each
    /// once, in the order it was first registered, with the connection
    /// it goes through (`None`: plain). Nothing was sent: this is the
    /// record of what production would send when the node ends.
    pub fn owed_calls(&self) -> Vec<(crate::signal::CancelCall, Option<crate::primitive::AccessRef>)> {
        self.state.owed_calls.lock().unwrap().clone()
    }

    /// Every `ctx.stop_tagged` the node asked for, in order: the tag
    /// and whether it kept itself. Nothing was actually stopped (a
    /// fake run has no siblings); this is the record of the ask.
    pub fn stops(&self) -> Vec<(String, crate::tag::StopSelf)> {
        self.state.stops.lock().unwrap().clone()
    }

    /// Declare what the next program call named `name` answers (its
    /// journal name: `weft.infra.status`, `weft.infra.copies`,
    /// `weft.connections.list`, `weft.costs.list`, `weft.runs.clean`, ...).
    /// Answers are used once each, in order. A call that reads something
    /// with no answer declared fails naming this; a call that only acts
    /// (start, stop, activate, pick, send) answers without one.
    pub fn answer_program_call(&self, name: &str, value: Value) {
        self.state.program_answers.lock().unwrap().entry(name.to_string()).or_default().push_back(value);
    }

    /// Every program call the node made, in order, with the `StopSelf`
    /// it passed. Nothing was actually started, stopped or cleaned (a
    /// fake run has no project); this is the record of the asks.
    pub fn program_calls(&self) -> Vec<(crate::program::ProgramCall, crate::tag::StopSelf)> {
        self.state.program_calls.lock().unwrap().clone()
    }

    /// Every instance token the node minted, in order, one entry per
    /// `mint_instance_token` call.
    pub fn minted_tokens(&self) -> Vec<MintedToken> {
        self.state.minted_tokens.lock().unwrap().clone()
    }

    /// A secret of the run holding `value`, as a node upstream would have
    /// made it: its marker, to hand the node under test as an input.
    pub fn secret(&self, value: Value) -> Value {
        let id = crate::secret::SecretId::mint();
        self.state.secrets.lock().unwrap().insert(id, value);
        crate::secret::Secret::new(id).to_value()
    }

    /// What the secret `marker` names holds: one the node made, or one a
    /// test handed it. Fails naming the value when it is no secret of
    /// this run.
    pub fn revealed(&self, marker: &Value) -> WeftResult<Value> {
        let secret = crate::secret::Secret::from_value(marker)
            .ok_or_else(|| WeftError::Type(format!("{marker} is not a secret's marker")))?;
        self.state.secrets.lock().unwrap().get(&secret.id()).cloned().ok_or_else(|| {
            WeftError::Type(format!("secret {} is no secret of this run", secret.id()))
        })
    }
}

impl Default for FakeRig {
    fn default() -> Self {
        Self::new()
    }
}

/// Build a node's input bag the way the engine would, from the node
/// TYPE's manifest (rather than a compiled `NodeDefinition`, which a
/// standalone test doesn't have): declared defaults fill absent
/// inputs, and the manifest's input names become the spec-name set so
/// `ctx.inputs.custom()` behaves. Tests hand values in engine shape
/// (an access input carries a marker built by `rig.access(..)`).
/// `positions` is where a body run again on the same rig saved: each
/// stream input's feed starts past what it took, with what a drain of it
/// held, as a resumed firing's feed does.
fn manifest_input_bag(
    manifest: &NodeMetadata,
    custom: &[(String, WeftType)],
    inputs: Value,
    positions: &crate::run::saved::Positions,
) -> WeftResult<(ValueBag, RegisteredFeeds)> {
    let Value::Object(mut delivered) = inputs else {
        return Err(WeftError::Input(format!(
            "test inputs must be a JSON object of input name -> value, got: {inputs}"
        )));
    };
    let mut feeds = RegisteredFeeds(Vec::new());
    crate::run::ready::drop_blank_texts(&mut delivered, |name| manifest.inputs.iter().any(|i| i.name == name && crate::node::blank_is_no_value(i.required, i.keeps_blank, &i.input_type)));
    for input in &manifest.inputs {
        if let Some(default) = &input.default {
            delivered
                .entry(input.name.clone())
                .or_insert_with(|| default.clone());
        }
        // A `Generator[T]` input takes its test value as a plain ARRAY
        // of items: the rig plays the engine's role, pre-loading a live
        // feed with the items (stream already finished) and placing the
        // handle marker in the bag, so the node's
        // `ctx.inputs.get::<Generator<T>>` pull loop runs unmodified.
        if input.input_type.as_generator().is_some() {
            if let Some(v) = delivered.get(&input.name) {
                let Some(items) = v.as_array().cloned() else {
                    return Err(WeftError::Input(format!(
                        "test input '{}' feeds a Generator port: pass the items as a JSON \
                         array (got: {v})",
                        input.name
                    )));
                };
                let taken = positions.taken.get(&input.name).copied().unwrap_or(0);
                let feed = crate::generator::GeneratorFeed::new(
                    input.name.clone(),
                    crate::liveness::no_liveness(),
                    None,
                    Box::new(|_| {}),
                    taken,
                    positions.drained.get(&input.name).cloned().unwrap_or_default(),
                    None,
                );
                for item in items.into_iter().skip(usize::try_from(taken).unwrap_or(usize::MAX)) {
                    feed.push(uuid::Uuid::new_v4(), std::sync::Arc::new(item))?;
                }
                feed.close(crate::generator::StreamEnd::Finished);
                let id = crate::generator::register_feed(&feed);
                feeds.0.push((id, feed));
                delivered.insert(input.name.clone(), crate::generator::generator_marker(id));
            }
        }
        // The same requiresScopes/requiresValues stamping the
        // production bag build applies, so the fake's open sees what
        // production's resolution would.
        crate::context::stamp_required_access(
            &input.name,
            input.requires_scopes.as_deref().unwrap_or_default(),
            input.requires_values.as_deref().unwrap_or_default(),
            &mut delivered,
        );
    }
    let spec_names = manifest.inputs.iter().map(|i| i.name.clone()).collect();
    // A rig run has no compiled node behind it, so the port order is the
    // manifest's declaration order, then the custom ports in the order
    // the case declared them (`rig.input_type`), standing in for the
    // compiler's written order, then any other delivered input. The
    // case's JSON object cannot carry the order itself: its keys are
    // sorted by name unless serde_json's `preserve_order` is on, and
    // turning that on for a test would change the map type of every
    // program built with the node.
    let mut order: Vec<String> = manifest.inputs.iter().map(|i| i.name.clone()).collect();
    for name in custom.iter().map(|(name, _)| name).chain(delivered.keys()) {
        if !order.iter().any(|n| n == name) {
            order.push(name.clone());
        }
    }
    let mut bag = ValueBag::inputs(delivered, spec_names, order);
    // The production bag reads the picker off the enrich-stamped widget;
    // a rig run has no enrich pass, so fill the same facts straight from
    // the manifest's recipe (the stamp's source).
    if let Some(spec) = &manifest.service {
        if let Some(input) = manifest.access_input() {
            bag.access_ports
                .insert(input.name.clone(), crate::context::AccessPort::from_recipe(spec));
        }
    }
    Ok((bag, feeds))
}

/// The generator-feed registrations one rig run installed. OWNS the
/// feeds (the registry keeps only a `Weak`, so these `Arc`s are what
/// keep the markers resolvable while the body runs) and unregisters
/// them on drop (every exit path, panics included), so the
/// process-wide feed registry never accumulates dead test feeds.
struct RegisteredFeeds(Vec<(uuid::Uuid, Arc<crate::generator::GeneratorFeed>)>);

impl Drop for RegisteredFeeds {
    fn drop(&mut self) {
        for (id, _) in self.0.drain(..) {
            crate::generator::unregister_feed(id);
        }
    }
}

/// The input ports a rig run declares: the metadata's own plus the
/// custom ones the test declared (`rig.input_type`).
fn declared_input_map(manifest: &NodeMetadata, custom: &[(String, WeftType)]) -> HashMap<String, WeftType> {
    let mut declared: HashMap<String, WeftType> = manifest
        .inputs
        .iter()
        .map(|i| (i.name.clone(), i.input_type.clone()))
        .collect();
    declared.extend(custom.iter().map(|(k, v)| (k.clone(), v.clone())));
    declared
}

/// Lay the output types a case declared over the node's own, each held
/// to what the compiler would let a program declare there
/// ([`NodeMetadata::output_declaration_fits`]; an added output needs a
/// node that takes them, and on a node whose added outputs read its
/// path's captures, a capture of the case's path typed as text), so a
/// case cannot test a type no program could give the port. An output
/// declared `File` for weft to store keeps, in the map the body reads, the
/// type the node sends, as in a program. Both rigs go through it.
fn declare_output_types(
    manifest: &NodeMetadata,
    config: &Value,
    outputs: &mut HashMap<String, WeftType>,
    declared: &HashMap<String, WeftType>,
    unread: HashSet<String>,
) -> WeftResult<Treated> {
    let own = outputs.iter().map(|(port, ty)| (port.as_str(), ty, declared.get(port).unwrap_or(ty), false));
    let added = declared.iter().filter(|(port, _)| !outputs.contains_key(*port)).map(|(port, ty)| (port.as_str(), ty, ty, true));
    let files = manifest.file_declarations(own.chain(added));
    let mut shapes: BTreeMap<String, OutputShape> =
        outputs.iter().filter_map(|(port, ty)| Some((port.clone(), manifest.output_shape(port, ty, None)?))).collect();
    for (port, ty) in declared {
        let fits = match outputs.get(port) {
            Some(current) => manifest.output_declaration_fits(port, current, ty).map(drop),
            None if manifest.features.can_add_output_ports => added_output_fits(manifest, config, port, ty),
            None => Err("but the node has no such output and takes no added ones".to_string()),
        };
        fits.map_err(|why| WeftError::NodeFailed(format!("the case declares output '{port}' as {ty}, {why}")))?;
        let shape = match outputs.get(port) {
            Some(current) => manifest.output_shape(port, current, Some(ty)),
            None => manifest.added_output_shape(ty),
        };
        let sends = match &shape {
            Some(OutputShape::StoredWhole(sends)) => sends.clone(),
            _ => ty.clone(),
        };
        outputs.insert(port.clone(), sends);
        shapes.extend(shape.map(|shape| (port.clone(), shape)));
    }
    Ok(Treated { shapes, files, unread })
}

/// What weft does with the outputs of the node under test, beside sending
/// them as they are.
struct Treated {
    /// Those not treated the default way.
    shapes: BTreeMap<String, OutputShape>,
    /// What a program may declare on those whose type does not tell.
    files: FileDeclarations,
    /// The outputs the case says nothing reads.
    unread: HashSet<String>,
}

impl Treated {
    fn is_read(&self, port: &str) -> bool {
        !self.unread.contains(port)
    }
}

/// An added output, held to the node's rule for its added ports: on a
/// node whose added outputs read its path's captures, the case's path
/// (the `claimsRoute.pathField` input) has to capture it as text.
fn added_output_fits(manifest: &NodeMetadata, config: &Value, port: &str, ty: &WeftType) -> Result<(), String> {
    let Some(claims) = manifest.claims_route.as_ref().filter(|c| c.captures_are_outputs) else {
        return Ok(());
    };
    let raw = config.get(&claims.path_field).and_then(Value::as_str).ok_or_else(|| {
        format!("but its added ports read the captures of '{}', which the case does not set", claims.path_field)
    })?;
    let pattern = crate::route::RoutePattern::parse(raw)?;
    match pattern.capture_port_problem(port, ty) {
        Some(problem) => Err(format!("which its path refuses: the case {problem}")),
        None => Ok(()),
    }
}

/// Every output port a run may emit on: the manifest's own, plus the
/// ones this node DERIVES from its config (a form's fields, a switch's
/// cases). `config` is the case's inputs, which is where a rig run
/// finds that config. Without the derived half, a node whose ports come
/// from its config could never emit in a test.
fn declared_output_map(manifest: &NodeMetadata, config: &Value) -> HashMap<String, WeftType> {
    let mut declared: HashMap<String, WeftType> = manifest
        .outputs
        .iter()
        .map(|o| (o.name.clone(), o.port_type.clone()))
        .collect();
    if let Some(ports_from_config) = &manifest.ports_from_config {
        let (_, outputs) = crate::node::derive_config_ports(config.get(&ports_from_config.field), ports_from_config);
        for port in outputs {
            declared.insert(port.name, port.port_type);
        }
    }
    declared
}

/// One RunContext for a rig run: throwaway identities, the
/// node's real type/label from its manifest.
fn test_context(
    manifest: &NodeMetadata,
    inputs: ValueBag,
    instance: Option<crate::instance::InstanceId>,
    run_id: crate::RunId,
    phase: crate::primitive::Phase,
    handle: Arc<dyn ContextHandle>,
) -> RunContext {
    RunContext::new(
        uuid::Uuid::new_v4(),
        NODE_UNDER_TEST_ID.to_string(),
        manifest.node_type.clone(),
        None,
        run_id,
        LoopFrames::default(),
        instance,
        inputs,
        phase,
        handle,
    )
    .marked_pure(manifest.features.pure)
}

/// The per-run output capture both rigs share: declared ports, the
/// one-emission-per-port rule (the production contract, enforced here
/// so a fake-passing node can't double-emit in production), and the
/// recorded values.
struct Capture {
    /// What the node sends on each output (what it reads as the output's
    /// type), and what weft does with it.
    declared: HashMap<String, WeftType>,
    treated: Treated,
    /// The output ports the case wired downstream.
    wired: HashSet<String>,
    /// The body's side of every bus it is a member of: its names leave
    /// when it returns, as the engine takes them off, and where it stands
    /// on each (from where it saved, on a run of it again).
    buses: Arc<crate::bus::FiringBuses>,
    outputs: Mutex<serde_json::Map<String, Value>>,
    /// Items emitted on `Generator[T]` ports, in order. Folded into
    /// `outputs` as one JSON array per port at outcome time, so a test
    /// asserts the whole yielded sequence with the plain
    /// `outcome.output(port)` read.
    stream_outputs: Mutex<HashMap<String, Vec<Value>>>,
    closed_ports: Mutex<Vec<String>>,
    /// The outputs sent and left out: too heavy, and nothing reads them.
    left_out: Mutex<HashSet<String>>,
}

impl Capture {
    fn new(declared: HashMap<String, WeftType>, treated: Treated, wired: HashSet<String>) -> Self {
        Self {
            declared,
            treated,
            wired,
            buses: Arc::default(),
            outputs: Mutex::new(Default::default()),
            stream_outputs: Mutex::new(HashMap::new()),
            closed_ports: Mutex::new(Vec::new()),
            left_out: Mutex::new(HashSet::new()),
        }
    }

    // `pulse_downstream` and `yield_downstream` capture identically:
    // the harness consumes every yield instantly, so a delivered yield
    // resolves at once and a plain one has nothing left un-taken.
    //
    // Gate order mirrors production's `pulse_downstream`: all ports
    // declared, then the runtime output-type check and the fit to a wire
    // (`crate::storage::fit`), then the one-emission-per-port claim
    // (generator ports accept repeats, but never past a close), so a
    // multi-fault emission errors on the same gate here and there. What
    // weft cuts or stores, it cuts or stores here too, through `handle`,
    // the rig's own.
    async fn pulse(&self, handle: &dyn ContextHandle, output: NodeOutput) -> WeftResult<()> {
        for port in output.outputs.keys().chain(output.left_out.keys()) {
            if !self.declared.contains_key(port) {
                return Err(WeftError::NodeFailed(format!(
                    "the node emitted on undeclared output port '{port}'; declare it in \
                     metadata.json's outputs list, or correct the port name in the body"
                )));
            }
        }
        // The same gate production applies: a value the port's
        // declared type does not accept fails THIS call and nothing
        // else. The port is left open, so a node that catches the
        // error can try the port again with something else, and
        // whatever the firing already sent stays sent. Generator ports
        // check each ITEM against the element type, again as
        // production does. Then the wire's own limit, with the very cut or
        // refusal the engine gives.
        // An open record drops the keys it does not declare, as there.
        let mut fitted = Vec::new();
        for (port, value) in output.outputs {
            if output.stored.contains(&port) {
                let file = crate::storage::fit::stored_by_node(NODE_UNDER_TEST_ID, &port, self.treated.shapes.get(&port), value)
                    .map_err(WeftError::NodeFailed)?;
                fitted.push((port, Fitted::Send(file, None)));
                continue;
            }
            let stream = self.declared[&port].as_generator().is_some();
            let declared = self.declared[&port].port_value_type();
            let value = declared.conform_value(value).map_err(|why| {
                WeftError::NodeFailed(format!(
                    "the node emitted a value on port '{port}' that its declared type \
                     '{declared}' does not accept ({why}); nothing was sent and the port is \
                     still open, so this emission can be retried with a value that fits"
                ))
            })?;
            let outlet = Outlet {
                node: NODE_UNDER_TEST_ID,
                port: &port,
                emits: declared,
                shape: self.treated.shapes.get(&port),
                stream,
                read: self.treated.is_read(&port),
                declarations: &self.treated.files,
            };
            let made = crate::storage::fit::fit_output(outlet, value).map_err(WeftError::NodeFailed)?;
            fitted.push((port, made));
        }
        for (port, bytes) in output.left_out {
            let weight = crate::storage::fit::left_out_by_node(NODE_UNDER_TEST_ID, &port, self.treated.is_read(&port), bytes)
                .map_err(WeftError::NodeFailed)?;
            fitted.push((port, Fitted::LeftOut(weight)));
        }
        self.claimable(fitted.iter().map(|(port, _)| port))?;
        let mut output = NodeOutput::new();
        let mut cuts = Vec::new();
        let mut left_out = Vec::new();
        for (port, made) in fitted {
            let value = match made {
                Fitted::Send(value, weight) => {
                    cuts.extend(weight.and_then(|weight| weight.said(NODE_UNDER_TEST_ID, &port)));
                    value
                }
                Fitted::Store(whole) => crate::storage::fit::store_whole(handle, &node_under_test(), &port, whole).await?,
                Fitted::LeftOut(weight) => {
                    cuts.extend(weight.said(NODE_UNDER_TEST_ID, &port));
                    left_out.push(port);
                    continue;
                }
            };
            output.outputs.insert(port, value);
        }
        self.record(output)?;
        // Claimed once every store landed, as the engine does: a send whose
        // store failed can be made again whole.
        self.left_out.lock().unwrap().extend(left_out);
        for cut in cuts {
            handle.log(LogLevel::Warn, cut).await?;
        }
        Ok(())
    }

    /// Whether the body may still send on each of `ports`.
    fn claimable<'p>(&self, ports: impl Iterator<Item = &'p String>) -> WeftResult<()> {
        let recorded = self.outputs.lock().unwrap();
        let closed = self.closed_ports.lock().unwrap();
        for port in ports {
            let is_generator = self.declared[port].as_generator().is_some();
            if closed.iter().any(|p| p == port) || (!is_generator && self.left_out.lock().unwrap().contains(port)) {
                return Err(WeftError::NodeFailed(if is_generator {
                    format!("the node yielded on stream port '{port}' after closing it")
                } else {
                    format!(
                        "the node touched output port '{port}' twice in one firing; each \
                         port can be emitted or closed at most once"
                    )
                }));
            }
            if !is_generator && recorded.contains_key(port) {
                return Err(WeftError::NodeFailed(format!(
                    "the node touched output port '{port}' twice in one firing; each port \
                     can be emitted or closed at most once"
                )));
            }
        }
        Ok(())
    }

    fn record(&self, output: NodeOutput) -> WeftResult<()> {
        // Asked again: a file stored in between gave another emission of
        // the same body time to take the port.
        self.claimable(output.outputs.keys())?;
        let mut recorded = self.outputs.lock().unwrap();
        let mut streams = self.stream_outputs.lock().unwrap();
        // No buffer-overrun check here, on purpose: production's cap
        // (`check_generator_buffer_cap`) counts UN-TAKEN items, and in
        // a node test the harness is the consumer and takes every
        // yield instantly, so that count is honestly always zero. A
        // lifetime counter would falsely fail any high-volume
        // fire-and-forget producer that runs fine behind a keeping-up
        // consumer. The overrun contract is pinned at the engine layer
        // instead (run_driver_tests/stream.rs, deterministic
        // gated-consumer constructions).
        for (port, value) in output.outputs {
            if self.declared[&port].as_generator().is_some() {
                streams.entry(port).or_default().push(value);
            } else {
                recorded.insert(port, value);
            }
        }
        Ok(())
    }

    fn close_port(&self, port: &str) -> WeftResult<()> {
        if !self.declared.contains_key(port) {
            return Err(WeftError::NodeFailed(format!(
                "the node closed undeclared output port '{port}'"
            )));
        }
        let recorded = self.outputs.lock().unwrap();
        let mut closed = self.closed_ports.lock().unwrap();
        // A generator port closes AFTER its yields (that IS the early
        // end-of-stream verb); only a second close is a bug. Every
        // other port keeps the one-touch rule.
        let is_generator = self.declared[port].as_generator().is_some();
        if closed.iter().any(|p| p == port)
            || (!is_generator && recorded.contains_key(port))
        {
            return Err(WeftError::NodeFailed(format!(
                "the node touched output port '{port}' twice in one firing; each port can \
                 be emitted or closed at most once (a stream port may yield then close once)"
            )));
        }
        closed.push(port.to_string());
        Ok(())
    }

    /// How many items the body yielded on its stream outputs this run.
    fn yielded(&self) -> u64 {
        self.stream_outputs.lock().unwrap().values().map(|items| items.len() as u64).sum()
    }

    /// Same ARGUMENT validation production applies (a declared
    /// generator output, a cap above zero). The cap itself is not
    /// enforced in a node test: the harness consumes every yield
    /// instantly, so nothing is ever un-taken (see `pulse`).
    fn set_max_buffered_items(&self, port: &str, items: usize) -> WeftResult<()> {
        if self.declared.get(port).is_none_or(|t| t.as_generator().is_none()) {
            return Err(WeftError::NodeFailed(format!(
                "set_max_buffered_items on '{port}', which is not a Generator output of \
                 this node"
            )));
        }
        if items == 0 {
            return Err(WeftError::NodeFailed(
                "set_max_buffered_items(0): a cap of 0 could never accept even the first \
                 item"
                    .to_string(),
            ));
        }
        Ok(())
    }

    fn into_outcome(self, result: WeftResult<()>) -> RigOutcome {
        let mut outputs = self.outputs.into_inner().unwrap();
        let mut streams = self.stream_outputs.into_inner().unwrap();
        let closed_ports = self.closed_ports.into_inner().unwrap();
        // A stream is open once something went out on it (a bus's marker,
        // a generator's first item) and it was not closed since, as the
        // engine reads it off the firing's record.
        let opened_a_stream = self.declared.iter().any(|(port, ty)| {
            ty.opens_a_stream()
                && (outputs.contains_key(port) || streams.get(port).is_some_and(|items| !items.is_empty()))
                && !closed_ports.contains(port)
        });
        // The runtime's catch, decided by the same function the engine
        // reads: a caught failure lands on `_error` and the firing ends
        // well, so a node's test of its caught path tests what runs.
        let result = match result {
            Err(error) => match crate::context::caught_failure(
                crate::context::catchable_message(&error),
                opened_a_stream,
                self.wired.contains(crate::context::ERROR_PORT),
            ) {
                Some(message) => {
                    outputs.insert(crate::context::ERROR_PORT.to_string(), Value::String(message));
                    Ok(())
                }
                None => Err(error),
            },
            ok => ok,
        };
        // EVERY declared generator output lands in the outcome as one
        // array, a stream that yielded nothing included: a test asserts
        // the whole yielded sequence, and "no entry" would make an
        // empty stream indistinguishable from a port that isn't one.
        for (port, ty) in &self.declared {
            if ty.as_generator().is_some() {
                outputs.insert(port.clone(), Value::Array(streams.remove(port).unwrap_or_default()));
            }
        }
        RigOutcome {
            result,
            outputs,
            closed_ports,
            infra_spec: None,
            run_id: None,
        }
    }
}

/// The capturing handle of a finished run, whichever rig produced it.
/// Exists to unwrap the `Arc` back into the owned capture (the run is
/// over; the ctx and every clone of the handle are dropped).
enum CaptureBox {
    Fake(Arc<TestHandle>),
    Live(Arc<CapturingHandle>),
}

impl CaptureBox {
    fn into_outcome(self, result: WeftResult<()>) -> RigOutcome {
        // The body is done: its names leave its buses with how it
        // returned, as the engine takes them off, so a reader under test
        // reads the same end.
        if let Some(end) = crate::bus::body_end(&result) {
            match &self {
                Self::Fake(handle) => handle.leave_buses(end),
                Self::Live(handle) => handle.leave_buses(end),
            }
        }
        fn unwrap_capture<T>(handle: Arc<T>, capture: impl FnOnce(T) -> Capture) -> Capture {
            match Arc::try_unwrap(handle) {
                Ok(h) => capture(h),
                Err(_) => panic!(
                    "the node's body leaked its RunContext past its own return (a \
                     spawned task holding ctx?); a node must not outlive its firing"
                ),
            }
        }
        match self {
            Self::Fake(handle) => {
                unwrap_capture(handle, |h| h.capture).into_outcome(result)
            }
            Self::Live(handle) => unwrap_capture(handle, |h| h.capture).into_outcome(result),
        }
    }
}

/// Error text for a capability the fake does not support yet. One
/// phrasing everywhere so the gap reads as the rig's, not the node's.
fn unsupported(what: &str) -> WeftError {
    WeftError::Config(format!(
        "the fake rig does not support {what} yet; add it to weft-core's node_test module \
         or cover this path with a live test"
    ))
}

/// The fake `ContextHandle`: routes every capability to the rig's
/// shared state. Shipped (not `#[cfg(test)]`): the per-package test
/// binary is a real artifact.
struct TestHandle {
    state: Arc<FakeState>,
    /// The run this body belongs to (`ctx.run_id`): who receives an
    /// upload.
    run_id: crate::RunId,
    capture: Capture,
    declared_inputs: HashMap<String, WeftType>,
    wake: Option<Value>,
    /// The service this node declares it publishes a connection to
    /// (`publishes` in its metadata), so the fake answers exactly what
    /// production does: the service comes from the declaration, never
    /// from the body.
    publishes: Option<String>,
    /// Which firing this body is to the rig ([`FakeState::kept`]).
    body_key: String,
    /// The state the body saved on an earlier run of it, what `ctx.keep`
    /// hands back.
    saved: Option<SavedState>,
    /// `ctx.keep` was called: a second call is refused, as in a run.
    kept_once: AtomicBool,
    /// The wait and program-call numbers, from where the body saved them.
    counters: Mutex<Counters>,
    /// Where the body is among its pause points, from the line its last
    /// run paused at (`crate::context::Places`).
    places: crate::context::Places,
    /// The number of the wait the body is pausing in
    /// ([`FakeRig::signal_paused`]): its save keeps that number for the
    /// run again to wait under.
    wait_in_flight: Mutex<Option<u32>>,
    /// The waiting helper the last run paused in, handed once to the helper
    /// this run comes back into (`crate::context::Kept::follow`).
    resumed_helper: Mutex<Option<crate::run::saved::PausedHelper>>,
    /// The body's stream inputs, whose takes its saved positions carry.
    feeds: Vec<Arc<crate::generator::GeneratorFeed>>,
    /// How many items it yielded on an earlier run, before this one's.
    yielded_before: u64,
    /// What this firing was last handed for each connection it opened, by
    /// service. A renewal is held to it as production holds one (the
    /// engine's `handed`, the store's compare): none means the node never
    /// opened the connection in this firing, a stored value that differs
    /// means another renewal changed it since.
    handed: Mutex<HashMap<String, BTreeMap<String, String>>>,
}

impl TestHandle {
    fn kept(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, KeptBody>> {
        self.state.kept.lock().unwrap()
    }

    /// The service the node under test declares it publishes, or the
    /// same refusal production gives a node that declares none.
    fn published_service(&self) -> WeftResult<String> {
        self.publishes.clone().ok_or_else(|| {
            WeftError::Config(
                "this node hands out a connection to a service it runs, but its metadata \
                 does not say which: add `\"publishes\": \"<service>\"` to it"
                    .to_string(),
            )
        })
    }
}

#[async_trait::async_trait]
impl ContextHandle for TestHandle {
    fn plain_http(&self) -> reqwest_middleware::ClientWithMiddleware {
        // `ctx.http()` and a connection-less `ctx.client(None)` answer
        // from the same canned routes as rig-opened connections: a
        // fake run can NEVER reach the real network.
        self.state.canned_client()
    }

    fn effects(&self) -> Option<Arc<crate::retry::Effects>> {
        self.state.effects.lock().unwrap().clone()
    }

    async fn keep_state(&self, initial: Value) -> WeftResult<Value> {
        if self.kept_once.swap(true, Ordering::SeqCst) {
            return Err(crate::context::kept_twice());
        }
        Ok(self.saved.as_ref().map_or(initial, |saved| saved.state.clone()))
    }

    /// A save is where the body stands, except the one a pause makes
    /// ([`FakeRig::signal_paused`]): its wait takes the same number again.
    async fn save_state(&self, state: Value, at: crate::context::SaveAt) -> WeftResult<()> {
        if self.state.crash_at_save.swap(false, Ordering::SeqCst) {
            self.kept().entry(self.body_key.clone()).or_default().run_id = Some(self.run_id);
            return Err(WeftError::Runtime(anyhow::anyhow!(
                "the rig crashed the worker at this save (FakeRig::crash_at_next_save): it never landed"
            )));
        }
        let mut counters = *self.counters.lock().unwrap();
        let helper = match at {
            crate::context::SaveAt::Pausing { helper } => {
                // As production pauses a firing: its streams taking no
                // end, its wait numbered again (its names stay on its
                // buses, which only its body returning takes off).
                self.feeds.iter().for_each(|feed| feed.pause());
                if let Some(number) = *self.wait_in_flight.lock().unwrap() {
                    counters.waits = number;
                }
                helper
            }
            crate::context::SaveAt::Here => None,
        };
        let streams = crate::generator::GeneratorFeed::saved_of(&self.feeds);
        let saved = SavedState {
            state,
            positions: Positions {
                buses: self.capture.buses.positions(),
                taken: streams.taken,
                ended: streams.ended,
                drained: streams.drained,
                yielded: self.yielded_before + self.capture.yielded(),
            },
            counters,
            helper,
        };
        let mut kept = self.kept();
        let kept = kept.entry(self.body_key.clone()).or_default();
        kept.saved = Some(saved);
        kept.run_id = Some(self.run_id);
        Ok(())
    }

    fn resumed_helper(&self) -> Option<crate::run::saved::PausedHelper> {
        self.resumed_helper.lock().unwrap().take()
    }

    /// A wait, numbered on from the firing's saved counters as production
    /// numbers it, taking the next answer the test queued: an ending, or a
    /// pause there ([`FakeRig::signal_paused`]), whose save keeps this
    /// wait's number for the run again to wait under.
    async fn wait(&self, spec: SignalSpec) -> WeftResult<Value> {
        let number = {
            let mut counters = self.counters.lock().unwrap();
            counters.waits += 1;
            counters.waits - 1
        };
        // Record the ATTEMPT before popping, so a test can see a wait that
        // found no queued answer (otherwise "waited on nothing" and "never
        // waited" would look the same).
        self.state.awaited_signals.lock().unwrap().push(spec.clone());
        let ended = self.state.signals.lock().unwrap().pop_front().ok_or_else(|| {
            WeftError::Config(format!(
                "the node waited on a '{}' signal but the test declared no answer for it; \
                 queue one with rig.signal(json!(..)) before rig.run(..)",
                spec.kind
            ))
        })?;
        match ended {
            CannedWait::Ends(AwaitEnd::Answered { value }) => Ok(value),
            CannedWait::Ends(AwaitEnd::GaveUp { error }) => Err(WeftError::WaitGaveUp(error)),
            CannedWait::Ends(AwaitEnd::Skipped) => Err(crate::primitive::wait_skipped()),
            CannedWait::Pauses => {
                *self.wait_in_flight.lock().unwrap() = Some(number);
                Err(WeftError::Suspended { token: Some(format!("rig-{}-{number}", spec.kind)) })
            }
        }
    }

    fn places(&self) -> &crate::context::Places {
        &self.places
    }

    async fn register_signal(&self, spec: SignalSpec, port_snapshot: Value) -> WeftResult<()> {
        self.state
            .registered_signals
            .lock()
            .unwrap()
            .push((spec, port_snapshot));
        Ok(())
    }

    fn own_infra(
        &self,
        name: &str,
        _instance: Option<&crate::instance::InstanceId>,
    ) -> WeftResult<crate::infra::InfraHandle> {
        // The node under test has one shared copy of its infra here.
        Ok(crate::infra::InfraHandle::new(NODE_UNDER_TEST_ID, name, None))
    }

    fn shared(&self) -> Arc<crate::shared::Shared> {
        self.state.shared.clone()
    }

    async fn endpoint_address(
        &self,
        infra: &crate::infra::InfraHandle,
    ) -> WeftResult<crate::infra::EndpointAddress> {
        let key = (infra.place().to_string(), infra.endpoint().to_string());
        let url = self.state.endpoints.lock().unwrap().get(&key).cloned().ok_or_else(|| {
            let (place, name) = &key;
            WeftError::Config(if place == NODE_UNDER_TEST_ID {
                format!(
                    "the node asked for its '{name}' endpoint but the test declared no address \
                     for it; declare one with rig.declare_endpoint(\"{name}\", \"http://..\") \
                     before rig.run(..)"
                )
            } else {
                format!(
                    "the node asked for the '{name}' endpoint of '{place}' but the test declared \
                     no address for it; declare one with rig.declare_infra(\"{place}\", \"{name}\", \
                     \"http://..\") before rig.run(..)"
                )
            })
        })?;
        let public_url = self.state.public_urls.lock().unwrap().get(&key).cloned();
        Ok(crate::infra::EndpointAddress { url, public_url })
    }

    async fn endpoint_call(
        &self,
        url: &str,
        method: EndpointMethod,
        path: &str,
        body: Option<Value>,
    ) -> WeftResult<Value> {
        // Which endpoint this URL belongs to. Production builds the
        // request from the base address, so a node calling the wrong
        // one of its endpoints reaches a different service; recording
        // the name is what lets a test see that.
        let key = self
            .state
            .endpoints
            .lock()
            .unwrap()
            .iter()
            .find(|(_, declared)| declared.as_str() == url)
            .map(|(key, _)| key.clone())
            .unwrap_or_else(|| (url.to_string(), url.to_string()));
        let (place, endpoint) = key.clone();
        self.state.endpoint_calls.lock().unwrap().push(EndpointCall {
            place: place.clone(),
            endpoint: endpoint.clone(),
            method,
            path: path.to_string(),
            body,
        });
        self.state.press_stop_if_due();
        let answer = self
            .state
            .endpoint_answers
            .lock()
            .unwrap()
            .get_mut(&(key, method, path.to_string()))
            .and_then(Answers::next);
        match answer {
            Some(CannedAnswer::Body(v)) => Ok(v),
            // Worded exactly as production words it, so a node that
            // matches on a refusal is tested against the real text.
            // SYNC: refusal wording <-> crates/weft-engine/src/context.rs endpoint_call
            Some(CannedAnswer::Refusal { status, body }) => Err(crate::retry::failed_answer(
                http::StatusCode::from_u16(status).map_err(|e| WeftError::Config(format!("the rig refuses an endpoint call with {status}: {e}")))?,
                &http::HeaderMap::new(),
                &body,
                false,
                format!("endpoint_call {url}{path} returned {status}: {body}"),
                |message| WeftError::Runtime(anyhow::anyhow!(message)),
            )),
            None if place == NODE_UNDER_TEST_ID => Err(WeftError::Config(format!(
                "the node called {method:?} {path} on its '{endpoint}' endpoint but the \
                 test has no answer left for it; declare one with rig.answer_endpoint(..) \
                 per expected call, before rig.run(..)"
            ))),
            None => Err(WeftError::Config(format!(
                "the node called {method:?} {path} on the '{endpoint}' endpoint of '{place}' \
                 but the test has no answer left for it; declare one with rig.answer_infra(..) \
                 per expected call, before rig.run(..)"
            ))),
        }
    }

    /// Publishing in the fake rig writes the values into the same map
    /// `open_connection` reads, so a node that publishes and then opens
    /// what it published behaves as it does in production. The service
    /// comes from the node's own `publishes` declaration, exactly as it
    /// does in a real run, so a node that declares nothing fails here
    /// the same way. The publish passes the store's own check
    /// ([`FakeState::publish`]), refused the way a real one is, stored as
    /// it stores it, and answered with the identity it resolves.
    async fn publish_access(&self, values: BTreeMap<String, String>) -> WeftResult<Access> {
        let service = self.published_service()?;
        let identity = self.state.publish(&service, values)?;
        Ok(Access::new("fake-connection", service, identity))
    }

    fn keep_secret(&self, value: Value) -> WeftResult<crate::secret::SecretId> {
        let id = crate::secret::SecretId::mint();
        self.state.secrets.lock().unwrap().insert(id, value);
        Ok(id)
    }

    async fn reveal_secret(&self, id: crate::secret::SecretId) -> WeftResult<Value> {
        self.state.secrets.lock().unwrap().get(&id).cloned().ok_or_else(|| {
            WeftError::Type(format!("secret {id} is no secret of this run: hand the node one made with `rig.secret(..)`"))
        })
    }

    /// Checked like production, and owed once however often the body
    /// registers it.
    async fn after_node(&self, call: crate::signal::CancelCall, access: Option<crate::primitive::AccessRef>) -> WeftResult<()> {
        call.validate().map_err(|why| WeftError::Input(format!("node '{NODE_UNDER_TEST_ID}': {why}")))?;
        let mut owed = self.state.owed_calls.lock().unwrap();
        if !owed.iter().any(|(c, a)| *c == call && *a == access) {
            owed.push((call, access));
        }
        Ok(())
    }

    async fn published_access(&self) -> WeftResult<Option<Access>> {
        let service = self.published_service()?;
        let identity = self.state.published.lock().unwrap().get(&service).cloned();
        Ok(identity.map(|identity| Access::new("fake-connection", service, identity)))
    }

    async fn open_connection(
        &self,
        access: &Access,
        _window: std::time::Duration,
    ) -> WeftResult<OpenedConnection> {
        let service = access.service();
        let values = self
            .state
            .connection_values
            .lock()
            .unwrap()
            .get(service)
            .cloned()
            .unwrap_or_default();
        // The consuming input's required stored values are data the
        // node will read, so a missing one always fails loud, exactly
        // like production's resolution-time check.
        for name in access.required_values() {
            if !values.contains_key(name) {
                return Err(WeftError::Config(format!(
                    "the '{service}' connection stores no value '{name}' but this node's \
                     access input requires it; declare it with \
                     rig.connection_value(\"{service}\", \"{name}\", ...) before the run"
                )));
            }
        }
        // Required permissions are only checkable against a DECLARED
        // granted set; a service with no declaration skips the check.
        if let Some(granted) = self.state.connection_permissions.lock().unwrap().get(service) {
            for permission in access.required_permissions() {
                if !granted.contains(permission) {
                    return Err(WeftError::Config(format!(
                        "the '{service}' connection lacks permission '{permission}' but \
                         this node's access input requires it; grant it with \
                         rig.connection_permissions(\"{service}\", &[...]) before the run"
                    )));
                }
            }
        }
        let client = self.state.connection_client(service, &values)?;
        let way = self.state.connection_ways.lock().unwrap().get(service).cloned();
        self.handed.lock().unwrap().insert(service.to_string(), values.clone());
        Ok(OpenedConnection::assemble(
            service,
            values,
            Vec::new(),
            None,
            CredentialOwner::Author,
            way,
            client,
            Arc::new(NoFakeSocket),
            (self.state.private_hosts.clone(), self.state.typed_by(service)),
        ))
    }

    /// Renews as the store does: only what this firing was handed (it
    /// opened the connection first), and only while the connection still
    /// holds it; a connection another renewal changed since hands what it
    /// holds now, and nothing reaches the provider. A renewal lays the
    /// declared values over the stored ones ([`FakeRig::connection_renewal`])
    /// and counts; a connection with none declared cannot be renewed.
    async fn renew_connection(&self, access: &Access, window: std::time::Duration) -> WeftResult<OpenedConnection> {
        let service = access.service();
        let Some(handed) = self.handed.lock().unwrap().get(service).cloned() else {
            return Err(WeftError::NodeFailed(crate::access::renew_without_open(service)));
        };
        {
            let mut stored = self.state.connection_values.lock().unwrap();
            let held = stored.entry(service.to_string()).or_default();
            if *held == handed {
                match self.state.connection_renewals.lock().unwrap().get(service) {
                    Some(Ok(renewed)) => {
                        held.extend(renewed.clone());
                        *self.state.connection_renewed.lock().unwrap().entry(service.to_string()).or_default() += 1;
                    }
                    Some(Err(why)) => {
                        return Err(WeftError::NodeFailed(format!(
                            "renew the '{service}' connection: the '{service}' access needs reconnecting: {why}"
                        )))
                    }
                    None => {
                        return Err(WeftError::Config(format!(
                            "the node renewed the '{service}' connection, but the test declares no renewal for it, so \
                             it stands for one weft cannot renew; declare one with rig.connection_renewal(\"{service}\", ...)"
                        )))
                    }
                }
            }
        }
        self.open_connection(access, window).await
    }

    async fn log(&self, level: LogLevel, message: String) -> WeftResult<()> {
        self.state.logs.lock().unwrap().push((level, message));
        Ok(())
    }

    async fn tag_run(&self, tags: Vec<String>) -> WeftResult<()> {
        self.state.run_tags.lock().unwrap().push(tags);
        Ok(())
    }

    async fn stop_tagged(&self, tag: String, stop_self: crate::tag::StopSelf) -> WeftResult<()> {
        self.state.stops.lock().unwrap().push((tag, stop_self));
        Ok(())
    }

    async fn program_call(
        &self,
        call: crate::program::ProgramCall,
        stop_self: crate::tag::StopSelf,
        _project: Option<uuid::Uuid>,
    ) -> WeftResult<Value> {
        use crate::program::{infra::InfraCall, instances::InstanceCall, triggers::TriggerCall, ProgramCall};
        self.counters.lock().unwrap().program_calls += 1;
        let name = call.name();
        // A call that only acts, left unanswered by the test, answers the
        // way the runtime answers one it carried out: a start is queued, a
        // copy taken down, a change of values set nothing up again, an
        // event sent starts a run of some id.
        let unanswered = match call {
            ProgramCall::Infra(InfraCall::Start { .. }) => serde_json::to_value(crate::program::InfraStartAnswer::Started),
            ProgramCall::Infra(InfraCall::Stop { .. } | InfraCall::Terminate { .. }) => {
                serde_json::to_value(crate::program::InfraDownAnswer::TakenDown)
            }
            ProgramCall::Instances(InstanceCall::ValuesChange { .. } | InstanceCall::ValuesForget { .. }) => {
                serde_json::to_value(crate::instance_door::ValuesChanged::default())
            }
            ProgramCall::Instances(InstanceCall::SendsForget { .. }) => serde_json::to_value(crate::program::triggers::SendsForgotten::default()),
            ProgramCall::Triggers(TriggerCall::Send { .. } | TriggerCall::SendAt { .. }) => {
                serde_json::to_value(crate::program::triggers::Sent { run_id: uuid::Uuid::new_v4() })
            }
            _ => Ok(serde_json::json!({})),
        }
        .expect("a program call answer serializes");
        let acts_only = matches!(
            call,
            ProgramCall::Infra(InfraCall::Start { .. } | InfraCall::Stop { .. } | InfraCall::Terminate { .. })
                | ProgramCall::Triggers(
                    TriggerCall::Activate { .. } | TriggerCall::Deactivate { .. } | TriggerCall::Send { .. } | TriggerCall::SendAt { .. }
                )
                | ProgramCall::Instances(InstanceCall::ValuesChange { .. } | InstanceCall::ValuesForget { .. } | InstanceCall::SendsForget { .. })
        );
        self.state.program_calls.lock().unwrap().push((call, stop_self));
        if let Some(answer) = self.state.program_answers.lock().unwrap().get_mut(name).and_then(VecDeque::pop_front) {
            return Ok(answer);
        }
        if acts_only {
            return Ok(unanswered);
        }
        Err(WeftError::Config(format!(
            "the node called {name}, and the test declared no answer for it: \
             rig.answer_program_call(\"{name}\", ..) before the run"
        )))
    }

    async fn mint_instance_token(
        &self,
        instance: &crate::instance::InstanceId,
        expires_in_secs: u64,
        _displays: bool,
        project: Option<uuid::Uuid>,
    ) -> WeftResult<crate::program::MintedInstanceToken> {
        // Derived from where the mint is made, as production derives it:
        // a body minting again under the same number mints the same id.
        let number = {
            let mut counters = self.counters.lock().unwrap();
            let n = counters.program_calls;
            counters.program_calls += 1;
            n
        };
        let id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, format!("node-test/{}/{number}", self.body_key).as_bytes());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before unix epoch")
            .as_secs();
        let expires_at_unix = crate::signal_token::expiry_at(now, expires_in_secs).map_err(WeftError::Config)?;
        let mut minted = self.state.minted_tokens.lock().unwrap();
        minted.push(MintedToken { instance: instance.clone(), expires_in_secs, id, project });
        Ok(crate::program::MintedInstanceToken { id, token: format!("wft-test-token-{}", minted.len()), expires_at_unix })
    }

    fn cancellation(&self) -> Arc<CancellationFlag> {
        self.state.cancellation.clone()
    }

    fn declared_output_ports(&self) -> &HashMap<String, WeftType> {
        &self.capture.declared
    }

    fn stores_whole(&self, port: &str) -> bool {
        matches!(self.capture.treated.shapes.get(port), Some(OutputShape::StoredWhole(_)))
    }

    fn declared_input_ports(&self) -> &HashMap<String, WeftType> {
        &self.declared_inputs
    }

    fn wired_output_ports(&self) -> &HashSet<String> {
        &self.capture.wired
    }

    fn is_output_read(&self, port: &str) -> bool {
        self.capture.treated.is_read(port)
    }

    fn leave_buses(&self, end: crate::bus::StreamEnd) {
        // The body's names, on the buses the rig holds.
        let buses = self.state.buses.lock().unwrap().values().map(|bus| bus.inner_arc()).collect::<Vec<_>>();
        self.capture.buses.leave(&node_under_test(), end, |id| buses.iter().find(|bus| bus.id() == id).cloned())
    }

    async fn pulse_downstream(&self, output: NodeOutput, _delivery: crate::context::Delivery) -> WeftResult<()> {
        // No downstream graph in a rig run: the harness is the
        // consumer and takes every yield instantly, so a delivery-
        // waiting emission resolves immediately and a plain one leaves
        // nothing un-taken.
        self.capture.pulse(self, output).await
    }

    fn set_max_buffered_items(&self, port: &str, items: usize) -> WeftResult<()> {
        self.capture.set_max_buffered_items(port, items)
    }

    async fn close_port(&self, port: &str) -> WeftResult<()> {
        self.capture.close_port(port)
    }

    fn create_bus(
        &self,
        port: &str,
        opts: crate::bus::BusOptions,
    ) -> WeftResult<(crate::bus::BusHandle, Value)> {
        // A run of the body again creating its bus on a port while the
        // one it created there is still open (its last run paused) gets
        // that bus, as production does after a pause; one that closed went
        // with its run, so a new run of the body opens a new one.
        let key = (self.body_key.clone(), port.to_string());
        let kept = self.state.created_buses.lock().unwrap().get(&key).cloned();
        if let Some(marker) = kept {
            let existing = self.bus(&serde_json::from_str(&marker).expect("a kept marker reads back"))?;
            if !existing.is_closed() {
                let marker = existing.marker();
                return Ok((existing, marker));
            }
        }
        // The REAL in-process bus, held in the rig's registry so the
        // marker resolves back (`ctx.bus`, and the test's own
        // `rig.bus` read after the run), the body's own handle carrying
        // where the body stands on it.
        let handle = crate::bus::BusHandle::create_with_engine(
            opts,
            crate::liveness::no_liveness(),
            std::sync::Weak::new(),
            Some(node_under_test()),
            Some(self.capture.buses.clone()),
        )
        .map_err(|e| WeftError::NodeFailed(format!("create bus: {e}")))?;
        let marker = handle.marker();
        self.state
            .buses
            .lock()
            .unwrap()
            .insert(marker.to_string(), handle.new_handle());
        self.state.created_buses.lock().unwrap().insert(key, marker.to_string());
        Ok((handle, marker))
    }

    /// The body's handle on the bus behind `marker`, carrying where it
    /// stands on it (so a run of it again reads on from where it saved).
    fn bus(&self, marker: &Value) -> WeftResult<crate::bus::BusHandle> {
        self.state
            .buses
            .lock()
            .unwrap()
            .get(&marker.to_string())
            .map(|h| crate::bus::BusHandle::from_inner(h.inner_arc(), Some(node_under_test()), Some(self.capture.buses.clone())))
            .ok_or_else(|| {
                WeftError::NodeFailed(
                    "no bus behind this marker (the run never opened one)".to_string(),
                )
            })
    }

    async fn storage_put(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        data: crate::storage::ByteStream,
        mime_type: &str,
        filename: &str,
        keep: Option<crate::storage::KeepTtl>,
        _declared_size: Option<u64>,
    ) -> WeftResult<Value> {
        // Refused before a byte is read, as the store refuses it.
        let scope = self.state.resolve_scope(scope)?;
        if keep.is_some() && scope == crate::storage::StorageScope::Asset {
            return Err(WeftError::NodeFailed(
                "an asset's lifetime follows the source that references it; it takes no keep".into(),
            ));
        }
        let bytes = crate::storage::collect_stream(data)
            .await
            .map_err(|e| WeftError::NodeFailed(format!("fake storage put: {e}")))?;
        if let Some(stored) = identity.and_then(|identity| self.state.identified(&scope, identity)) {
            return Ok(stored);
        }
        let identity_key = identity.map(|i| (scope.clone(), i.to_string()));
        let key = self.state.mint_storage_key(&scope, filename);
        // As the store records it: the deadline applies in every scope.
        let meta = crate::storage::StoredFileMeta {
            key: key.clone(),
            mime_type: mime_type.to_string(),
            size_bytes: bytes.len() as u64,
            filename: filename.to_string(),
            expires_at_unix: None,
            keep_ttl_secs: keep.and_then(crate::storage::KeepTtl::secs),
            created_at_unix: 0,
            version: crate::storage::FIRST_FILE_VERSION,
        };
        let stored = crate::storage::StoredFile::from(&meta);
        if let Some(identity_key) = identity_key {
            self.state.identities.lock().unwrap().push((identity_key, meta.key.clone()));
        }
        self.state
            .storage
            .lock()
            .unwrap()
            .insert(meta.key.clone(), StoredEntry { scope, meta, bytes });
        Ok(stored.to_value())
    }

    async fn storage_put_from_url(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        url: &str,
        mime: Option<&str>,
        filename: Option<&str>,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        // An identified fetch the fake already holds costs no request,
        // like production: the canned route is not even consulted, so
        // a test can count requests to prove a second ask pulled nothing.
        let resolved = self.state.resolve_scope(scope)?;
        if let Some(stored) = identity.and_then(|identity| self.state.identified(&resolved, identity)) {
            return Ok(stored);
        }
        // Answered from the SAME canned routes every other fake call
        // uses, so a fetch stays offline: declare the URL's route with
        // `rig.respond*` and the "download" lands in fake storage. The
        // fetch itself is production's (`crate::storage::fetch_url`), so
        // the type, the name and a refusal read as they do for real.
        let fetched = crate::storage::fetch_url(&self.state.canned_client(), url, mime, filename).await?;
        self.storage_put(scope, identity, fetched.bytes, &fetched.mime_type, &fetched.filename, keep, None)
            .await
    }

    async fn storage_get(
        &self,
        key: &str,
        range: Option<crate::storage::ByteRange>,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
        let store = self.state.storage.lock().unwrap();
        let entry = store.get(key).ok_or_else(|| {
            crate::storage::file_gone(&crate::storage::gone_message(key))
        })?;
        let bytes = match range {
            None => entry.bytes.clone(),
            Some(range) => {
                let len = entry.bytes.len() as u64;
                if range.start >= len {
                    return Err(WeftError::NodeFailed(format!(
                        "fake storage: the range starts at byte {}, and '{key}' holds {len} bytes",
                        range.start
                    )));
                }
                let end = range.end.map_or(len, |end| len.min(end)).max(range.start);
                entry.bytes.slice(range.start as usize..end as usize)
            }
        };
        Ok((entry.meta.clone(), crate::storage::bytes_stream(bytes)))
    }

    async fn storage_get_url(
        &self,
        url: &str,
        declared_mime: &str,
        declared_filename: &str,
        declared_size: u64,
        range: Option<crate::storage::ByteRange>,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
        // Production's read (`crate::storage::read_url`) over the canned
        // routes: declare the URL's route with `rig.respond*` and a
        // URL-backed file reads offline, ranges and redirects included.
        crate::storage::read_url(&self.state.canned_client(), url, declared_mime, declared_filename, declared_size, range).await
    }

    async fn storage_delete(&self, key: &str) -> WeftResult<()> {
        match self.state.storage.lock().unwrap().remove(key) {
            Some(_) => {
                self.state.identities.lock().unwrap().retain(|(_, minted)| minted != key);
                Ok(())
            }
            None => Err(crate::storage::file_gone(&crate::storage::gone_message(key))),
        }
    }

    async fn storage_list(
        &self,
        scope: &crate::storage::StorageScope,
    ) -> WeftResult<Vec<crate::storage::StoredFileMeta>> {
        self.state.files_in(scope)
    }

    async fn storage_replace(
        &self,
        key: &str,
        expected_version: Option<u64>,
        data: crate::storage::ByteStream,
        _declared_size: Option<u64>,
    ) -> WeftResult<crate::storage::ReplaceOutcome> {
        let bytes = crate::storage::collect_stream(data)
            .await
            .map_err(|e| WeftError::NodeFailed(format!("fake storage replace: {e}")))?;
        let mut store = self.state.storage.lock().unwrap();
        let entry = store.get_mut(key).ok_or_else(|| {
            crate::storage::file_gone(&crate::storage::gone_message(key))
        })?;
        if entry.scope == crate::storage::StorageScope::Asset {
            return Err(WeftError::NodeFailed(
                "an asset is managed by the pre-build asset sync; node code never replaces one".into(),
            ));
        }
        // The fake writes in one step, so no write is ever in flight
        // (never `Busy`); the version check is the store's.
        if expected_version.is_some_and(|v| v != entry.meta.version) {
            return Ok(crate::storage::ReplaceOutcome::Stale);
        }
        // Same key, scope, name, type and lifetime; new content, size
        // and version.
        entry.meta.size_bytes = bytes.len() as u64;
        entry.meta.version += 1;
        entry.bytes = bytes;
        Ok(crate::storage::ReplaceOutcome::Replaced(crate::storage::StoredFile::from(&entry.meta)))
    }

    async fn record_file_edit(&self, edit: crate::storage::FileEdit) -> WeftResult<()> {
        self.state.file_edits.lock().unwrap().push(edit);
        Ok(())
    }

    async fn storage_keep(&self, key: &str, ttl: crate::storage::KeepTtl) -> WeftResult<()> {
        match self.state.storage.lock().unwrap().get_mut(key) {
            Some(entry) => {
                if entry.scope == crate::storage::StorageScope::Asset {
                    return Err(WeftError::NodeFailed(
                        "an asset's lifetime follows the source that references it; it takes no keep".into(),
                    ));
                }
                entry.meta.keep_ttl_secs = ttl.secs();
                Ok(())
            }
            None => Err(crate::storage::file_gone(&crate::storage::gone_message(key))),
        }
    }

    /// A link to a file the fake stores: one straight to the fake
    /// store for node code, one under [`FAKE_CONTAINER_BASE`] for the
    /// project's containers, one under [`FAKE_LINK_BASE`] for the outside,
    /// public only once the test said so (`FakeRig::public_links`). A
    /// lifetime past seven days is refused, as the real store refuses it.
    async fn storage_link(
        &self,
        key: &str,
        ttl_secs: Option<u64>,
        reach: crate::storage::LinkReach,
    ) -> WeftResult<crate::storage::LinkAnswer> {
        let file = self
            .state
            .storage
            .lock()
            .unwrap()
            .get(key)
            .map(|entry| entry.meta.clone())
            .ok_or_else(|| crate::storage::file_gone(&crate::storage::gone_message(key)))?;
        let ttl = crate::storage::checked_link_secs(ttl_secs.unwrap_or(crate::storage::DEFAULT_LINK_SECS))
            .map_err(WeftError::NodeFailed)?;
        let link = match reach {
            crate::storage::LinkReach::Internal => crate::storage::FileLink { url: format!("{FAKE_STORE_BASE}/{key}?ttl={ttl}"), public: false },
            crate::storage::LinkReach::Container => {
                crate::storage::FileLink { url: format!("{FAKE_CONTAINER_BASE}/files/{key}?ttl={ttl}"), public: false }
            }
            crate::storage::LinkReach::External => crate::storage::FileLink {
                url: format!("{FAKE_LINK_BASE}/files/{key}?ttl={ttl}"),
                public: self.state.public_links.load(Ordering::SeqCst),
            },
        };
        Ok(crate::storage::LinkAnswer { link, file })
    }

    async fn storage_copy(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        key: &str,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        let (meta, bytes) = {
            let store = self.state.storage.lock().unwrap();
            let entry = store.get(key).ok_or_else(|| crate::storage::file_gone(&crate::storage::gone_message(key)))?;
            (entry.meta.clone(), entry.bytes.clone())
        };
        self.storage_put(scope, identity, crate::storage::bytes_stream(bytes), &meta.mime_type, &meta.filename, keep, None)
            .await
    }

    async fn storage_upload_slot(&self, request: &crate::storage::slot::UploadSlotRequest) -> WeftResult<String> {
        request.validate().map_err(WeftError::Input)?;
        let mut slots = self.state.slots.lock().unwrap();
        slots.push(request.clone());
        Ok(format!("{}fake-{}", crate::storage::slot::SLOT_PREFIX, slots.len()))
    }

    /// The files pages uploaded through the claims' slots
    /// (`FakeRig::uploaded`), each stored in its slot's scope the first
    /// time as the type its `fits` takes it, as the real store answers:
    /// the run that received a file asking again gets the same file when
    /// it fits there as that same type; a file that does not fit, a slot
    /// nothing was uploaded through, or one another run received is
    /// refused. Every claim is checked before any file is received, so one
    /// refusal leaves every file of the call unreceived.
    async fn storage_claim_uploads(&self, claims: &[(&str, &crate::weft_type::WeftType)]) -> WeftResult<Vec<Value>> {
        /// What one claim comes to, once every claim was checked.
        enum Planned {
            /// Received before, by this run: that file.
            Again(Value),
            /// Received now, stored in this scope as this type.
            New { scope: crate::storage::StorageScope, mime: String },
            /// A slot an earlier claim of this call receives.
            Repeat,
        }
        let does_not_fit = |slot: &str, why: String| WeftError::Input(format!("the file uploaded through '{slot}' does not fit here: {why}"));
        let mut uploads = self.state.uploads.lock().unwrap();
        let mut received_now: HashMap<&str, String> = HashMap::new();
        let mut planned = Vec::with_capacity(claims.len());
        for (slot, fits) in claims {
            let upload = uploads
                .get(*slot)
                .ok_or_else(|| WeftError::Input(format!("nothing was uploaded through '{slot}'")))?;
            if let Some((run, key)) = &upload.received {
                if *run != self.run_id {
                    return Err(WeftError::Input(format!("the file uploaded through '{slot}' was received by another run")));
                }
                let store = self.state.storage.lock().unwrap();
                let entry = store.get(key).ok_or_else(|| crate::storage::file_gone(&crate::storage::gone_message(key)))?;
                crate::storage::fits_as_handed_over(&entry.meta.mime_type, fits).map_err(|why| does_not_fit(slot, why))?;
                planned.push(Planned::Again(crate::storage::StoredFile::from(&entry.meta).to_value()));
            } else if let Some(mime) = received_now.get(*slot) {
                crate::storage::fits_as_handed_over(mime, fits).map_err(|why| does_not_fit(slot, why))?;
                planned.push(Planned::Repeat);
            } else {
                let mime = crate::storage::fit_mime(&upload.mime_type, fits).map_err(|why| does_not_fit(slot, why))?;
                let scope = self.state.resolve_scope(&upload.scope)?;
                received_now.insert(slot, mime.clone());
                planned.push(Planned::New { scope, mime });
            }
        }
        let mut files = Vec::with_capacity(claims.len());
        for ((slot, _), plan) in claims.iter().zip(planned) {
            let upload = uploads.get_mut(*slot).expect("checked above");
            files.push(match plan {
                Planned::Again(file) => file,
                Planned::New { scope, mime } => {
                    let stored = self.state.insert_file(scope, &upload.filename, &mime, upload.bytes.clone());
                    upload.received = Some((self.run_id, stored.key.clone()));
                    stored.to_value()
                }
                Planned::Repeat => {
                    let (_, key) = upload.received.as_ref().expect("received by an earlier claim of this call");
                    let store = self.state.storage.lock().unwrap();
                    crate::storage::StoredFile::from(&store[key].meta).to_value()
                }
            });
        }
        Ok(files)
    }

    fn wake_payload(&self) -> Option<&Value> {
        self.wake.as_ref()
    }

    fn caller_connection(&self) -> Option<Arc<dyn crate::caller::CallerConnection>> {
        self.state.caller.lock().unwrap().clone()
    }
}

/// Sockets have no canned form yet.
struct NoFakeSocket;

#[async_trait::async_trait]
impl crate::access::socket::SocketDial for NoFakeSocket {
    async fn dial(&self, _url: &str) -> WeftResult<crate::access::socket::ProviderSocket> {
        Err(unsupported("provider WebSocket sessions"))
    }
}

/// The middleware that IS the fake provider: matches the request
/// against the declared routes and answers directly, no network. Every
/// request is recorded first, matched or not.
struct CannedAnswerMiddleware {
    state: Arc<FakeState>,
    /// The private hosts this client reaches: the rig's, and for a
    /// connection's client the address its owner typed.
    hosts: Arc<crate::outside::PrivateHosts>,
    /// Whether a canned redirect is followed here, as the plain client
    /// follows one, or handed up to the sign-in layer above, which
    /// follows it on a connection's client.
    follows: bool,
}

#[async_trait::async_trait]
impl reqwest_middleware::Middleware for CannedAnswerMiddleware {
    async fn handle(
        &self,
        mut req: reqwest::Request,
        _extensions: &mut http::Extensions,
        _next: reqwest_middleware::Next<'_>,
    ) -> reqwest_middleware::Result<reqwest::Response> {
        // The run's cancel layer sits inside this one and is never
        // reached (this answers itself), so a stopped run's request ends
        // here the way it would there: with the cancelled error, nothing
        // sent.
        if self.state.cancellation.is_cancelled() {
            return Err(reqwest_middleware::Error::Middleware(anyhow::Error::new(crate::error::WeftError::Cancelled)));
        }
        let body_streamed = req.body().is_some_and(|b| b.as_bytes().is_none());
        // The fake answers itself and never forwards, so a streamed body
        // (an upload from storage) is read whole for the test to see.
        if body_streamed {
            let body = req.body_mut().take().expect("a streamed body is a body");
            let read = http_body_util::BodyExt::collect(body)
                .await
                .map_err(|e| reqwest_middleware::Error::Middleware(anyhow::anyhow!("the node-test rig could not read a streamed request body: {e}")))?
                .to_bytes();
            *req.body_mut() = Some(read.into());
        }
        // One pass per hop: the request itself, then each redirect the
        // canned answers send it on, followed by the rules a real one is
        // (`crate::access::client::redirected`).
        for hop in 0..=crate::outside::MAX_REDIRECTS {
            let url = req.url().clone();
            // A private address is refused before anything is sent, on
            // the first hop and on every later one, as on a worker.
            if let Err(refused) = self.hosts.check_url(&url) {
                return Err(reqwest_middleware::Error::Middleware(anyhow::Error::new(refused)));
            }
            let body = req.body().and_then(|body| body.as_bytes());
            let canned = self.state.answer(req.method(), &url, req.headers(), body, body_streamed, !self.follows).map_err(|why| {
                reqwest_middleware::Error::Middleware(anyhow::anyhow!(why))
            })?;
            let canned = match canned {
                CannedRoute::Respond(canned) => canned,
                CannedRoute::FailConnection => {
                    return Err(reqwest_middleware::Error::Middleware(anyhow::anyhow!(
                        "error sending request for url ({url}): connection refused (the rig's \
                         fail_connection for {} {})",
                        req.method(),
                        url.path()
                    )));
                }
            };
            // A streamed body cannot be sent twice, so the real client
            // hands back a redirect that keeps it; so does the rig.
            let next = canned
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("location"))
                .filter(|_| self.follows && matches!(canned.status, 301 | 302 | 303 | 307 | 308))
                .and_then(|(_, location)| url.join(location).ok())
                .map(|to| {
                    let again = req.try_clone().expect("the body was read into bytes above, so the request copies");
                    crate::access::client::redirected(again, canned.status, to, &[])
                })
                .filter(|next| !(body_streamed && next.body().is_some()));
            if next.is_some() {
                crate::retry::note_followed();
            }
            let Some(next) = next else {
                use reqwest::ResponseBuilderExt as _;
                let mut response = http::Response::builder()
                    .status(canned.status)
                    .url(url.clone())
                    .header(http::header::CONTENT_TYPE, canned.content_type.as_str());
                for (name, value) in &canned.headers {
                    response = response.header(name.as_str(), value.as_str());
                }
                let response = response
                    .body(canned.body.to_vec())
                    .map_err(|e| reqwest_middleware::Error::Middleware(anyhow::anyhow!("build canned response: {e}")))?;
                return Ok(reqwest::Response::from(response));
            };
            if hop == crate::outside::MAX_REDIRECTS {
                break;
            }
            req = next;
        }
        Err(reqwest_middleware::Error::Middleware(anyhow::anyhow!(
            "error following redirect for url ({}): the canned routes redirected more than {} times",
            req.url(),
            crate::outside::MAX_REDIRECTS
        )))
    }
}

impl FakeState {
    /// Record one request and find what the canned routes answer it
    /// with: `Err` is the text of the rig's own failure (no route for
    /// it, or a route out of answers). `signed_in` is a request that went
    /// through a connection's recipe, whose steps may have changed its
    /// address since the node wrote it.
    fn answer(
        &self,
        method: &http::Method,
        url: &reqwest::Url,
        headers: &http::HeaderMap,
        body_bytes: Option<&[u8]>,
        body_streamed: bool,
        signed_in: bool,
    ) -> Result<CannedRoute, String> {
        let method = method.as_str().to_ascii_uppercase();
        let path = url.path().to_string();
        let query = url.query().map(str::to_string);
        let body_text = body_bytes.map(|b| String::from_utf8_lossy(b).into_owned());
        let body: Option<Value> = body_text.as_deref().and_then(|t| serde_json::from_str(t).ok());
        self.requests.lock().unwrap().push(SentRequest {
            method: method.clone(),
            url: url.to_string(),
            path: path.clone(),
            query: query.clone(),
            body_text: body_text.clone(),
            body: body.clone(),
            body_streamed,
            headers: headers
                .iter()
                .map(|(k, v)| (k.as_str().to_ascii_lowercase(), String::from_utf8_lossy(v.as_bytes()).into_owned()))
                .collect(),
        });
        self.press_stop_if_due();

        // Matching runs on CANONICAL keys (decoded, order-normalized
        // query multisets), so parameter order and encoding never
        // matter. A route declared on this host is looked at before one
        // declared on the path alone. Within each: an exact query match
        // wins; a query-less request takes the bare declaration; a
        // request WITH a query that matched no queried declaration falls
        // back to bare only when no queried sibling shares the path
        // (once pages are distinguished by query, an unmatched query
        // must fail loud, never silently receive the wrong page). On the
        // address found, a declaration whose body condition holds wins
        // over the one with none.
        let origin = url.origin().ascii_serialization();
        let req_query = query.as_deref().map(query_params);
        let mut routes = self.routes.lock().unwrap();
        let mut declared_beside: Vec<String> = Vec::new();
        let mut unmet_conditions = false;
        for scope in [Some(origin), None] {
            let key = |query: Option<Vec<(Vec<u8>, Vec<u8>)>>| RouteKey {
                method: method.clone(),
                origin: scope.clone(),
                path: path.clone(),
                query,
            };
            let queried_siblings: Vec<String> = routes
                .keys()
                .filter(|k| k.method == method && k.origin == scope && k.path == path && k.query.is_some())
                .map(|k| format!("{path}?{}", render_query(k.query.as_ref().unwrap())))
                .collect();
            let mut candidates = vec![key(req_query.clone())];
            if req_query.is_some() && queried_siblings.is_empty() {
                candidates.push(key(None));
            }
            declared_beside.extend(queried_siblings);
            for candidate in candidates {
                let Some(declared) = routes.get_mut(&candidate) else { continue };
                let at = declared
                    .iter()
                    .position(|d| d.when.as_ref().is_some_and(|when| when.holds(body_text.as_deref(), body.as_ref())))
                    .or_else(|| declared.iter().position(|d| d.when.is_none()));
                let Some(at) = at else {
                    unmet_conditions = true;
                    continue;
                };
                return declared[at].answers.next().ok_or_else(|| {
                    format!(
                        "the fake rig has no answer left for {method} {path}: every answer declared for it \
                         with rig.respond_in_order(..) has been given, and the node called it again"
                    )
                });
            }
        }
        let declared = if declared_beside.is_empty() {
            String::new()
        } else {
            format!("; declared on this path: {declared_beside:?}")
        };
        let unmet = if unmet_conditions {
            "; routes are declared on it with a body condition, and this request's body meets none of them"
        } else {
            ""
        };
        let aimed = if signed_in {
            ". The service's own recipe has been applied to this request, so its path and its host are the ones the \
             provider would get: a `path_prefix` step (Telegram's `/bot<token>`), a `base_url` step or a query \
             parameter is part of the address a route is declared at"
        } else {
            ""
        };
        Err(format!(
            "the fake rig has no canned response for {method} {path}{}{declared}{unmet} (sent to {url}); \
             declare one with rig.respond(\"{method}\", \"{path}\", json!(..)){aimed}",
            query.map(|q| format!("?{q}")).unwrap_or_default(),
        ))
    }
}

// ----- The live rig ---------------------------------------------------

/// Which actor a live-rig handle serves. STATED by the caller, never
/// inferred from the node-type string: the role decides the handle's
/// firing identity (the node under test vs the harness), which the
/// runtime's parked-body watchdog and error attribution key on, and a
/// node type that merely LOOKS like a harness sentinel must not be
/// misfiled.
pub enum HandleRole<'a> {
    /// The node body under test.
    NodeUnderTest { node_type: &'a str },
    /// A harness-side helper (a bus/storage/connect seed the TEST CODE
    /// drives, not the body).
    Harness { node_type: &'static str },
}

/// A body a rig runs for a node, each with a journal of its own on the
/// rig, as each is its own run in production: the key its saved state
/// is under, and the phase its ctx runs in (`RunContext::is_setup`).
struct RigBody {
    key: &'static str,
    phase: crate::primitive::Phase,
}

const RUN_BODY: RigBody = RigBody { key: "run", phase: crate::primitive::Phase::Fire };
const INFRA_SETUP_BODY: RigBody = RigBody { key: "infra_setup", phase: crate::primitive::Phase::InfraSetup };
const SETUP_TRIGGER_BODY: RigBody = RigBody { key: "setup_trigger", phase: crate::primitive::Phase::TriggerSetup };

/// The firing id every [`HandleRole::NodeUnderTest`] handle runs as.
/// One definition: the runtime's parked-body watchdog keys its
/// in-flight set on exactly this id, and the rigs' error messages name
/// it, so a drifted copy would silently blind the watchdog.
pub const NODE_UNDER_TEST_ID: &str = "node-under-test";

/// What a test reads a bus or a stream with from outside the node's body
/// (`weft_core::context::HarnessRead`).
pub use crate::context::HarnessRead;

/// The firing every rig body runs as.
fn node_under_test() -> crate::liveness::FiringLocation {
    crate::liveness::FiringLocation::new(NODE_UNDER_TEST_ID, Vec::new())
}

/// The base the fake rig's external links go under
/// (`StorageHandle::external_link`): a stable address a test asserts
/// against.
pub const FAKE_LINK_BASE: &str = "https://fake-weft.test";

/// Where the fake rig's internal links point
/// (`StorageHandle::internal_link`).
pub const FAKE_STORE_BASE: &str = "http://fake-store.test";

/// The base the fake rig's links for the project's containers go under
/// (`StorageHandle::container_link`).
pub const FAKE_CONTAINER_BASE: &str = "http://fake-containers.test";

/// The firing id every [`HandleRole::Harness`] handle runs as, keeping
/// the test code's own waits out of the watchdog's picture.
pub const NODE_TEST_HARNESS_ID: &str = "node-test-harness";

/// Builds the production `ContextHandle` for one live-rig actor, from
/// its role and its declared output map. The runtime composes it
/// (broker clients, throwaway run identity, no-op journal) and
/// hands it to the runner; weft-core only names the seam so
/// [`NodeTest`] can be declared without depending on the runtime
/// crate.
pub type LiveHandleFactory = Arc<
    dyn Fn(HandleRole<'_>, HashMap<String, WeftType>) -> WeftResult<Arc<dyn ContextHandle>>
        + Send
        + Sync,
>;

/// The live-tier harness handle: same surface shape as [`FakeRig`],
/// but `run` goes through the PRODUCTION handle (real connection
/// resolution, relaying, metering, billing). The rig carries the
/// resolved connection for each service the test declared.
pub struct LiveRig {
    factory: LiveHandleFactory,
    /// The connection the runner resolved for each declared service.
    accesses: BTreeMap<String, Access>,
    /// The `WEFT_NODE_TEST_*` values the run was handed, by full name.
    fixtures: std::collections::BTreeMap<String, String>,
    /// Output ports the case wires downstream, as [`FakeRig::wire_output`].
    wired_outputs: Mutex<HashSet<String>>,
    /// Output ports nothing reads, as [`FakeRig::unread_output`].
    unread_outputs: Mutex<HashSet<String>>,
    /// Created input ports the case declared, as [`FakeRig::input_type`].
    input_types: Mutex<Vec<(String, WeftType)>>,
    /// Output port types the case declared, as [`FakeRig::output_type`].
    output_types: Mutex<HashMap<String, WeftType>>,
    /// How many buses the test seeded ([`Self::bus`]): each one's port.
    bus_seeds: AtomicU64,
}

impl LiveRig {
    /// Composed by the runtime's test runner, never by test code.
    pub fn new(factory: LiveHandleFactory, accesses: impl IntoIterator<Item = Access>, fixtures: std::collections::BTreeMap<String, String>) -> Self {
        Self {
            factory,
            accesses: accesses.into_iter().map(|access| (access.service().to_string(), access)).collect(),
            fixtures,
            wired_outputs: Mutex::new(HashSet::new()),
            unread_outputs: Mutex::new(HashSet::new()),
            input_types: Mutex::new(Vec::new()),
            output_types: Mutex::new(HashMap::new()),
            bus_seeds: AtomicU64::new(0),
        }
    }

    /// Let this test's runs call a private address, as
    /// [`FakeRig::allow_private_host`] does on the fake tier. A URL handed
    /// in a fixture needs none: whoever runs the test wrote it. It stays
    /// open while the test server runs.
    pub fn allow_private_host(&self, host: &str) {
        crate::outside::process().allow(host).unwrap_or_else(|e| panic!("'{host}' is not a host a program can list: {e}"));
    }

    /// Wire output `port` downstream for the runs that follow, as
    /// [`FakeRig::wire_output`] does on the fake tier.
    pub fn wire_output(&self, port: &str) {
        self.wired_outputs.lock().unwrap().insert(port.to_string());
    }

    /// Say that nothing in the program reads output `port`, as
    /// [`FakeRig::unread_output`] does on the fake tier.
    pub fn unread_output(&self, port: &str) {
        self.unread_outputs.lock().unwrap().insert(port.to_string());
    }

    /// Declare a created input port with its type for the runs that
    /// follow, as [`FakeRig::input_type`] does on the fake tier: how a
    /// live test drives a node whose inputs are ports the program
    /// writes (`ExecPython(photo: Image)`).
    pub fn input_type(&self, port: &str, ty: WeftType) {
        let mut declared = self.input_types.lock().unwrap();
        match declared.iter_mut().find(|(name, _)| name == port) {
            Some(entry) => entry.1 = ty,
            None => declared.push((port.to_string(), ty)),
        }
    }

    /// Declare an output port's type for the runs that follow, as
    /// [`FakeRig::output_type`] does on the fake tier: an added output
    /// port, or what a program declares on a narrowable one.
    pub fn output_type(&self, port: &str, ty: WeftType) {
        self.output_types.lock().unwrap().insert(port.to_string(), ty);
    }

    /// The connection marker for one of the test's declared services,
    /// to place on the node's access input:
    /// `inputs = json!({"account": rig.access("exa"), ...})`. Takes the
    /// service like [`FakeRig::access`] (a fake test converts to live
    /// without editing its input block) and asserts the test DECLARED
    /// it: the runner resolved a connection for those only, and quietly
    /// handing one out under another name would sign the wrong
    /// provider's calls.
    pub fn access(&self, service: &str) -> Value {
        self.declared(service).to_value()
    }

    fn declared(&self, service: &str) -> &Access {
        self.accesses.get(service).unwrap_or_else(|| {
            panic!(
                "this live test declared {}; '{service}' asks for a connection the runner did not \
                 resolve (name it in NodeTest::live(.., [..], ..))",
                match self.accesses.len() {
                    0 => "no service".to_string(),
                    _ => format!("the service(s) {}", self.accesses.keys().map(|s| format!("'{s}'")).collect::<Vec<_>>().join(", ")),
                }
            )
        })
    }

    /// A live fixture: a value the test cannot self-provision in the
    /// connected account (a chat id the tester's bot may message, a
    /// mailbox address). Answers `WEFT_NODE_TEST_<name>` as the run was
    /// handed it (the CLI forwards every such variable of its own
    /// environment with the test); a missing one fails the test naming
    /// exactly what to set.
    pub fn fixture(&self, name: &str) -> WeftResult<String> {
        let var = format!("WEFT_NODE_TEST_{name}");
        match self.fixtures.get(&var) {
            Some(v) if !v.is_empty() => Ok(v.clone()),
            _ => Err(crate::error::node_error(format!(
                "live fixture {var} is not set; add it to the environment (the repo \
                 .env for scripted runs) and re-run"
            ))),
        }
    }

    /// Seed a REAL stored file (the production storage behind the ctx)
    /// and get its stored-file value, to place on a file input. The
    /// live twin of [`FakeRig::store_file`].
    pub async fn store_file(&self,
        filename: &str,
        mime_type: &str,
        bytes: impl Into<Vec<u8>>,
    ) -> WeftResult<Value> {
        // A storage seed emits nothing, so it declares no outputs.
        let handle = (self.factory)(HandleRole::Harness { node_type: "NodeTestStorageSeed" }, HashMap::new())?;
        handle
            .storage_put(
                &crate::storage::StorageScope::Run,
                None,
                crate::storage::bytes_stream(bytes::Bytes::from(bytes.into())),
                mime_type,
                filename,
                None,
                None,
            )
            .await
    }

    /// Read back the bytes of a REAL stored file a run emitted (a
    /// stored-file value from `outcome.output(..)`), so a live test can
    /// check what a node wrote, not only that it wrote something. The
    /// live twin of [`FakeRig::stored_bytes`].
    pub async fn stored_bytes(&self, file: &Value) -> WeftResult<bytes::Bytes> {
        let key = crate::storage::StoredFile::from_value(file)?.key;
        // A storage read emits nothing, so it declares no outputs.
        let handle = (self.factory)(HandleRole::Harness { node_type: "NodeTestStorageRead" }, HashMap::new())?;
        let (_, stream) = handle.storage_get(&key, None).await?;
        crate::storage::collect_stream(stream)
            .await
            .map_err(|e| WeftError::NodeFailed(format!("read the stored file {key}: {e}")))
    }

    /// [`Self::connect_to`] for a test that declared exactly one
    /// service.
    pub async fn connect(&self) -> WeftResult<OpenedConnection> {
        let mut declared = self.accesses.keys();
        match (declared.next(), declared.next()) {
            (Some(service), None) => self.connect_to(&service.clone()).await,
            _ => Err(WeftError::Config(format!(
                "rig.connect() opens the one service a live test declared, and this test declared {}; \
                 name the one to open with rig.connect_to(\"<service>\")",
                self.accesses.len()
            ))),
        }
    }

    /// Open the connection of one declared service through the PRODUCTION
    /// handle and hand back the [`OpenedConnection`], so a test can
    /// make its own signed provider calls (`conn.client()`) for setup
    /// and teardown around the node under test: create a resource
    /// before running the node, delete what the node created after.
    /// The node itself is still driven through [`Self::run`]. Uses the
    /// default work window, exactly like a node's `ctx.open`; the
    /// runner's settle releases the lease with every other connection
    /// the run opened.
    pub async fn connect_to(&self, service: &str) -> WeftResult<OpenedConnection> {
        // A setup/teardown connection emits nothing, so its handle
        // declares no outputs.
        let handle = (self.factory)(HandleRole::Harness { node_type: "NodeTestConnect" }, HashMap::new())?;
        handle
            .open_connection(self.declared(service), crate::context::DEFAULT_PROVIDER_WINDOW)
            .await
    }

    /// Mint a REAL bus and get `(writer, marker)`, so a test can place
    /// the marker on a Bus-typed input and write frames into it from
    /// test code (register a name on the handle, `send`/`send_bytes`,
    /// then `close` so the node sees the stream end). The live twin of
    /// a producer node's `ctx.create_bus`: the marker resolves inside
    /// [`Self::run`] because every handle the rig mints shares one bus
    /// registry.
    pub fn bus(
        &self,
        opts: crate::bus::BusOptions,
    ) -> WeftResult<(crate::bus::BusHandle, Value)> {
        // A bus seed emits nothing, so its handle declares no outputs. A
        // firing creates one bus per port, and every seed of the rig runs
        // as the one harness firing, so each takes a port of its own.
        let handle = (self.factory)(HandleRole::Harness { node_type: "NodeTestBusSeed" }, HashMap::new())?;
        let seed = self.bus_seeds.fetch_add(1, Ordering::SeqCst);
        handle.create_bus(&format!("seed{seed}"), opts)
    }

    /// Run the node's `run` body against the production handle,
    /// capturing outputs at the ctx seam (there is no downstream graph
    /// in a node test, so pulses are recorded, not routed).
    pub async fn run(&self, node: &dyn Node, inputs: Value) -> RigOutcome {
        let manifest = node.manifest();
        let custom = self.input_types.lock().unwrap().clone();
        // Keeps the run's generator feeds registered (see the fake
        // rig's `run` for why this binding must outlive the body).
        let (bag, _feeds_alive) = match manifest_input_bag(manifest, &custom, inputs, &Default::default()) {
            Ok(pair) => pair,
            Err(e) => {
                return RigOutcome { result: Err(e), outputs: Default::default(), closed_ports: Vec::new(), infra_spec: None, run_id: None }
            }
        };
        // From the BAG, not the raw case inputs, for the same reason as
        // the fake rig: the node reads the defaulted bag, so the output
        // map must be derived from it too.
        let config = match bag.object() {
            Ok(obj) => Value::Object(obj.clone()),
            Err(e) => {
                return RigOutcome { result: Err(e), outputs: Default::default(), closed_ports: Vec::new(), infra_spec: None, run_id: None }
            }
        };
        let mut outputs_by_name = declared_output_map(manifest, &config);
        let declared = declare_output_types(
            manifest,
            &config,
            &mut outputs_by_name,
            &self.output_types.lock().unwrap(),
            self.unread_outputs.lock().unwrap().clone(),
        );
        let treated = match declared {
            Ok(treated) => treated,
            Err(e) => {
                return RigOutcome { result: Err(e), outputs: Default::default(), closed_ports: Vec::new(), infra_spec: None, run_id: None }
            }
        };
        let inner = match (self.factory)(HandleRole::NodeUnderTest { node_type: &manifest.node_type }, outputs_by_name.clone()) {
            Ok(handle) => handle,
            Err(e) => {
                return RigOutcome { result: Err(e), outputs: Default::default(), closed_ports: Vec::new(), infra_spec: None, run_id: None }
            }
        };
        let handle = Arc::new(CapturingHandle {
            inner,
            capture: Capture::new(
                outputs_by_name,
                treated,
                self.wired_outputs.lock().unwrap().clone(),
            ),
            declared_inputs: declared_input_map(manifest, &custom),
        });
        let ctx = test_context(manifest, bag, None, crate::RunId::new_v4(), crate::primitive::Phase::Fire, handle.clone());
        let run_id = ctx.run_id;
        let result = crate::shared::pool::whole(node.run(ctx)).await;
        RigOutcome { run_id: Some(run_id), ..CaptureBox::Live(handle).into_outcome(result) }
    }
}

/// A `ContextHandle` that records emissions and delegates everything
/// else to the production handle. The live rig's capture layer: a node
/// test has no downstream graph, so `pulse_downstream` becomes a
/// record instead of a routed pulse, while every other capability
/// (connections, storage, logs, signals) is the real one.
struct CapturingHandle {
    inner: Arc<dyn ContextHandle>,
    capture: Capture,
    declared_inputs: HashMap<String, WeftType>,
}

#[async_trait::async_trait]
impl ContextHandle for CapturingHandle {
    async fn keep_state(&self, initial: Value) -> WeftResult<Value> {
        self.inner.keep_state(initial).await
    }

    async fn save_state(&self, state: Value, at: crate::context::SaveAt) -> WeftResult<()> {
        self.inner.save_state(state, at).await
    }

    fn resumed_helper(&self) -> Option<crate::run::saved::PausedHelper> {
        self.inner.resumed_helper()
    }

    async fn wait(&self, spec: SignalSpec) -> WeftResult<Value> {
        self.inner.wait(spec).await
    }

    fn places(&self) -> &crate::context::Places {
        self.inner.places()
    }

    async fn register_signal(&self, spec: SignalSpec, port_snapshot: Value) -> WeftResult<()> {
        self.inner.register_signal(spec, port_snapshot).await
    }

    fn own_infra(
        &self,
        name: &str,
        instance: Option<&crate::instance::InstanceId>,
    ) -> WeftResult<crate::infra::InfraHandle> {
        self.inner.own_infra(name, instance)
    }

    fn shared(&self) -> Arc<crate::shared::Shared> {
        self.inner.shared()
    }

    async fn endpoint_address(
        &self,
        infra: &crate::infra::InfraHandle,
    ) -> WeftResult<crate::infra::EndpointAddress> {
        self.inner.endpoint_address(infra).await
    }

    async fn endpoint_call(
        &self,
        url: &str,
        method: EndpointMethod,
        path: &str,
        body: Option<Value>,
    ) -> WeftResult<Value> {
        self.inner.endpoint_call(url, method, path, body).await
    }

    async fn open_connection(
        &self,
        access: &Access,
        window: std::time::Duration,
    ) -> WeftResult<OpenedConnection> {
        self.inner.open_connection(access, window).await
    }

    async fn publish_access(&self, values: BTreeMap<String, String>) -> WeftResult<Access> {
        self.inner.publish_access(values).await
    }

    async fn published_access(&self) -> WeftResult<Option<Access>> {
        self.inner.published_access().await
    }

    async fn renew_connection(&self, access: &Access, window: std::time::Duration) -> WeftResult<OpenedConnection> {
        self.inner.renew_connection(access, window).await
    }

    async fn after_node(&self, call: crate::signal::CancelCall, access: Option<crate::primitive::AccessRef>) -> WeftResult<()> {
        self.inner.after_node(call, access).await
    }

    fn keep_secret(&self, value: Value) -> WeftResult<crate::secret::SecretId> {
        self.inner.keep_secret(value)
    }

    async fn reveal_secret(&self, id: crate::secret::SecretId) -> WeftResult<Value> {
        self.inner.reveal_secret(id).await
    }

    // A delegating wrapper forwards EVERY trait method, including
    // defaulted ones: the default is only right for a leaf handle, and
    // silently taking it here would detach live-test plain HTTP from
    // whatever the production handle answers.
    fn plain_http(&self) -> reqwest_middleware::ClientWithMiddleware {
        self.inner.plain_http()
    }

    async fn log(&self, level: LogLevel, message: String) -> WeftResult<()> {
        self.inner.log(level, message).await
    }

    async fn tag_run(&self, tags: Vec<String>) -> WeftResult<()> {
        self.inner.tag_run(tags).await
    }

    async fn stop_tagged(&self, tag: String, stop_self: crate::tag::StopSelf) -> WeftResult<()> {
        self.inner.stop_tagged(tag, stop_self).await
    }

    async fn program_call(
        &self,
        call: crate::program::ProgramCall,
        stop_self: crate::tag::StopSelf,
        project: Option<uuid::Uuid>,
    ) -> WeftResult<Value> {
        self.inner.program_call(call, stop_self, project).await
    }

    async fn mint_instance_token(
        &self,
        instance: &crate::instance::InstanceId,
        expires_in_secs: u64,
        displays: bool,
        project: Option<uuid::Uuid>,
    ) -> WeftResult<crate::program::MintedInstanceToken> {
        self.inner.mint_instance_token(instance, expires_in_secs, displays, project).await
    }

    fn cancellation(&self) -> Arc<CancellationFlag> {
        self.inner.cancellation()
    }

    fn declared_output_ports(&self) -> &HashMap<String, WeftType> {
        &self.capture.declared
    }

    fn stores_whole(&self, port: &str) -> bool {
        matches!(self.capture.treated.shapes.get(port), Some(OutputShape::StoredWhole(_)))
    }

    fn declared_input_ports(&self) -> &HashMap<String, WeftType> {
        &self.declared_inputs
    }

    fn wired_output_ports(&self) -> &HashSet<String> {
        &self.capture.wired
    }

    fn is_output_read(&self, port: &str) -> bool {
        self.capture.treated.is_read(port)
    }

    fn leave_buses(&self, end: crate::bus::StreamEnd) {
        // The body's handles are the production handle's, so are its names.
        self.inner.leave_buses(end)
    }

    async fn pulse_downstream(&self, output: NodeOutput, _delivery: crate::context::Delivery) -> WeftResult<()> {
        // Same stance as the fake handle: the harness takes every
        // yield instantly, so a delivery wait resolves immediately.
        self.capture.pulse(self, output).await
    }

    fn set_max_buffered_items(&self, port: &str, items: usize) -> WeftResult<()> {
        self.capture.set_max_buffered_items(port, items)
    }

    async fn close_port(&self, port: &str) -> WeftResult<()> {
        self.capture.close_port(port)
    }

    fn create_bus(
        &self,
        port: &str,
        opts: crate::bus::BusOptions,
    ) -> WeftResult<(crate::bus::BusHandle, Value)> {
        self.inner.create_bus(port, opts)
    }

    fn bus(&self, marker: &Value) -> WeftResult<crate::bus::BusHandle> {
        self.inner.bus(marker)
    }

    async fn storage_put(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        data: crate::storage::ByteStream,
        mime_type: &str,
        filename: &str,
        keep: Option<crate::storage::KeepTtl>,
        declared_size: Option<u64>,
    ) -> WeftResult<Value> {
        self.inner
            .storage_put(scope, identity, data, mime_type, filename, keep, declared_size)
            .await
    }

    async fn storage_put_from_url(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        url: &str,
        mime: Option<&str>,
        filename: Option<&str>,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        self.inner.storage_put_from_url(scope, identity, url, mime, filename, keep).await
    }

    async fn storage_get(
        &self,
        key: &str,
        range: Option<crate::storage::ByteRange>,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
        self.inner.storage_get(key, range).await
    }

    async fn storage_get_url(
        &self,
        url: &str,
        declared_mime: &str,
        declared_filename: &str,
        declared_size: u64,
        range: Option<crate::storage::ByteRange>,
    ) -> WeftResult<(crate::storage::StoredFileMeta, crate::storage::ByteStream)> {
        self.inner
            .storage_get_url(url, declared_mime, declared_filename, declared_size, range)
            .await
    }

    async fn storage_delete(&self, key: &str) -> WeftResult<()> {
        self.inner.storage_delete(key).await
    }

    async fn storage_list(
        &self,
        scope: &crate::storage::StorageScope,
    ) -> WeftResult<Vec<crate::storage::StoredFileMeta>> {
        self.inner.storage_list(scope).await
    }

    async fn storage_replace(
        &self,
        key: &str,
        expected_version: Option<u64>,
        data: crate::storage::ByteStream,
        declared_size: Option<u64>,
    ) -> WeftResult<crate::storage::ReplaceOutcome> {
        self.inner.storage_replace(key, expected_version, data, declared_size).await
    }

    async fn record_file_edit(&self, edit: crate::storage::FileEdit) -> WeftResult<()> {
        self.inner.record_file_edit(edit).await
    }

    async fn storage_keep(&self, key: &str, ttl: crate::storage::KeepTtl) -> WeftResult<()> {
        self.inner.storage_keep(key, ttl).await
    }

    async fn storage_link(
        &self,
        key: &str,
        ttl_secs: Option<u64>,
        reach: crate::storage::LinkReach,
    ) -> WeftResult<crate::storage::LinkAnswer> {
        self.inner.storage_link(key, ttl_secs, reach).await
    }

    async fn storage_copy(
        &self,
        scope: &crate::storage::StorageScope,
        identity: Option<&str>,
        key: &str,
        keep: Option<crate::storage::KeepTtl>,
    ) -> WeftResult<Value> {
        self.inner.storage_copy(scope, identity, key, keep).await
    }

    async fn storage_upload_slot(&self, request: &crate::storage::slot::UploadSlotRequest) -> WeftResult<String> {
        self.inner.storage_upload_slot(request).await
    }

    async fn storage_claim_uploads(&self, claims: &[(&str, &crate::weft_type::WeftType)]) -> WeftResult<Vec<Value>> {
        self.inner.storage_claim_uploads(claims).await
    }

    fn wake_payload(&self) -> Option<&Value> {
        self.inner.wake_payload()
    }

    fn caller_connection(&self) -> Option<Arc<dyn crate::caller::CallerConnection>> {
        self.inner.caller_connection()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::node_error;
    use serde_json::json;

    /// A hand-built manifest (no metadata.json on disk for a test-only
    /// node), leaked for the 'static the trait wants.
    fn manifest() -> &'static NodeMetadata {
        static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
        MANIFEST.get_or_init(|| {
            serde_json::from_value(json!({
                "type": "RigProbe",
                "label": "Rig probe",
                "description": "test-only node",
                "inputs": [
                    {"name": "account", "type": "Access", "required": false},
                    {"name": "text", "type": "String", "required": false,
                     "default": "default-text"}
                ],
                "outputs": [
                    {"name": "reply", "type": "JsonDict"},
                    {"name": "done", "type": "Boolean"}
                ]
            }))
            .expect("probe manifest")
        })
    }

    /// A scripted node exercising the rig's surfaces: opens the
    /// connection, posts, emits the reply + done.
    struct ProbeNode;

    impl crate::node::NodeManifest for ProbeNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }

    #[async_trait::async_trait]
    impl Node for ProbeNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let access: Access = ctx.inputs.get("account")?;
            let text: String = ctx.inputs.get("text")?;
            let client = ctx.client(&access).await?;
            let resp = crate::access::client::post_json(
                &client,
                "https://provider.example/api/send",
                &json!({"text": text}),
                "send the message",
            )
            .await?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", resp).set("done", true))
                .await
        }
    }

    /// A node that keeps its firing key in a `once` and hands it out.
    struct FiringKeyNode;

    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct Keyed {
        key: Option<String>,
    }

    impl crate::node::NodeManifest for FiringKeyNode {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "FiringKey", "label": "Firing key", "description": "test-only node",
                    "outputs": [{"name": "key", "type": "String"}]
                }))
                .expect("firing key manifest")
            })
        }
    }

    #[async_trait::async_trait]
    impl Node for FiringKeyNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let mut state = ctx.keep(Keyed::default()).await?;
            let key = state.once(|s| &mut s.key, async |_| Ok(ctx.firing_key())).await?;
            ctx.pulse_downstream(crate::node::NodeOutput::new().set("key", key)).await
        }
    }

    /// A body run again after the rig crashed it at a save is the same
    /// firing of the same run: the same run id and the same firing key,
    /// which is the run id and the firing's place. Another run (a fresh
    /// rig) gets another; a body that never saved starts a new run.
    #[tokio::test]
    async fn a_body_run_again_after_a_crash_keeps_its_run_and_firing_key() {
        let rig = FakeRig::new();
        rig.crash_at_next_save();
        let crashed = rig.run(&FiringKeyNode, json!({})).await;
        let error = crashed.result.as_ref().expect_err("the save crashed").to_string();
        assert!(error.contains("crashed the worker at this save"), "{error}");
        assert!(rig.saved_state(&FiringKeyNode).is_none());
        let again = rig.run(&FiringKeyNode, json!({})).await.ok().expect("runs again");
        assert_eq!(again.run_id, crashed.run_id, "the same run");
        let run = again.run_id.expect("a ctx ran");
        let key = crate::frames::FiringLocation::new(NODE_UNDER_TEST_ID, Vec::new()).key(run);
        assert_eq!(again.outputs["key"], json!(key));
        // Saved, a third run on the rig picks the firing up again.
        let third = rig.run(&FiringKeyNode, json!({})).await.ok().expect("runs again");
        assert_eq!((third.run_id, &third.outputs["key"]), (Some(run), &json!(key)));
        let other = rig.fresh().run(&FiringKeyNode, json!({})).await.ok().expect("another run");
        assert_ne!(other.outputs["key"], json!(key), "another run, another key");
    }

    /// A node that receives the upload its `slot` input names into a
    /// place of type `fits`, then again into one of type `fitsAgain`, in
    /// one run.
    struct ClaimTwiceNode;

    impl crate::node::NodeManifest for ClaimTwiceNode {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "ClaimTwice",
                    "label": "Claim twice",
                    "description": "test-only node",
                    "inputs": [
                        {"name": "slot", "type": "String"},
                        {"name": "fits", "type": "String"},
                        {"name": "fitsAgain", "type": "String"}
                    ],
                    "outputs": [
                        {"name": "key", "type": "String"},
                        {"name": "same", "type": "Boolean"}
                    ]
                }))
                .expect("claim manifest")
            })
        }
    }

    #[async_trait::async_trait]
    impl Node for ClaimTwiceNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let slot: String = ctx.inputs.get("slot")?;
            let fits: String = ctx.inputs.get("fits")?;
            let fits_again: String = ctx.inputs.get("fitsAgain")?;
            let fits = WeftType::parse(&fits).expect("a test type");
            let fits_again = WeftType::parse(&fits_again).expect("a test type");
            let storage = ctx.storage(crate::storage::StorageScope::Run);
            let first = crate::storage::StoredFile::from_value(&storage.claim_upload(&slot, &fits).await?)?;
            let again = crate::storage::StoredFile::from_value(&storage.claim_upload(&slot, &fits_again).await?)?;
            ctx.pulse_downstream(NodeOutput::new().set("key", first.key.clone()).set("same", first == again)).await
        }
    }

    /// The fake receives an upload as the real store does: a file that
    /// does not fit is refused and stays unreceived, the run that received
    /// it gets the same file again, and another run is refused.
    #[tokio::test]
    async fn fake_rig_receives_an_upload_once_per_run_where_it_fits() {
        let rig = FakeRig::new();
        let project = crate::storage::StorageScope::Project;
        rig.uploaded("weft-upload:a", project.clone(), "clip.mp4", "video/mp4", b"clip".to_vec());
        let claim = |fits: &str| json!({"slot": "weft-upload:a", "fits": fits, "fitsAgain": fits});

        let refused = rig.run(&ClaimTwiceNode, claim("Image")).await.result.expect_err("a video is no image");
        assert!(matches!(refused, WeftError::Input(_)), "{refused:?}");
        assert!(refused.to_string().contains("not the Image"), "{refused}");
        assert!(rig.stored_files(&project).unwrap().is_empty(), "the refused file was not received");

        let outcome = rig.run(&ClaimTwiceNode, claim("Video")).await.ok().expect("received where it fits");
        assert_eq!(outcome.outputs["same"], json!(true), "the same run gets the same file");
        let key = outcome.outputs["key"].as_str().unwrap().to_string();
        assert_eq!(rig.stored_bytes(&key).unwrap().as_ref(), b"clip");
        assert_eq!(rig.stored_files(&project).unwrap().len(), 1, "received once");

        let refused = rig.run(&ClaimTwiceNode, claim("Video")).await.result.expect_err("another run");
        assert!(matches!(refused, WeftError::Input(_)), "{refused:?}");
        assert!(refused.to_string().contains("another run"), "{refused}");
    }

    /// A node that receives every upload its `slots` input names, each
    /// into a place of the type at the same position in `fits`, in one
    /// claim.
    struct ClaimAllNode;

    impl crate::node::NodeManifest for ClaimAllNode {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "ClaimAll",
                    "label": "Claim all",
                    "description": "test-only node",
                    "inputs": [
                        {"name": "slots", "type": "List[String]"},
                        {"name": "fits", "type": "List[String]"}
                    ],
                    "outputs": [
                        {"name": "keys", "type": "List[String]"}
                    ]
                }))
                .expect("claim-all manifest")
            })
        }
    }

    #[async_trait::async_trait]
    impl Node for ClaimAllNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let slots: Vec<String> = ctx.inputs.get("slots")?;
            let fits: Vec<String> = ctx.inputs.get("fits")?;
            let fits: Vec<WeftType> = fits.iter().map(|t| WeftType::parse(t).expect("a test type")).collect();
            let claims: Vec<(&str, &WeftType)> = slots.iter().map(String::as_str).zip(fits.iter()).collect();
            let files = ctx.storage(crate::storage::StorageScope::Run).claim_uploads(&claims).await?;
            let keys = files
                .iter()
                .map(|file| crate::storage::StoredFile::from_value(file).map(|f| f.key))
                .collect::<WeftResult<Vec<_>>>()?;
            ctx.pulse_downstream(NodeOutput::new().set("keys", keys)).await
        }
    }

    /// One refused slot of a claim leaves every slot of it unreceived, so
    /// a corrected call (another run) receives them all; a slot claimed
    /// twice in one call is one file.
    #[tokio::test]
    async fn fake_rig_receives_the_uploads_of_one_claim_together_or_not_at_all() {
        let rig = FakeRig::new();
        let project = crate::storage::StorageScope::Project;
        rig.uploaded("weft-upload:a", project.clone(), "clip.mp4", "video/mp4", b"clip".to_vec());
        rig.uploaded("weft-upload:b", project.clone(), "photo.png", "image/png", b"photo".to_vec());

        let refused = rig
            .run(&ClaimAllNode, json!({"slots": ["weft-upload:a", "weft-upload:b"], "fits": ["Video", "Audio"]}))
            .await
            .result
            .expect_err("a photo is no audio");
        assert!(matches!(refused, WeftError::Input(_)), "{refused:?}");
        assert!(refused.to_string().contains("weft-upload:b"), "the refusal names the slot: {refused}");
        assert!(rig.stored_files(&project).unwrap().is_empty(), "the video that fit was not received either");

        let outcome = rig
            .run(&ClaimAllNode, json!({"slots": ["weft-upload:a", "weft-upload:b", "weft-upload:a"], "fits": ["Video", "Image", "Media"]}))
            .await
            .ok()
            .expect("the corrected call receives both");
        let keys = outcome.outputs["keys"].as_array().unwrap();
        assert_eq!(keys.len(), 3);
        assert_eq!(keys[0], keys[2], "the same slot twice is the same file");
        assert_eq!(rig.stored_bytes(keys[0].as_str().unwrap()).unwrap().as_ref(), b"clip");
        assert_eq!(rig.stored_bytes(keys[1].as_str().unwrap()).unwrap().as_ref(), b"photo");
        assert_eq!(rig.stored_files(&project).unwrap().len(), 2, "each received once");
    }

    /// The fake stores a received upload as the type its place takes it
    /// (a WebM received for an Audio place is `audio/webm`), and the same
    /// run asking again for a place it fits only as the other half of its
    /// container is refused: one file is one type.
    #[tokio::test]
    async fn fake_rig_receives_a_container_as_the_half_its_place_takes() {
        let rig = FakeRig::new();
        let project = crate::storage::StorageScope::Project;
        rig.uploaded("weft-upload:a", project.clone(), "voice.webm", "video/webm", b"voice".to_vec());
        let outcome = rig
            .run(&ClaimTwiceNode, json!({"slot": "weft-upload:a", "fits": "Audio", "fitsAgain": "Media"}))
            .await
            .ok()
            .expect("an audio place, then a place taking audio");
        assert_eq!(outcome.outputs["same"], json!(true));
        let stored = rig.stored_files(&project).unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].mime_type, "audio/webm", "stored as the half its place takes");

        rig.uploaded("weft-upload:b", project.clone(), "voice.webm", "video/webm", b"voice".to_vec());
        let refused = rig
            .run(&ClaimTwiceNode, json!({"slot": "weft-upload:b", "fits": "Audio", "fitsAgain": "Video"}))
            .await
            .result
            .expect_err("received as audio, then asked for as video");
        assert!(matches!(refused, WeftError::Input(_)), "{refused:?}");
        assert!(refused.to_string().contains("takes it only as video/webm"), "{refused}");

        rig.uploaded("weft-upload:c", project.clone(), "clip.mp4", "video/mp4", b"clip".to_vec());
        let refused = rig
            .run(&ClaimTwiceNode, json!({"slot": "weft-upload:c", "fits": "Video", "fitsAgain": "Image"}))
            .await
            .result
            .expect_err("a video, then asked for as an image");
        assert!(refused.to_string().contains("not the Image"), "{refused}");
    }

    /// Sends `text` on `text` and on the added `report`, and what it reads
    /// of its own limits on `said`.
    struct Writes;

    impl crate::node::NodeManifest for Writes {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "Writes",
                    "label": "Writes",
                    "description": "test-only node",
                    "inputs": [{ "name": "text", "type": "String" }],
                    "outputs": [{ "name": "text", "type": "String" }, { "name": "said", "type": "JsonDict" }],
                    "features": { "canAddOutputPorts": true }
                }))
                .expect("the manifest")
            })
        }
    }

    #[async_trait::async_trait]
    impl Node for Writes {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let text: String = ctx.inputs.get("text")?;
            let (kept, cut) = ctx.cap_text("text", &text, 200_000);
            let items = vec![json!(text.as_str()[..text.len() / 2]); 4];
            let said = json!({
                "kept": kept.len(), "cut": cut, "over": ctx.over_wire("text", kept).is_some(),
                "page": ctx.wire_page("text", &items, 1, 2).unwrap().len(),
            });
            let mut out = NodeOutput::new().set("text", kept).set("said", said);
            if ctx.declared_output("report").is_some() {
                out = out.set("report", json!({ "text": text }));
            }
            ctx.pulse_downstream(out).await
        }
    }

    /// The rig cuts and stores as a run does: a text too big is cut and
    /// the ctx's helpers say so; declared `File`, it is all there, the
    /// helpers bound nothing but the node's own setting, and an added
    /// output takes an object no wire could carry.
    #[tokio::test]
    async fn the_rig_cuts_and_stores_outputs_as_a_run_does() {
        let text = "é".repeat(80_000);
        let rig = FakeRig::new();
        let out = rig.run(&Writes, json!({ "text": text })).await.ok().expect("it is cut").outputs;
        let kept = out["text"].as_str().unwrap();
        assert_eq!(kept.len(), crate::storage::MAX_WIRE_VALUE_BYTES - 2);
        assert!(text.starts_with(kept));
        assert_eq!(out["said"], json!({ "kept": 160_000, "cut": true, "over": true, "page": 1 }));

        rig.output_type("text", WeftType::file());
        rig.output_type("report", WeftType::file());
        let out = rig.run(&Writes, json!({ "text": text })).await.ok().expect("it is stored").outputs;
        let read = |port: &str| rig.stored_bytes(&crate::storage::StoredFile::from_value(&out[port]).expect("a stored file").key).unwrap();
        assert_eq!(read("text"), text.as_bytes());
        assert_eq!(read("report"), serde_json::to_vec(&json!({ "text": text })).unwrap());
        assert_eq!(out["said"], json!({ "kept": 160_000, "cut": false, "over": false, "page": 2 }));

        // Not declared `File`, the same object has no cut and says so.
        let rig = FakeRig::new();
        rig.output_type("report", WeftType::JsonDict);
        let why = rig.run(&Writes, json!({ "text": text })).await.result.expect_err("an object is never cut").to_string();
        assert!(why.contains("`-> (report: File)`"), "{why}");

        // Nothing reading it, it is left out and the node goes on.
        rig.unread_output("report");
        let out = rig.run(&Writes, json!({ "text": text })).await.ok().expect("nothing reads it").outputs;
        assert!(!out.contains_key("report") && out.contains_key("said"), "{:?}", out.keys());
        // A text nothing reads is still cut, and never too much for the node.
        rig.unread_output("text");
        let out = rig.run(&Writes, json!({ "text": text })).await.ok().expect("nothing reads it").outputs;
        assert_eq!(out["said"], json!({ "kept": 160_000, "cut": true, "over": false, "page": 1 }));
    }

    /// Leaves `report` out by itself, as a node that did not keep it.
    struct LeavesOut;
    impl crate::node::NodeManifest for LeavesOut {
        fn manifest(&self) -> &'static NodeMetadata {
            Writes.manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for LeavesOut {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.pulse_downstream(NodeOutput::new().leave_out("report", 200_000)).await
        }
    }

    /// A node says it did not keep a value only where nothing reads it.
    #[tokio::test]
    async fn an_output_left_out_by_its_node_is_one_nothing_reads() {
        let rig = FakeRig::new();
        rig.output_type("report", WeftType::JsonDict);
        let why = rig.run(&LeavesOut, json!({ "text": "" })).await.result.expect_err("report is read").to_string();
        assert!(why.contains("'report'") && why.contains("something reads it"), "{why}");
        rig.unread_output("report");
        assert!(rig.run(&LeavesOut, json!({ "text": "" })).await.ok().expect("it is left out").outputs.is_empty());
    }

    /// The happy path: canned route answers, request recorded with its
    /// body, outputs captured, defaults filled from the manifest.
    #[tokio::test]
    async fn fake_rig_answers_canned_routes_and_captures_outputs() {
        let rig = FakeRig::new();
        rig.respond("POST", "/api/send", json!({"ok": true, "id": "m1"}));
        let outcome = rig
            .run(&ProbeNode, json!({"account": rig.access("probe")}))
            .await
            .ok()
            .expect("probe run succeeds");
        assert_eq!(outcome.outputs["reply"], json!({"ok": true, "id": "m1"}));
        assert_eq!(outcome.outputs["done"], json!(true));

        rig.assert_sent("POST", "/api/send");
        let sent = rig.requests();
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0].body.as_ref().expect("json body"),
            &json!({"text": "default-text"}),
            "the manifest default filled the absent input"
        );
    }

    /// A GET through the rig's plain client, as `ctx.http()` sends one:
    /// the status and the JSON body, or the failure's text.
    async fn rig_get(rig: &FakeRig, url: &str) -> Result<(u16, Value), String> {
        let resp = rig.state.canned_client().get(url).send().await.map_err(crate::access::client::send_error)?;
        let status = resp.status().as_u16();
        Ok((status, resp.json().await.unwrap_or(Value::Null)))
    }

    /// A route declared with answers in order gives one per call, and a
    /// call past the last fails naming the route.
    #[tokio::test]
    async fn a_route_answers_call_after_call_and_fails_when_it_runs_out() {
        let rig = FakeRig::new();
        rig.respond_in_order(
            Route::new("GET", "/api/job"),
            [Answer::status(429, json!({"retry": true})), Answer::json(json!({"done": false})), Answer::json(json!({"done": true}))],
        );
        assert_eq!(rig_get(&rig, "https://provider.example/api/job").await, Ok((429, json!({"retry": true}))));
        assert_eq!(rig_get(&rig, "https://provider.example/api/job").await, Ok((200, json!({"done": false}))));
        assert_eq!(rig_get(&rig, "https://provider.example/api/job").await, Ok((200, json!({"done": true}))));
        let out = rig_get(&rig, "https://provider.example/api/job").await.expect_err("no answer is left");
        assert!(out.contains("no answer left for GET /api/job"), "{out}");
        assert_eq!(rig.requests().len(), 4, "the call past the last is recorded too");
    }

    /// A route declared on a full address answers that host only, and
    /// wins there over one declared on the path; every request records
    /// the whole address it went to.
    #[tokio::test]
    async fn a_route_on_a_full_address_answers_only_its_host() {
        let rig = FakeRig::new();
        rig.respond_to(Route::new("GET", "https://eu.provider.example/v1/me"), Answer::json(json!("eu")));
        rig.respond("GET", "/v1/me", json!("anywhere"));
        assert_eq!(rig_get(&rig, "https://eu.provider.example/v1/me").await, Ok((200, json!("eu"))));
        assert_eq!(rig_get(&rig, "https://us.provider.example/v1/me?x=1").await, Ok((200, json!("anywhere"))));
        let sent = rig.requests();
        assert_eq!(sent[0].url, "https://eu.provider.example/v1/me");
        assert_eq!(sent[1].url, "https://us.provider.example/v1/me?x=1");
        // Alone, a full-address route leaves every other host unanswered.
        let rig = FakeRig::new();
        rig.respond_to(Route::new("GET", "https://eu.provider.example/v1/me"), Answer::json(json!("eu")));
        let other = rig_get(&rig, "https://us.provider.example/v1/me").await.expect_err("another host");
        assert!(other.contains("no canned response for GET /v1/me") && other.contains("https://us.provider.example/v1/me"), "{other}");
    }

    /// Routes on one address are told apart by what the body holds; the
    /// one with no condition answers what the others did not.
    #[tokio::test]
    async fn a_body_condition_picks_the_route() {
        let rig = FakeRig::new();
        rig.respond_to(Route::new("POST", "/v1/chat").when_body(json!({"model": "small", "opts": {"stream": true}})), Answer::json(json!("small")));
        rig.respond_to(Route::new("POST", "/v1/chat").when_body_text("\"model\":\"large\""), Answer::json(json!("large")));
        let post = |body: Value| {
            let client = rig.state.canned_client();
            async move {
                let resp = client.post("https://provider.example/v1/chat").json(&body).send().await.map_err(crate::access::client::send_error)?;
                resp.json::<Value>().await.map_err(|e| e.to_string())
            }
        };
        assert_eq!(post(json!({"model": "small", "opts": {"stream": true, "n": 1}, "x": 2})).await, Ok(json!("small")));
        assert_eq!(post(json!({"model": "large"})).await, Ok(json!("large")));
        let unmet = post(json!({"model": "small", "opts": {"stream": false}})).await.expect_err("no condition holds");
        assert!(unmet.contains("meets none of them"), "{unmet}");
        rig.respond("POST", "/v1/chat", json!("any"));
        assert_eq!(post(json!({"model": "medium"})).await, Ok(json!("any")));
    }

    /// A redirect is followed as the real client follows one: the next
    /// request goes to the new address as a GET without the body, a hop
    /// to another host loses the credentials, and the response says
    /// where it ended.
    #[tokio::test]
    async fn a_redirect_is_followed_as_the_real_client_follows_it() {
        let rig = FakeRig::new();
        rig.respond_to(Route::new("POST", "https://a.example/start"), Answer::redirect(302, "https://b.example/next?step=2"));
        rig.respond_to(Route::new("GET", "https://b.example/next"), Answer::redirect(307, "/end"));
        rig.respond_to(Route::new("GET", "https://b.example/end"), Answer::json(json!("there")));
        let resp = rig
            .state
            .canned_client()
            .post("https://a.example/start")
            .header("authorization", "Bearer secret")
            .json(&json!({"a": 1}))
            .send()
            .await
            .expect("followed");
        assert_eq!(resp.url().as_str(), "https://b.example/end");
        assert_eq!(resp.json::<Value>().await.unwrap(), json!("there"));
        let sent = rig.requests();
        assert_eq!(sent.iter().map(|r| (r.method.as_str(), r.url.as_str())).collect::<Vec<_>>(), vec![
            ("POST", "https://a.example/start"),
            ("GET", "https://b.example/next?step=2"),
            ("GET", "https://b.example/end"),
        ]);
        assert_eq!(sent[0].header("authorization"), Some("Bearer secret"));
        assert_eq!(sent[1].header("authorization"), None, "another host does not get the credentials");
        assert_eq!((sent[1].body_text.as_deref(), sent[1].header("content-type")), (None, None));
        // A 307 on the same host keeps the method and the body.
        let rig = FakeRig::new();
        rig.respond_to(Route::new("PUT", "/a"), Answer::redirect(307, "/b"));
        rig.respond("PUT", "/b", json!("kept"));
        rig.state.canned_client().put("https://a.example/a").header("authorization", "k").body("payload").send().await.expect("followed");
        let sent = rig.requests();
        assert_eq!((sent[1].method.as_str(), sent[1].body_text.as_deref(), sent[1].header("authorization")), ("PUT", Some("payload"), Some("k")));
        // So does a 302 of anything but a POST.
        let rig = FakeRig::new();
        rig.respond_to(Route::new("PUT", "/a"), Answer::redirect(302, "/b"));
        rig.respond("PUT", "/b", json!("kept"));
        rig.state.canned_client().put("https://a.example/a").body("payload").send().await.expect("followed");
        assert_eq!(rig.requests()[1].body_text.as_deref(), Some("payload"));
        // A loop ends as the client ends one.
        let rig = FakeRig::new();
        rig.respond_to(Route::new("GET", "/loop"), Answer::redirect(302, "/loop"));
        let looped = rig_get(&rig, "https://a.example/loop").await.expect_err("a loop");
        assert!(looped.contains("redirected more than 10 times"), "{looped}");
    }

    /// A private address is refused before any route is looked at, on
    /// the first request and on a redirect's hop, with the line to add;
    /// the rig's own list opens it, and so does declaring an endpoint
    /// there.
    #[tokio::test]
    async fn a_private_address_is_refused_until_the_rig_allows_it() {
        let rig = FakeRig::new();
        rig.respond("GET", "/v1/models", json!("served"));
        let refused = rig_get(&rig, "http://localhost:11434/v1/models").await.expect_err("this machine");
        assert!(refused.contains("private_hosts = [\"localhost:11434\"]"), "{refused}");
        assert!(refused.contains("rig.allow_private_host(\"localhost:11434\")"), "the lever a fake test has: {refused}");
        assert!(rig.requests().is_empty(), "nothing was sent");
        rig.respond_to(Route::new("GET", "https://cdn.example/file"), Answer::redirect(302, "http://169.254.169.254/latest/meta-data/"));
        let hop = rig_get(&rig, "https://cdn.example/file").await.expect_err("the hop is private");
        assert!(hop.contains("169.254.169.254"), "{hop}");
        assert_eq!(rig.requests().len(), 1, "only the first hop was sent");
        rig.allow_private_host("localhost:11434");
        assert_eq!(rig_get(&rig, "http://localhost:11434/v1/models").await, Ok((200, json!("served"))));
        rig.declare_endpoint("api", "http://10.0.0.7:8080");
        assert_eq!(rig_get(&rig, "http://10.0.0.7:8080/v1/models").await, Ok((200, json!("served"))));
    }

    /// A connection's requests go through its recipe's own steps before
    /// they reach the canned routes: the path prefix, the header, the
    /// base address. A value the test did not declare stands in visibly.
    #[tokio::test]
    async fn a_connection_sends_through_its_recipes_steps() {
        let spec: crate::access::spec::AccessSpec = serde_json::from_value(json!({
            "service": "probe",
            "acquisition": { "kind": "static", "ways": [{ "fields": [
                { "name": "token" }, { "name": "endpoint", "secret": false }
            ]}]},
            "auth": [
                { "kind": "base_url", "value": "{endpoint}" },
                { "kind": "path_prefix", "value": "/bot{token}" },
                { "kind": "header", "name": "X-Key", "value": "Key {token}" }
            ]
        }))
        .expect("the probe recipe parses");
        let rig = FakeRig::for_package(Arc::new(PublishedServices::new([spec])));
        rig.respond("POST", "/botfake-token/api/send", json!({"ok": 1}));
        rig.run(&ProbeNode, json!({"account": rig.access("probe")})).await.ok().expect("sent through the steps");
        let sent = rig.requests();
        assert_eq!(sent[0].url, "https://fake-endpoint.test/botfake-token/api/send");
        assert_eq!(sent[0].header("x-key"), Some("Key fake-token"));
        // Declared values take the stand-ins' place.
        let rig = rig.fresh();
        rig.connection_value("probe", "token", "t1");
        rig.connection_value("probe", "endpoint", "http://127.0.0.1:9000/store");
        // The steps apply in the order the recipe lists them, as in
        // production: the base's own path first, then the prefix in
        // front of it.
        rig.respond("POST", "/bott1/store/api/send", json!({"ok": 2}));
        rig.run(&ProbeNode, json!({"account": rig.access("probe")})).await.ok().expect("the typed address needs no allowance");
        assert_eq!(rig.requests()[0].url, "http://127.0.0.1:9000/bott1/store/api/send");
        // A rig that knows no recipe sends the request as the node wrote it.
        let bare = FakeRig::new();
        bare.respond("POST", "/api/send", json!({"ok": 3}));
        bare.run(&ProbeNode, json!({"account": bare.access("probe")})).await.ok().expect("bare");
        assert_eq!(bare.requests()[0].url, "https://provider.example/api/send");
        // A route written as the node wrote the path matches nothing, and
        // the failure says why.
        let rig = rig.fresh();
        rig.respond("POST", "/api/send", json!({"ok": 4}));
        let why = rig.run(&ProbeNode, json!({"account": rig.access("probe")})).await.result.expect_err("no route").to_string();
        assert!(why.contains("own recipe has been applied"), "{why}");
        let plain = rig_get(&rig, "https://provider.example/other").await.expect_err("no route");
        assert!(!plain.contains("recipe"), "a plain call went through none: {plain}");
    }

    /// A file that lives at a URL reads from the canned routes: whole,
    /// a part of it, and through a redirect.
    #[tokio::test]
    async fn a_url_backed_file_reads_from_the_canned_routes() {
        let rig = FakeRig::new();
        rig.respond_to(Route::new("GET", "https://files.example/doc"), Answer::redirect(302, "https://cdn.example/doc.txt"));
        rig.respond_raw("GET", "/doc.txt", 200, "text/plain", b"hello world".to_vec());
        let (handle, _ctx, _feeds) = rig.build_ctx(&ProbeNode, RUN_BODY, json!({})).expect("a ctx");
        let CaptureBox::Fake(handle) = handle else { panic!("a fake handle") };
        let (meta, stream) = handle.storage_get_url("https://files.example/doc", "application/octet-stream", "doc", 0, None).await.expect("reads");
        assert_eq!((meta.mime_type.as_str(), meta.size_bytes), ("text/plain", 11));
        assert_eq!(crate::storage::collect_stream(stream).await.unwrap(), bytes::Bytes::from_static(b"hello world"));
        let part = crate::storage::ByteRange { start: 6, end: Some(11) };
        let (_, stream) = handle.storage_get_url("https://cdn.example/doc.txt", "text/plain", "doc.txt", 0, Some(part)).await.expect("a part");
        assert_eq!(crate::storage::collect_stream(stream).await.unwrap(), bytes::Bytes::from_static(b"world"));
        assert_eq!(rig.requests().last().unwrap().header("range"), Some("bytes=6-10"));
        let gone = handle.storage_get_url("https://cdn.example/none", "text/plain", "none", 0, None).await.err().expect("no route").to_string();
        assert!(gone.contains("no canned response for GET /none"), "{gone}");
    }

    /// A node whose metadata refuses a combination of values.
    struct RuledNode;
    impl crate::node::NodeManifest for RuledNode {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "Ruled", "label": "Ruled", "description": "test-only node",
                    "inputs": [
                        {"name": "url", "type": "String", "required": false},
                        {"name": "mode", "type": "String", "required": false}
                    ],
                    "outputs": [{"name": "done", "type": "Boolean"}, {"name": "error", "type": "String"}],
                    "validate": [
                        { "when": { "kind": "all", "of": [
                              { "kind": "value", "field": "url" },
                              { "kind": "not", "of": { "kind": "value", "field": "url", "matches": "(?i)^https?://" } } ] },
                          "then": { "severity": "error", "field": "url", "message": "{field} of {id} must start with http:// or https://" } },
                        { "when": { "kind": "all", "of": [
                              { "kind": "value", "field": "mode", "equals": "strict" },
                              { "kind": "not", "of": { "kind": "output_wired", "port": "error" } } ] },
                          "then": { "severity": "error", "message": "strict mode needs the error output wired" } },
                        { "when": { "kind": "input_wired", "port": "mode" },
                          "then": { "severity": "error", "message": "a question about the program, which a test cannot answer" } }
                    ]
                }))
                .expect("ruled manifest")
            })
        }
    }
    #[async_trait::async_trait]
    impl Node for RuledNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.pulse_downstream(NodeOutput::new().set("done", true)).await
        }
    }

    /// The node type's own rules are checked on the values a test hands
    /// it, before the body, with the rule's own message; a rule about
    /// the program around the node says nothing.
    #[tokio::test]
    async fn the_node_types_rules_are_checked_before_the_body() {
        let rig = FakeRig::new();
        rig.run(&RuledNode, json!({"url": "https://example.com", "mode": "loose"})).await.ok().expect("nothing is refused");
        let refused = rig.run(&RuledNode, json!({"url": "ftp://example.com"})).await;
        assert!(refused.outputs.is_empty(), "the body did not run");
        let why = refused.result.expect_err("refused").to_string();
        assert!(why.contains(&format!("url of {NODE_UNDER_TEST_ID} must start with http:// or https://")), "{why}");
        assert!(!why.contains("wire_output"), "this rule asks nothing about the wiring: {why}");
        let why = rig.run(&RuledNode, json!({"mode": "strict"})).await.result.expect_err("error is not wired").to_string();
        assert!(why.contains("strict mode needs the error output wired"), "{why}");
        assert!(why.contains("rig.wire_output(\"error\")"), "how a test wires it: {why}");
        rig.wire_output("error");
        rig.run(&RuledNode, json!({"mode": "strict"})).await.ok().expect("wired, the rule is quiet");
    }

    /// A node polling a long job: asks for the status until it is done,
    /// racing each wait against a stop.
    struct PollingNode;
    impl crate::node::NodeManifest for PollingNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }

    #[async_trait::async_trait]
    impl Node for PollingNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let cancelled = ctx.cancellation();
            loop {
                let status = crate::access::client::get_json(
                    &ctx.http(),
                    "https://provider.example/api/job",
                    "poll the job",
                )
                .await?;
                if status["done"] == json!(true) {
                    return ctx.pulse_downstream(NodeOutput::new().set("done", true)).await;
                }
                tokio::select! {
                    err = cancelled.cancelled_err() => return Err(err),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(1)) => {}
                }
            }
        }
    }

    /// A stop pressed mid-poll ends the run cancelled after exactly the
    /// calls made before it; a stop pressed up front ends it before the
    /// first poll goes out, as the run's cancel layer does in a real run.
    #[tokio::test]
    async fn stop_after_calls_cancels_a_polling_node() {
        let rig = FakeRig::new();
        rig.respond("GET", "/api/job", json!({"done": false}));
        rig.stop_after_calls(3);
        let outcome = rig.run(&PollingNode, json!({})).await;
        assert!(
            matches!(outcome.result, Err(crate::error::WeftError::Cancelled)),
            "the run ended cancelled: {:?}",
            outcome.result
        );
        assert_eq!(rig.requests().len(), 3, "the node stopped polling at the stop");
        assert!(outcome.outputs.is_empty(), "a stopped run emits nothing");

        let rig = FakeRig::new();
        rig.respond("GET", "/api/job", json!({"done": false}));
        rig.stop_after_calls(0);
        let outcome = rig.run(&PollingNode, json!({})).await;
        assert!(matches!(outcome.result, Err(crate::error::WeftError::Cancelled)));
        assert!(rig.requests().is_empty(), "a run stopped up front sends nothing");
    }

    /// A node that steers its siblings: the fake records the tags it put
    /// on the run and every stop it asked for (with the self choice),
    /// stops nothing (there are no siblings here), and refuses a bad tag
    /// before recording anything.
    struct SteeringNode;
    impl crate::node::NodeManifest for SteeringNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for SteeringNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let text: String = ctx.inputs.get("text")?;
            ctx.tag_run([text.as_str(), "batch_a"]).await?;
            ctx.stop_tagged(text.as_str(), crate::tag::StopSelf::Keep).await?;
            ctx.stop_tagged("batch_a", crate::tag::StopSelf::Include).await?;
            // An empty tag is refused at the ctx, before the handle
            // sees it (any other string is normalized into a tag). So
            // is an empty tag list: "at least one tag" is part of the
            // ctx contract, not only the broker's.
            let bad = ctx.tag_run([""]).await;
            assert!(matches!(bad, Err(WeftError::Input(_))), "{bad:?}");
            let empty = ctx.tag_run(Vec::<String>::new()).await;
            assert!(matches!(empty, Err(WeftError::Input(_))), "{empty:?}");
            ctx.pulse_downstream(NodeOutput::new().set("done", true)).await
        }
    }

    #[tokio::test]
    async fn fake_rig_records_tags_and_stops() {
        let rig = FakeRig::new();
        rig.run(&SteeringNode, json!({"text": "user_7"}))
            .await
            .ok()
            .expect("steering run succeeds");
        assert_eq!(
            rig.run_tags(),
            vec![vec!["user_7".to_string(), "batch_a".to_string()]],
            "the refused tag was never recorded"
        );
        assert_eq!(
            rig.stops(),
            vec![
                ("user_7".to_string(), crate::tag::StopSelf::Keep),
                ("batch_a".to_string(), crate::tag::StopSelf::Include),
            ]
        );
    }

    /// An undeclared route is a loud middleware error naming the fix,
    /// surfaced through the node's own error path.
    #[tokio::test]
    async fn fake_rig_fails_loud_on_an_undeclared_route() {
        let rig = FakeRig::new();
        let outcome = rig.run(&ProbeNode, json!({"account": rig.access("probe")})).await;
        let err = outcome.result.expect_err("no canned route declared").to_string();
        assert!(err.contains("no canned response for POST /api/send"), "{err}");
        assert_eq!(rig.requests().len(), 1, "the request was still recorded");
    }

    /// A route declared to fail at the connection answers no response at
    /// all: the node's send errors, and the request is still recorded.
    #[tokio::test]
    async fn fake_rig_fails_a_call_at_the_connection() {
        let rig = FakeRig::new();
        rig.fail_connection("POST", "/api/send");
        let outcome = rig.run(&ProbeNode, json!({"account": rig.access("probe")})).await;
        let err = outcome.result.expect_err("an unreachable server fails the call").to_string();
        assert!(err.contains("connection refused"), "{err}");
        assert_eq!(rig.requests().len(), 1, "the request was still recorded");
    }

    /// A node exercising the storage verbs a fake run supports beyond a
    /// plain put: an expiring project file, an in-place replace, and a
    /// caller link.
    struct StorageProbe;
    impl crate::node::NodeManifest for StorageProbe {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for StorageProbe {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let storage = ctx.storage(crate::storage::StorageScope::Project);
            let put = storage
                .put(&b"v1"[..], "text/plain", "a.txt", Some(crate::storage::KeepTtl::Secs { secs: 60 }))
                .await?;
            let handle = crate::storage::FileHandle::from_value(&put)?;
            let replaced = storage.replace(&handle, &b"version two"[..]).await?;
            let link = storage.external_link(&handle).await?.url;
            ctx.pulse_downstream(
                NodeOutput::new().set("reply", json!({"put": put, "replaced": replaced, "link": link})),
            )
            .await
        }
    }

    #[tokio::test]
    async fn fake_rig_replaces_in_place_expires_anywhere_and_links_under_its_base() {
        let rig = FakeRig::new();
        let conn = crate::caller::FakeCallerConnection::connected(crate::caller::CallerRuntimeConfig {
            protocol: crate::signal::Protocol::Http,
            data_type: crate::signal::DataType::Json,
            backpressure: crate::signal::Backpressure::Block,
            error_mode: crate::signal::ErrorMode::Surface,
            max_inbound_bytes: 1024,
            caller_silence_secs: crate::signal::DEFAULT_CALLER_SILENCE_SECS,
            max_session_secs: 0,
            outlives_caller: false,
            inbound_window: crate::caller::DEFAULT_INBOUND_WINDOW,
            journal: crate::stream_journal::JournalPolicy::default(),
        });
        conn.set_handshake(crate::caller::LiveRequest {
            method: "GET".into(),
            path: "file".into(),
            base_url: Some("http://127.0.0.1:14111".into()),
            ..Default::default()
        });
        rig.attach_caller(conn);
        let outcome = rig.run(&StorageProbe, json!({})).await.ok().expect("the storage probe runs");
        let reply = &outcome.outputs["reply"];
        let put = crate::storage::StoredFile::from_value(&reply["put"]).unwrap();
        let replaced = crate::storage::StoredFile::from_value(&reply["replaced"]).unwrap();
        assert_eq!(replaced.key, put.key, "a replace keeps the key");
        assert_eq!((put.size_bytes, replaced.size_bytes), (2, 11));
        assert_eq!(rig.stored_bytes(&put.key).unwrap().as_ref(), b"version two");
        let meta = rig.stored_meta(&put.key).unwrap();
        assert_eq!(meta.keep_ttl_secs, Some(60), "a project file has its deadline");
        assert_eq!(rig.stored_files(&crate::storage::StorageScope::Project).unwrap().len(), 1);
        assert_eq!(
            reply["link"],
            json!(format!("{FAKE_LINK_BASE}/files/{}?ttl={}", put.key, crate::storage::DEFAULT_LINK_SECS)),
            "the link is the install's, whatever address the caller came in on"
        );
    }

    /// A canned non-2xx status exercises the node's refusal handling.
    #[tokio::test]
    async fn fake_rig_serves_canned_error_statuses() {
        let rig = FakeRig::new();
        rig.respond_status("POST", "/api/send", 403, json!({"error": "forbidden"}));
        let outcome = rig.run(&ProbeNode, json!({"account": rig.access("probe")})).await;
        let err = outcome.result.expect_err("403 surfaces").to_string();
        assert!(err.contains("403"), "{err}");
    }

    /// A node whose provider answers with the created id in a HEADER
    /// and an empty body (LinkedIn's rest.li create is the shipped
    /// case): the happy path is only testable if the rig can say so.
    struct HeaderReadingNode;
    impl crate::node::NodeManifest for HeaderReadingNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for HeaderReadingNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let access: Access = ctx.inputs.get("account")?;
            let client = ctx.client(&access).await?;
            let resp = client
                .post("https://provider.example/api/create")
                .send()
                .await
                .map_err(node_error)?;
            let id = resp
                .headers()
                .get("x-restli-id")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
                .ok_or_else(|| node_error("the create answered without an id header"))?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", json!({"id": id})).set("done", true))
                .await
        }
    }

    #[tokio::test]
    async fn a_canned_response_can_carry_headers() {
        let rig = FakeRig::new();
        rig.respond_with_headers(
            "POST",
            "/api/create",
            201,
            "application/json",
            &[("x-restli-id", "urn:li:share:42")],
            Vec::new(),
        );
        let outcome = rig
            .run(&HeaderReadingNode, json!({"account": rig.access("probe")}))
            .await
            .ok()
            .expect("the node reads the header");
        assert_eq!(outcome.outputs["reply"], json!({"id": "urn:li:share:42"}));
    }

    #[test]
    #[should_panic(expected = "content type")]
    fn a_content_type_header_is_refused_beside_the_content_type_argument() {
        let rig = FakeRig::new();
        rig.respond_with_headers(
            "GET",
            "/page",
            200,
            "application/json",
            &[("Content-Type", "text/plain")],
            Vec::new(),
        );
    }

    /// A node that publishes a connection to something it runs itself,
    /// holding the values it was built with. Its manifest publishes
    /// `probedb`, which the access node below declares.
    struct OwnConnectionNode {
        values: &'static [(&'static str, &'static str)],
    }
    fn publisher_manifest() -> &'static NodeMetadata {
        static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
        MANIFEST.get_or_init(|| {
            serde_json::from_value(json!({
                "type": "RigPublisher",
                "label": "Rig publisher",
                "description": "test-only node",
                "inputs": [],
                "outputs": [{"name": "access", "type": "Access[probedb]"}],
                "publishes": "probedb"
            }))
            .expect("publisher manifest")
        })
    }
    fn probedb_access_manifest() -> &'static NodeMetadata {
        static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
        MANIFEST.get_or_init(|| {
            serde_json::from_value(json!({
                "type": "RigProbeDbAccess",
                "label": "Rig probe database access",
                "description": "test-only node",
                "inputs": [],
                "outputs": [{"name": "access", "type": "Access[probedb]"}],
                "service": {
                    "service": "probedb",
                    "acquisition": { "kind": "static", "ways": [{ "fields": [
                        { "name": "host", "secret": false },
                        { "name": "port", "optional": true, "secret": false },
                    ]}]},
                }
            }))
            .expect("access manifest")
        })
    }
    impl crate::node::NodeManifest for OwnConnectionNode {
        fn manifest(&self) -> &'static NodeMetadata {
            publisher_manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for OwnConnectionNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let values =
                self.values.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            ctx.publish_access(values).await?;
            Ok(())
        }
    }

    /// The services the publisher's package publishes, as the build
    /// resolves them: the recipe the access node declares.
    fn probedb_package() -> Arc<PublishedServices> {
        Arc::new(PublishedServices::new([probedb_access_manifest()
            .service
            .clone()
            .expect("the access node declares the service")]))
    }

    /// A fake publish is held to the service's recipe exactly as the
    /// store holds a real one: a value the service does not declare is
    /// refused by name, and a declared set is stored as the store stores
    /// it, blanks dropped. Before this, the rig stored anything, so a
    /// node test passed on a publish production refused.
    #[tokio::test]
    async fn a_fake_publish_is_held_to_the_values_its_service_declares() {
        let rig = FakeRig::for_package(probedb_package());
        let err = rig
            .run(&OwnConnectionNode { values: &[("host", "db"), ("watchDatabase", "db_watch")] }, json!({}))
            .await
            .result
            .expect_err("an undeclared value is refused")
            .to_string();
        assert!(err.contains("'probedb' service declares no value named 'watchDatabase'"), "{err}");
        assert!(rig.published_values("probedb").is_none(), "a refused publish stores nothing");

        let rig = rig.fresh();
        rig.run(&OwnConnectionNode { values: &[("host", "db"), ("port", "  ")] }, json!({}))
            .await
            .ok()
            .expect("a declared set publishes");
        assert_eq!(
            rig.published_values("probedb"),
            Some(BTreeMap::from([("host".to_string(), "db".to_string())])),
            "stored as the store stores it, the blank optional dropped"
        );
    }

    /// A node that publishes and hands on what the publish answered.
    struct EmitsItsPublish;
    impl crate::node::NodeManifest for EmitsItsPublish {
        fn manifest(&self) -> &'static NodeMetadata {
            publisher_manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for EmitsItsPublish {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let access = ctx.publish_access(BTreeMap::from([("host".to_string(), "db".to_string())])).await?;
            ctx.pulse_downstream(NodeOutput::new().set("access", access.to_value())).await
        }
    }

    /// A fake publish answers the connection's identity the way the
    /// store does, resolved from the values it stored, so a node that
    /// shows or passes on its own connection sees in a test what it
    /// sees on an install.
    #[tokio::test]
    async fn a_fake_publish_answers_the_identity_a_real_one_does() {
        let spec: crate::access::spec::AccessSpec = serde_json::from_value(json!({
            "service": "probedb",
            "acquisition": { "kind": "static", "ways": [{ "fields": [
                { "name": "host", "secret": false },
            ]}]},
            "identity": "{host}",
        }))
        .expect("a static spec");
        let rig = FakeRig::for_package(Arc::new(PublishedServices::new([spec])));
        let outcome = rig.run(&EmitsItsPublish, json!({})).await.ok().expect("the publish passes");
        let access = Access::from_value(&outcome.outputs["access"]).expect("the node emitted its access");
        assert_eq!(access.identity(), Some("db"));
    }

    /// A node publishing a service the build resolved no recipe for has
    /// nothing to be held to, so the rig refuses loudly instead of
    /// storing whatever it was handed.
    #[tokio::test]
    async fn a_fake_publish_to_a_service_without_a_resolved_recipe_fails_loudly() {
        let rig = FakeRig::new();
        let err = rig
            .run(&OwnConnectionNode { values: &[("host", "db")] }, json!({}))
            .await
            .result
            .expect_err("no recipe, no publish");
        assert!(matches!(err, WeftError::Config(_)), "{err}");
        let err = err.to_string();
        assert!(
            err.contains("'probedb'") && err.contains("services the package's nodes publish"),
            "{err}"
        );
    }

    /// What the publishing nodes below keep: the post they published, and
    /// (for the one that asks first) the answer it was given.
    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct Publish {
        answer: Option<Value>,
        published: Option<Value>,
    }

    /// A node that publishes in a `once`, the exactly-once step: the
    /// provider call is the step's work, and the emitted id is whatever
    /// the step answered.
    struct PublishingNode;
    impl crate::node::NodeManifest for PublishingNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for PublishingNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let access: Access = ctx.inputs.get("account")?;
            let client = ctx.client(&access).await?;
            let mut state = ctx.keep(Publish::default()).await?;
            let published = state
                .once(|s| &mut s.published, async |_| {
                    crate::access::client::post_json(
                        &client,
                        "https://provider.example/api/send",
                        &json!({"text": "hello"}),
                        "publish the post",
                    )
                    .await
                })
                .await?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", published).set("done", true))
                .await
        }
    }

    /// A second run on the same rig picks the firing up from the state it
    /// saved, and the provider is not called again. This is the property a
    /// node that posts on somebody's behalf exists to keep.
    #[tokio::test]
    async fn a_saved_once_is_not_done_again_by_the_next_run_on_the_same_rig() {
        let rig = FakeRig::new();
        rig.respond("POST", "/api/send", json!({"id": "post-1"}));
        let first = rig
            .run(&PublishingNode, json!({"account": rig.access("probe")}))
            .await
            .ok()
            .expect("first run publishes");
        let second = rig
            .run(&PublishingNode, json!({"account": rig.access("probe")}))
            .await
            .ok()
            .expect("second run carries on from the saved state");

        assert_eq!(first.outputs["reply"], json!({"id": "post-1"}));
        assert_eq!(second.outputs["reply"], first.outputs["reply"], "the saved result stands");
        assert_eq!(rig.requests().len(), 1, "the provider was called once across two runs");
        assert_eq!(rig.saved_state(&PublishingNode), Some(json!({"answer": null, "published": {"id": "post-1"}})));
    }

    /// Two node types on one rig are two firings in production, with a
    /// saved state each: the second never picks up the first's.
    #[tokio::test]
    async fn another_node_on_the_same_rig_has_its_own_state() {
        let rig = FakeRig::new();
        rig.respond("POST", "/api/send", json!({"id": "post-1"}));
        rig.signal(json!({"ok": true}));
        rig.run(&AskThenPublishNode, json!({"account": rig.access("probe")}))
            .await
            .ok()
            .expect("the asking node waits, is answered, publishes");
        let other = rig
            .run(&PublishingNode, json!({"account": rig.access("probe")}))
            .await
            .ok()
            .expect("a different node runs its own body from its own state");
        assert_eq!(other.outputs["reply"], json!({"id": "post-1"}));
        assert_eq!(rig.requests().len(), 2, "each node made its own call");
    }

    /// A body that waits on a signal and then publishes: a second run on
    /// the same rig gets its saved state back, so it needs no second
    /// signal and calls the provider once.
    struct AskThenPublishNode;
    impl crate::node::NodeManifest for AskThenPublishNode {
        fn manifest(&self) -> &'static NodeMetadata {
            asking_manifest()
        }
    }
    fn asking_manifest() -> &'static NodeMetadata {
        static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
        MANIFEST.get_or_init(|| {
            let mut m = manifest().clone();
            m.node_type = "RigAsker".into();
            m
        })
    }
    #[async_trait::async_trait]
    impl Node for AskThenPublishNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let access: Access = ctx.inputs.get("account")?;
            let client = ctx.client(&access).await?;
            let mut state = ctx.keep(Publish::default()).await?;
            let answer = state
                .wait(|s| &mut s.answer, crate::signal::timer::Timer { spec: crate::signal::timer::TimerSpec::After { duration_ms: 1 } })
                .await?;
            let published = state
                .once(|s| &mut s.published, async |_| {
                    crate::access::client::post_json(
                        &client,
                        "https://provider.example/api/send",
                        &json!({"approved": answer}),
                        "publish the post",
                    )
                    .await
                })
                .await?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", published).set("done", true))
                .await
        }
    }

    #[tokio::test]
    async fn a_wait_and_a_once_both_carry_over_to_the_next_run() {
        let rig = FakeRig::new();
        rig.respond("POST", "/api/send", json!({"id": "post-1"}));
        rig.signal(json!({"ok": true}));
        rig.run(&AskThenPublishNode, json!({"account": rig.access("probe")}))
            .await
            .ok()
            .expect("first run waits, is answered, publishes");
        // No second signal queued: the saved answer stands.
        let second = rig
            .run(&AskThenPublishNode, json!({"account": rig.access("probe")}))
            .await
            .ok()
            .expect("second run carries on from the saved answer and post");
        assert_eq!(second.outputs["reply"], json!({"id": "post-1"}));
        assert_eq!(rig.requests().len(), 1, "one provider call across the two runs");
        assert_eq!(rig.awaited_signals().len(), 1, "the wait was asked once");
    }

    /// What `TimerWaiter` keeps: the answer to its wait.
    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct Waited {
        answer: Option<Value>,
    }

    /// A node that waits on a timer and sends what it answered.
    struct TimerWaiter;
    impl crate::node::NodeManifest for TimerWaiter {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for TimerWaiter {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let mut state = ctx.keep(Waited::default()).await?;
            let timer = crate::signal::timer::Timer { spec: crate::signal::timer::TimerSpec::After { duration_ms: 1 } };
            let answer = state.wait(|s| &mut s.answer, timer).await?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", answer)).await
        }
    }

    /// A wait the rig pauses at stops the run there, saving the state as
    /// the pause leaves it, and a run of the node again carries on at that
    /// wait, taking the next answer queued.
    #[tokio::test]
    async fn a_wait_paused_on_the_rig_carries_on_when_the_node_runs_again() {
        let rig = FakeRig::new();
        rig.signal_paused();
        let paused = rig.run(&TimerWaiter, json!({})).await;
        assert!(paused.paused(), "{:?}", paused.result);
        assert!(paused.outputs.get("reply").is_none(), "nothing went out before the wait");
        rig.signal(json!({"answer": 1}));
        let resumed = rig.run(&TimerWaiter, json!({})).await.ok().expect("its wait is answered");
        assert_eq!(resumed.outputs["reply"], json!({"answer": 1}));
        assert_eq!(rig.awaited_signals().len(), 2, "the wait it paused in, then the same wait again");
    }

    #[test]
    #[should_panic(expected = "not a valid header name")]
    fn a_bad_header_name_is_refused_at_declaration() {
        let rig = FakeRig::new();
        rig.respond_with_headers("GET", "/page", 200, "application/json", &[("no spaces allowed", "x")], Vec::new());
    }

    struct DoubleEmitNode;
    impl crate::node::NodeManifest for DoubleEmitNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for DoubleEmitNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.pulse_downstream(NodeOutput::new().set("done", true)).await?;
            ctx.pulse_downstream(NodeOutput::new().set("done", false)).await
        }
    }

    struct UndeclaredPortNode;
    impl crate::node::NodeManifest for UndeclaredPortNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for UndeclaredPortNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            ctx.pulse_downstream(NodeOutput::new().set("nope", 1)).await
        }
    }

    /// The rig enforces the production emission contract: one mention
    /// per port, declared ports only.
    #[tokio::test]
    async fn fake_rig_enforces_the_emission_contract() {
        let rig = FakeRig::new();
        let err = rig
            .run(&DoubleEmitNode, json!({}))
            .await
            .result
            .expect_err("double emit refused")
            .to_string();
        assert!(err.contains("twice"), "{err}");

        let err = rig
            .run(&UndeclaredPortNode, json!({}))
            .await
            .result
            .expect_err("undeclared port refused")
            .to_string();
        assert!(err.contains("undeclared output port 'nope'"), "{err}");
    }

    struct WrongTypeNode;
    impl crate::node::NodeManifest for WrongTypeNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for WrongTypeNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            // `done` is declared Boolean; a string must be refused.
            ctx.pulse_downstream(NodeOutput::new().set("done", "yes")).await
        }
    }

    /// The rig enforces production's runtime output-type check: a
    /// value the declared type does not accept fails the run loud.
    #[tokio::test]
    async fn fake_rig_enforces_the_output_type_check() {
        let rig = FakeRig::new();
        let err = rig
            .run(&WrongTypeNode, json!({}))
            .await
            .result
            .expect_err("wrong-typed emission refused")
            .to_string();
        assert!(err.contains("port 'done'"), "{err}");
        assert!(err.contains("does not accept"), "{err}");
    }

    /// A manifest whose access input requires stored values, for the
    /// connection-requirements gate below.
    fn requiring_manifest() -> &'static NodeMetadata {
        static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
        MANIFEST.get_or_init(|| {
            serde_json::from_value(json!({
                "type": "RequiringProbe",
                "label": "Requiring probe",
                "description": "test-only node",
                "inputs": [
                    {"name": "account", "type": "Access", "required": true,
                     "requiresValues": ["smtpHost"],
                     "requiresScopes": ["mail.send"]}
                ],
                "outputs": [{"name": "done", "type": "Boolean"}]
            }))
            .expect("requiring manifest")
        })
    }

    struct RequiringNode;
    impl crate::node::NodeManifest for RequiringNode {
        fn manifest(&self) -> &'static NodeMetadata {
            requiring_manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for RequiringNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let access: Access = ctx.inputs.get("account")?;
            let _conn = ctx.open(&access).await?;
            ctx.pulse_downstream(NodeOutput::new().set("done", true)).await
        }
    }

    /// Opening a connection checks the input's required stored values
    /// (always) and its required permissions (only once a granted set
    /// is declared for the service).
    #[tokio::test]
    async fn open_connection_enforces_required_values_and_permissions() {
        // Missing required value: loud, names the declaring call.
        let rig = FakeRig::new();
        let err = rig
            .run(&RequiringNode, json!({"account": rig.access("mail")}))
            .await
            .result
            .expect_err("missing value refused")
            .to_string();
        assert!(err.contains("no value 'smtpHost'"), "{err}");
        assert!(err.contains("rig.connection_value(\"mail\", \"smtpHost\""), "{err}");

        // Value present, no permissions declared: the permission check
        // is skipped and the run succeeds.
        let rig = FakeRig::new();
        rig.connection_value("mail", "smtpHost", "smtp.example.com");
        rig.run(&RequiringNode, json!({"account": rig.access("mail")}))
            .await
            .ok()
            .expect("no declared granted set skips the permission check");

        // A declared granted set missing the required permission: loud.
        let rig = FakeRig::new();
        rig.connection_value("mail", "smtpHost", "smtp.example.com");
        rig.connection_permissions("mail", &["mail.read"]);
        let err = rig
            .run(&RequiringNode, json!({"account": rig.access("mail")}))
            .await
            .result
            .expect_err("missing permission refused")
            .to_string();
        assert!(err.contains("lacks permission 'mail.send'"), "{err}");

        // The granted set covering the requirement passes.
        let rig = FakeRig::new();
        rig.connection_value("mail", "smtpHost", "smtp.example.com");
        rig.connection_permissions("mail", &["mail.read", "mail.send"]);
        rig.run(&RequiringNode, json!({"account": rig.access("mail")}))
            .await
            .ok()
            .expect("covered requirements pass");
    }

    /// A node renewing its connection the way `script` says, on the rig
    /// it is run on, so it can change the stored row between its open and
    /// its renewal; it puts the token it ends with on `token`.
    struct RenewingNode {
        rig: FakeRig,
        script: Renew,
    }

    enum Renew {
        /// Renews with no open before it in the firing.
        Unopened,
        /// Opens, then renews what it was handed.
        Held,
        /// Opens, another renewal changes the row, then renews.
        AfterAnother,
    }

    impl crate::node::NodeManifest for RenewingNode {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "RenewingProbe",
                    "label": "Renewing probe",
                    "description": "test-only node",
                    "inputs": [{"name": "account", "type": "Access", "required": true}],
                    "outputs": [{"name": "token", "type": "String"}]
                }))
                .expect("renewing manifest")
            })
        }
    }
    #[async_trait::async_trait]
    impl Node for RenewingNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let access: Access = ctx.inputs.get("account")?;
            let renewed = match self.script {
                Renew::Unopened => ctx.renew(&access).await?,
                Renew::Held => {
                    let _conn = ctx.open(&access).await?;
                    ctx.renew(&access).await?
                }
                Renew::AfterAnother => {
                    let _conn = ctx.open(&access).await?;
                    self.rig.connection_value("login", "token", "renewed by another run");
                    ctx.renew(&access).await?
                }
            };
            let token = renewed.value("token")?.to_string();
            ctx.pulse_downstream(NodeOutput::new().set("token", token)).await
        }
    }

    /// The rig holds a renewal to what production holds it to: an open of
    /// the connection earlier in the firing, one renewal of what it was
    /// handed, and none when another renewal already changed the row.
    #[tokio::test]
    async fn a_renewal_renews_what_the_firing_was_handed_once() {
        let renew = |script: Renew, renewal: Option<Result<&'static [(&'static str, &'static str)], &'static str>>| async move {
            let rig = FakeRig::new();
            rig.connection_value("login", "token", "old");
            if let Some(renewal) = renewal {
                rig.connection_renewal("login", renewal);
            }
            let node = RenewingNode { rig: rig.clone(), script };
            let result = rig.run(&node, json!({"account": rig.access("login")})).await;
            let outcome = result.result.map(|()| result.outputs.get("token").cloned()).map_err(|e| e.to_string());
            (outcome, rig.connection_renewals("login"))
        };
        const NEW: &[(&str, &str)] = &[("token", "new")];
        let (outcome, renewals) = renew(Renew::Unopened, Some(Ok(NEW))).await;
        assert!(outcome.unwrap_err().contains("has not opened it in this firing"));
        assert_eq!(renewals, 0);

        let (outcome, renewals) = renew(Renew::Held, Some(Ok(NEW))).await;
        assert_eq!(outcome.unwrap(), Some(json!("new")));
        assert_eq!(renewals, 1, "one renewal of what it held");

        let (outcome, renewals) = renew(Renew::AfterAnother, Some(Ok(NEW))).await;
        assert_eq!(outcome.unwrap(), Some(json!("renewed by another run")), "handed the newer values");
        assert_eq!(renewals, 0, "nothing reached the provider");

        let (outcome, _) = renew(Renew::Held, Some(Err("the refresh token was revoked"))).await;
        assert!(outcome.unwrap_err().contains("needs reconnecting: the refresh token was revoked"));
        let (outcome, _) = renew(Renew::Held, None).await;
        assert!(outcome.unwrap_err().contains("declares no renewal"));
    }

    struct AwaitingNode;
    impl crate::node::NodeManifest for AwaitingNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for AwaitingNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let mut state = ctx.keep(Waited::default()).await?;
            let answer = state
                .wait(|s| &mut s.answer, crate::signal::timer::Timer { spec: crate::signal::timer::TimerSpec::After { duration_ms: 1 } })
                .await?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", answer)).await
        }
    }

    /// A canned signal answers a waiting node; an empty queue is a loud
    /// error naming the missing declaration.
    #[tokio::test]
    async fn canned_signals_answer_a_waiting_node() {
        let rig = FakeRig::new();
        rig.signal(json!({"answer": 42}));
        let outcome = rig
            .run(&AwaitingNode, json!({}))
            .await
            .ok()
            .expect("answered with the canned payload");
        assert_eq!(outcome.outputs["reply"], json!({"answer": 42}));

        let rig = FakeRig::new();
        let err = rig
            .run(&AwaitingNode, json!({}))
            .await
            .result
            .expect_err("empty queue is loud")
            .to_string();
        assert!(err.contains("declared no answer"), "{err}");
    }

    /// What `StreamConsumerNode` keeps: what it took so far, and (when it
    /// waits) the answer its wait got.
    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct Taking {
        next: Option<f64>,
        taken: Vec<f64>,
        answer: Option<Value>,
    }

    /// A stream-consuming test node: takes its `rows` stream item by item,
    /// keeping each in its state, and emits the gathered items; with
    /// `waits`, it waits on a signal after its first item (a stream
    /// consumer may wait like any node).
    struct StreamConsumerNode {
        waits: bool,
    }
    impl crate::node::NodeManifest for StreamConsumerNode {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "RigStreamConsumer",
                    "label": "Rig stream consumer",
                    "description": "test-only stream consumer",
                    "inputs": [
                        {"name": "rows", "type": "Generator[Number]", "required": true}
                    ],
                    "outputs": [{"name": "reply", "type": "JsonDict"}]
                }))
                .expect("stream consumer manifest")
            })
        }
    }
    #[async_trait::async_trait]
    impl Node for StreamConsumerNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let mut state = ctx.keep(Taking::default()).await?;
            let mut rows = ctx.inputs.get::<crate::generator::Generator<f64>>("rows")?;
            // Through the state: a direct pull before the wait would be read
            // again, and lost, when the body runs again.
            while let Some(n) = state.read(|s| &mut s.next, &mut rows).await? {
                state.taken.push(n);
                state.next = None;
                state.save().await?;
                if self.waits && state.taken.len() == 1 {
                    state.wait(|s| &mut s.answer, crate::signal::timer::Timer { spec: crate::signal::timer::TimerSpec::After { duration_ms: 1 } }).await?;
                }
            }
            let taken = state.taken.clone();
            ctx.pulse_downstream(NodeOutput::new().set("reply", json!({ "taken": taken, "answer": state.answer })))
                .await
        }
    }

    /// The acceptance test for the rig's generator-input path: the
    /// seeded array becomes a LIVE feed the body's pull loop drains
    /// (the marker must stay resolvable for the whole run).
    #[tokio::test]
    async fn a_generator_input_feeds_the_bodys_pull_loop() {
        let rig = FakeRig::new();
        let outcome = rig
            .run(&StreamConsumerNode { waits: false }, json!({"rows": [1, 2, 3]}))
            .await
            .ok()
            .expect("the consumer drains the seeded stream");
        assert_eq!(outcome.outputs["reply"], json!({"taken": [1.0, 2.0, 3.0], "answer": null}));
    }

    /// A stream consumer waits like any node, and a run again on the same
    /// rig carries on past what it took: its state holds the items, and
    /// its feed starts after them.
    #[tokio::test]
    async fn a_stream_consumer_waits_and_carries_on_past_what_it_took() {
        let rig = FakeRig::new();
        rig.signal(json!({"answer": 42}));
        let outcome = rig
            .run(&StreamConsumerNode { waits: true }, json!({"rows": [1, 2, 3]}))
            .await
            .ok()
            .expect("a stream consumer may wait");
        assert_eq!(outcome.outputs["reply"], json!({"taken": [1.0, 2.0, 3.0], "answer": {"answer": 42}}));
        let again = rig
            .run(&StreamConsumerNode { waits: true }, json!({"rows": [1, 2, 3]}))
            .await
            .ok()
            .expect("a run again carries on from the saved state");
        assert_eq!(again.outputs["reply"], json!({"taken": [1.0, 2.0, 3.0], "answer": {"answer": 42}}), "nothing taken twice");
    }

    /// A body that emits on an ordinary port, waits, then emits more: both
    /// values land.
    struct EmitThenAwaitNode;
    impl crate::node::NodeManifest for EmitThenAwaitNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for EmitThenAwaitNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let mut state = ctx.keep(Waited::default()).await?;
            ctx.pulse_downstream(NodeOutput::new().set("done", json!(true))).await?;
            let answer = state
                .wait(|s| &mut s.answer, crate::signal::timer::Timer { spec: crate::signal::timer::TimerSpec::After { duration_ms: 1 } })
                .await?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", answer)).await
        }
    }

    #[tokio::test]
    async fn an_emit_then_wait_then_emit_lands_both_values() {
        let rig = FakeRig::new();
        rig.signal(json!({"answer": 42}));
        let outcome = rig.run(&EmitThenAwaitNode, json!({})).await;
        outcome.result.as_ref().expect("emit, wait, emit is allowed on ordinary ports");
        assert_eq!(outcome.outputs["done"], json!(true));
        assert_eq!(outcome.outputs["reply"], json!({"answer": 42}));
    }

    /// A body that yields on a stream then waits: a stream producer may
    /// wait like any node now, its items numbered across a pause.
    struct YieldThenAwaitNode;
    impl crate::node::NodeManifest for YieldThenAwaitNode {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "RigStreamProducer",
                    "label": "Rig stream producer",
                    "description": "test-only stream producer",
                    "inputs": [],
                    "outputs": [{"name": "rows", "type": "Generator[Number]"}]
                }))
                .expect("stream producer manifest")
            })
        }
    }
    #[async_trait::async_trait]
    impl Node for YieldThenAwaitNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let mut state = ctx.keep(Waited::default()).await?;
            ctx.yield_downstream(NodeOutput::new().set("rows", json!(1)), &mut state).await?;
            state.wait(|s| &mut s.answer, crate::signal::timer::Timer { spec: crate::signal::timer::TimerSpec::After { duration_ms: 1 } }).await?;
            ctx.yield_downstream(NodeOutput::new().set("rows", json!(2)), &mut state).await
        }
    }

    #[tokio::test]
    async fn a_yield_then_wait_then_yield_lands_every_item() {
        let rig = FakeRig::new();
        rig.signal(json!({"answer": 42}));
        let outcome = rig.run(&YieldThenAwaitNode, json!({})).await;
        outcome.result.as_ref().expect("a stream producer may wait");
        assert_eq!(outcome.outputs["rows"], json!([1, 2]));
    }

    struct WakeEchoNode;
    impl crate::node::NodeManifest for WakeEchoNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for WakeEchoNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let event: Value = ctx.wake.get("event")?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", event)).await
        }
    }

    /// `rig.wake` emulates a trigger firing: the payload lands on
    /// `ctx.wake` for exactly one run.
    #[tokio::test]
    async fn a_wake_payload_reaches_the_firing_trigger() {
        let rig = FakeRig::new();
        rig.wake(json!({"event": {"kind": "message"}}));
        let outcome = rig
            .run(&WakeEchoNode, json!({}))
            .await
            .ok()
            .expect("wake fields readable");
        assert_eq!(outcome.outputs["reply"], json!({"kind": "message"}));

        // Consumed: a second run has no wake payload.
        let outcome = rig.run(&WakeEchoNode, json!({})).await;
        assert!(outcome.result.is_err(), "no wake on the second run");
    }

    struct StorageRoundTripNode;
    impl crate::node::NodeManifest for StorageRoundTripNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for StorageRoundTripNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let storage = ctx.storage(crate::storage::StorageScope::Run);
            let stored = storage.put(bytes::Bytes::from_static(b"hello"), "text/plain", "h.txt", None).await?;
            let handle = crate::storage::FileHandle::from_value(&stored)
                .map_err(|e| node_error(format!("parse stored value: {e}")))?;
            let (meta, bytes) = storage.get_bytes(&handle).await?;
            ctx.pulse_downstream(
                NodeOutput::new()
                    .set("reply", json!({
                        "text": String::from_utf8_lossy(&bytes),
                        "mime": meta.mime_type,
                    }))
                    .set("done", true),
            )
            .await
        }
    }

    /// In-memory storage round-trips bytes and metadata.
    #[tokio::test]
    async fn fake_storage_round_trips() {
        let rig = FakeRig::new();
        let outcome = rig
            .run(&StorageRoundTripNode, json!({}))
            .await
            .ok()
            .expect("round trip");
        assert_eq!(
            outcome.outputs["reply"],
            json!({"text": "hello", "mime": "text/plain"})
        );
    }

    /// The module's central promise: a panicking test body fails THAT
    /// test (an error carrying the assertion's own message), never the
    /// runner.
    #[tokio::test]
    async fn a_panicking_body_fails_its_own_test_only() {
        let basic = NodeTest::basic("panics", || panic!("left != right: 1 vs 2"));
        let err = basic.run_basic().expect_err("panic becomes a failure").to_string();
        assert!(err.contains("'panics' panicked"), "{err}");
        assert!(err.contains("left != right"), "the assertion message survives: {err}");

        let fake = NodeTest::fake("fake_panics", |_rig| async {
            assert_eq!(1, 2, "fake body assertion");
            Ok(())
        });
        let err = fake.run_fake(Arc::default()).await.expect_err("async panic too").to_string();
        assert!(err.contains("panicked"), "{err}");
    }

    /// The other half of that promise: a test that never RETURNS fails
    /// by name too. Before this, the suite stalled and whoever killed
    /// it got no test name at all, so the only way to find the culprit
    /// was to run them one at a time.
    #[tokio::test]
    async fn a_hanging_body_fails_by_name_instead_of_stalling_the_suite() {
        let hangs = NodeTest::fake("hangs", |_rig| async {
            std::future::pending::<()>().await;
            Ok(())
        });
        let err = hangs
            .run_fake_within(Arc::default(), std::time::Duration::from_millis(20))
            .await
            .expect_err("a hang is a failure")
            .to_string();
        assert!(err.contains("'hangs'"), "the culprit is named: {err}");
        assert!(err.contains("nothing closes"), "it says what usually causes it: {err}");
    }

    /// Running a test through the wrong tier's runner is a loud
    /// config error naming both tiers.
    #[tokio::test]
    async fn tier_mismatch_is_a_loud_error() {
        let fake = NodeTest::fake("f", |_rig| async { Ok(()) });
        let err = fake.run_basic().expect_err("fake is not basic").to_string();
        assert!(err.contains("fake-tier, not basic"), "{err}");

        let basic = NodeTest::basic("b", || Ok(()));
        let err = basic.run_fake(Arc::default()).await.expect_err("basic is not fake").to_string();
        assert!(err.contains("basic-tier, not fake"), "{err}");
        let err = basic
            .run_live(LiveRig::new(
                Arc::new(|_, _| Err(WeftError::Config("unused".into()))),
                [Access::new("c", "svc", None)],
                Default::default(),
            ))
            .await
            .expect_err("basic is not live")
            .to_string();
        assert!(err.contains("basic-tier, not live"), "{err}");
    }

    /// Declaring the same (method, path) twice is a loud refusal, not
    /// a silent overwrite.
    #[test]
    #[should_panic(expected = "already declared")]
    fn duplicate_canned_routes_are_refused() {
        let rig = FakeRig::new();
        rig.respond("GET", "/page", json!({"n": 1}));
        rig.respond("GET", "/page", json!({"n": 2}));
    }

    /// A canned 3xx would hand the node a raw redirect production's
    /// client never surfaces (it follows them); refused at declaration.
    #[test]
    #[should_panic(expected = "a redirect is declared with rig.respond_to")]
    fn canned_redirect_statuses_are_refused() {
        let rig = FakeRig::new();
        rig.respond_status("GET", "/page", 302, json!({}));
    }

    /// Canonicalization is byte-exact: two opaque binary tokens that
    /// both decode to invalid UTF-8 stay DISTINCT declarations (a
    /// text-lossy canonical form would merge them and panic here).
    #[test]
    fn binary_query_tokens_stay_distinct() {
        let rig = FakeRig::new();
        rig.respond("GET", "/page?cursor=%FF%FE", json!({"n": 1}));
        rig.respond("GET", "/page?cursor=%FE%FF", json!({"n": 2}));
    }

    /// A node using the PLAIN client (`ctx.http()`) is answered from
    /// the same canned routes: a fake run can never reach the real
    /// network.
    struct PlainHttpNode;
    impl crate::node::NodeManifest for PlainHttpNode {
        fn manifest(&self) -> &'static NodeMetadata {
            manifest()
        }
    }
    #[async_trait::async_trait]
    impl Node for PlainHttpNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let resp = ctx
                .http()
                .get("https://public.example/feed?page=2&size=10")
                .send()
                .await
                .map_err(|e| node_error(format!("plain fetch: {e}")))?;
            let body: Value = resp.json().await.map_err(|e| node_error(format!("json: {e}")))?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", body).set("done", true)).await
        }
    }

    /// Plain HTTP is canned, and a queried declaration matches by
    /// query PARAMETER SET (order never matters); an unmatched query
    /// on a path with queried declarations fails loud instead of
    /// receiving the wrong page.
    #[tokio::test]
    async fn plain_http_is_canned_and_queries_match_as_sets() {
        let rig = FakeRig::new();
        // Declared in the opposite parameter order: still matches.
        rig.respond("GET", "/feed?size=10&page=2", json!({"page": 2}));
        let outcome = rig.run(&PlainHttpNode, json!({})).await.ok().expect("plain canned");
        assert_eq!(outcome.outputs["reply"], json!({"page": 2}));

        // A different query on the same path: loud, names the declared
        // pages, never answers the wrong one.
        let rig = FakeRig::new();
        rig.respond("GET", "/feed?size=10&page=3", json!({"page": 3}));
        let outcome = rig.run(&PlainHttpNode, json!({})).await;
        let err = outcome.result.expect_err("unmatched query is loud").to_string();
        assert!(err.contains("declared on this path"), "{err}");

        // With no canned route at all, the plain call is refused (it
        // must never fall through to the network).
        let rig = FakeRig::new();
        let outcome = rig.run(&PlainHttpNode, json!({})).await;
        let err = outcome.result.expect_err("no route, no network").to_string();
        assert!(err.contains("no canned response for GET /feed"), "{err}");
    }

    /// A node that reaches an endpoint another infra node shared: the
    /// `Infra` handle on its `service` input, one action through it.
    struct SharedInfraNode;
    impl crate::node::NodeManifest for SharedInfraNode {
        fn manifest(&self) -> &'static NodeMetadata {
            static MANIFEST: std::sync::OnceLock<NodeMetadata> = std::sync::OnceLock::new();
            MANIFEST.get_or_init(|| {
                serde_json::from_value(json!({
                    "type": "SharedInfraProbe",
                    "label": "Shared infra probe",
                    "description": "test-only node",
                    "inputs": [{"name": "service", "type": "Infra", "required": true}],
                    "outputs": [{"name": "reply", "type": "JsonDict"}]
                }))
                .expect("shared infra manifest")
            })
        }
    }
    #[async_trait::async_trait]
    impl Node for SharedInfraNode {
        async fn run(&self, ctx: RunContext) -> WeftResult<()> {
            let service: crate::infra::InfraHandle = ctx.inputs.get("service")?;
            let reply = ctx.endpoint_of(&service).await?.action("ping", json!({"n": 1})).await?;
            ctx.pulse_downstream(NodeOutput::new().set("reply", reply)).await
        }
    }

    /// Another node's endpoint resolves through the same seam as the
    /// node's own, an action speaks the envelope, and the refusal a
    /// service answers with a 200 fails the node naming the action.
    #[tokio::test]
    async fn a_shared_infra_handle_resolves_and_speaks_the_action_envelope() {
        let rig = FakeRig::new();
        let service = rig.declare_infra("whatsapp", "api", "http://whatsapp:8090");
        rig.answer_infra("whatsapp", "api", EndpointMethod::Post, "/action", json!({"result": {"pong": 1}}));
        let outcome = rig.run(&SharedInfraNode, json!({"service": service.clone()})).await.ok().expect("resolves");
        assert_eq!(outcome.outputs["reply"], json!({"pong": 1}));
        let calls = rig.endpoint_calls();
        assert_eq!((calls[0].place.as_str(), calls[0].endpoint.as_str()), ("whatsapp", "api"));
        assert_eq!(calls[0].body, Some(json!({"action": "ping", "payload": {"n": 1}})));

        rig.answer_infra("whatsapp", "api", EndpointMethod::Post, "/action", json!({"result": {"error": "not paired"}}));
        let err = rig.run(&SharedInfraNode, json!({"service": service})).await.result.expect_err("refused");
        assert!(err.to_string().contains("ping: not paired"), "{err}");
    }

    /// A handle naming infra nobody declared fails the way an
    /// unprovisioned endpoint does, and a URL is not a handle at all.
    #[tokio::test]
    async fn an_unknown_handle_or_a_url_is_refused() {
        let rig = FakeRig::new();
        let stray = crate::infra::InfraHandle::new("elsewhere", "api", None).to_value();
        let err = rig.run(&SharedInfraNode, json!({"service": stray})).await.result.expect_err("unknown");
        assert!(err.to_string().contains("rig.declare_infra(\"elsewhere\""), "{err}");

        let err = rig
            .run(&SharedInfraNode, json!({"service": "http://whatsapp:8090"}))
            .await
            .result
            .expect_err("a url is not a handle");
        assert!(err.to_string().contains("infra"), "{err}");
    }
}
