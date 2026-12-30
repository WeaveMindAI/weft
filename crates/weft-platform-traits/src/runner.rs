//! Where a project's workers run, and how weft reaches them.
//!
//! A worker is the project's compiled program serving HTTP. Weft does not
//! keep workers running and hand them work from a queue: it CALLS a worker
//! for each run (`POST /run/<run_id>`, or the caller's own
//! forwarded request for a live one), and the worker answers when the
//! run ends or waits on something outside it. That is the whole
//! protocol, and it is weft's, the same on every platform (see
//! `weft_engine::worker_server`).
//!
//! What differs per platform is only where that HTTP server lives and how
//! to get an address for it, which is what this trait answers: a process
//! on the machine started on demand, or a Cloud Run service.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use weft_core::workers::WorkerSettings;
use weft_process::worker::{worker_auth_value, WORKER_ANSWER_HEADER};

/// Everything the platform needs to run one project's workers at one
/// image. A project can have several images live at once (a new build
/// while older runs still resume on the image they started on), so
/// the image is part of the target, not a property of the project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerTarget {
    pub tenant: String,
    pub project: uuid::Uuid,
    /// The worker to run, by its image ref (content-addressed by its
    /// binary hash): an image on the cloud, a program compiled on the
    /// machine on a local install (`weft_core::builds::WORKER_REPO`).
    pub image: String,
    /// The program's binary the worker holds, whose routes the worker
    /// serves; `None` for a node-test server, which serves no routes.
    pub binary_hash: Option<String>,
    pub settings: WorkerSettings,
}

/// Where each project's folder is on this machine: its folder working
/// copy's path, when that working copy is on this machine. A platform
/// whose workers run as processes on the machine runs each in its
/// project's folder, and asks only when it starts one.
#[async_trait]
pub trait ProjectFolders: Send + Sync {
    /// `project`'s folder on this machine; `None` when it has none here.
    async fn folder(&self, project: uuid::Uuid) -> anyhow::Result<Option<std::path::PathBuf>>;
}

/// How one call to a worker's address ended, as far as the address goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerCall {
    /// No answer came back. `connect` is a failure to reach the address
    /// at all (no such host, connection refused), as opposed to one that
    /// broke later (a timeout, a cut body).
    NoAnswer { connect: bool },
    /// Something answered with `status`; `from_worker` is whether it
    /// carried [`WORKER_ANSWER_HEADER`].
    Answered { status: u16, from_worker: bool },
}

impl WorkerCall {
    /// A call that got no answer back.
    pub fn no_answer(e: &reqwest::Error) -> Self {
        WorkerCall::NoAnswer { connect: e.is_connect() }
    }

    /// A call answered with `status` and `headers`.
    pub fn answered(status: reqwest::StatusCode, headers: &reqwest::header::HeaderMap) -> Self {
        WorkerCall::Answered { status: status.as_u16(), from_worker: headers.contains_key(WORKER_ANSWER_HEADER) }
    }

    /// Whether this call is evidence that the address no longer leads to
    /// the project's workers, so a remembered copy of it must go.
    ///
    /// Only evidence counts: a platform's own "busy" answers (Cloud Run's
    /// 429 when no instance is free, its 503 while scaling up, a proxy's
    /// 502) say nothing about the address, and forgetting on them would
    /// make every overflowing request of a burst pay a platform lookup.
    /// What does count is an address that cannot be reached at all and
    /// the platform's own 404 (the service was deleted). The platform's
    /// 403 does not: the address is still right, and forgetting it would
    /// make every call pay two admin reads for as long as the refusal
    /// lasts. It reaches the caller as [`WorkerCall::platform_refused`].
    pub fn address_is_gone(self) -> bool {
        match self {
            WorkerCall::NoAnswer { connect } => connect,
            WorkerCall::Answered { status, from_worker } => !from_worker && status == 404,
        }
    }

    /// The platform itself refused weft's call (Cloud Run's 403: weft's
    /// account may not invoke the service), as opposed to the program
    /// answering 403. A caller names this in its error, since the program
    /// never saw the call.
    pub fn platform_refused(self) -> bool {
        matches!(self, WorkerCall::Answered { status: 403, from_worker: false })
    }
}

/// What an answer to a hand-over that is not a success says about the
/// work handed over. The one reading of it, for a queued run
/// (`weft_dispatcher::delivery`) and for a trigger's event
/// ([`event_waits_on`]) alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotTaken {
    /// The worker's own busy `503` (`weft_engine::busy`, a worker stopping).
    WorkerBusy,
    /// The worker answered any other error: a no from it.
    WorkerRefused,
    /// The platform answered a client error in the worker's place (its
    /// `403`: weft's account may not invoke it): a no from it.
    PlatformRefused,
    /// The platform answered in the worker's place that it could not
    /// serve the call now (`429` with no copy free, `502`/`503`/`504`
    /// while scaling, `404` for a service gone, `408`): no answer from
    /// the workers.
    NoAnswer,
}

impl NotTaken {
    pub fn of(call: WorkerCall) -> Self {
        match call {
            WorkerCall::Answered { status: 503, from_worker: true } => NotTaken::WorkerBusy,
            WorkerCall::Answered { from_worker: true, .. } => NotTaken::WorkerRefused,
            WorkerCall::Answered { status, from_worker: false } if (400..500).contains(&status) && !matches!(status, 404 | 408 | 429) => {
                NotTaken::PlatformRefused
            }
            WorkerCall::Answered { .. } | WorkerCall::NoAnswer { .. } => NotTaken::NoAnswer,
        }
    }
}

/// A hand-over the worker at an address answered with something other
/// than a success: what the answer says ([`NotTaken`]), and the words for
/// it. [`HandOverNotTaken::of`] finds it in an error.
#[derive(Debug)]
pub struct HandOverNotTaken {
    pub said: NotTaken,
    pub why: String,
}

impl std::fmt::Display for HandOverNotTaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why)
    }
}

impl std::error::Error for HandOverNotTaken {}

impl HandOverNotTaken {
    /// What the worker's answer said, when `e` is (or wraps) one.
    pub fn of(e: &anyhow::Error) -> Option<NotTaken> {
        e.downcast_ref::<HandOverNotTaken>().map(|not_taken| not_taken.said)
    }
}

/// The answer of the worker at `at` to a hand-over, when it took it; its
/// [`HandOverNotTaken`] otherwise, read off the status and who gave it
/// ([`NotTaken::of`]). Every hand-over reads its answer through here.
pub async fn taken(answer: reqwest::Response, at: &str) -> anyhow::Result<reqwest::Response> {
    let status = answer.status();
    if status.is_success() {
        return Ok(answer);
    }
    let call = WorkerCall::answered(status, answer.headers());
    let body = answer.text().await.unwrap_or_else(|e| format!("(its body could not be read: {e})"));
    let said = NotTaken::of(call);
    let why = match said {
        NotTaken::WorkerBusy => format!("the worker at {at} is busy ({status}): {body}"),
        NotTaken::WorkerRefused => format!("the worker answered {status}: {body}"),
        NotTaken::PlatformRefused if call.platform_refused() => {
            format!("the platform refused weft's call to the worker at {at} ({status}): weft's account may not invoke it")
        }
        NotTaken::PlatformRefused => format!("the platform refused weft's call to the worker at {at} ({status}): {body}"),
        NotTaken::NoAnswer => format!("the platform could not serve weft's call to the worker at {at} now ({status}): {body}"),
    };
    Err(HandOverNotTaken { said, why }.into())
}

/// What a trigger's event waits on in its queue after a hand-over to its
/// worker failed with `e`. A worker that is up and busy, or stopping
/// ([`NotTaken::WorkerBusy`]), and one still starting ([`WorkerStarting`])
/// did not fail: the event waits for room, tried again after a growing
/// pause, and no failure is counted. Anything else (a no, no answer at
/// all) is a failed hand-over, and a few of those in a row stop the queue.
pub fn event_waits_on(e: &anyhow::Error) -> weft_core::door_fire::WaitsOn {
    use weft_core::door_fire::WaitsOn;
    if WorkerStarting::is(e) || HandOverNotTaken::of(e) == Some(NotTaken::WorkerBusy) {
        return WaitsOn::Room;
    }
    WaitsOn::Failure
}

/// How long a caller of [`Runner::endpoint`] will wait on a bring-up of the project's workers. The caller says it,
/// so no caller loops on [`WorkerStarting`] to wait longer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Patience {
    /// Hold for the platform's short hold, then hear [`WorkerStarting`]
    /// while the bring-up goes on. For a caller that can give its work
    /// back and ask again (a delivery under a lease, a live caller).
    Brief,
    /// Wait until the bring-up lands or fails. For a caller whose whole
    /// job is this one call (a node test).
    ToTheEnd,
}

/// The answer [`Runner::endpoint`] gives a
/// [`Patience::Brief`] caller when the project's workers are being
/// brought up (a deploy or its revision still settling) and did not
/// become ready within the platform's short hold. Nothing failed: the bring-up goes on without the caller, so a
/// caller gives its work back and asks again later instead of holding it
/// through a wait of minutes. [`WorkerStarting::is`] recognizes it.
#[derive(Debug)]
pub struct WorkerStarting {
    /// What is starting, in the platform's own name for it.
    pub what: String,
}

impl std::fmt::Display for WorkerStarting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the program's worker ({}) is still starting", self.what)
    }
}

impl std::error::Error for WorkerStarting {}

impl WorkerStarting {
    /// Whether `e` is (or wraps) this answer.
    pub fn is(e: &anyhow::Error) -> bool {
        e.downcast_ref::<WorkerStarting>().is_some()
    }
}

/// The answer [`Runner::endpoint`] gives when the platform refused weft's
/// own call to bring up or find the project's workers (permission denied,
/// a quota reached, a request it calls invalid): a definite no, unlike an
/// API that timed out or never answered. `why` is the platform's answer in
/// words. [`PlatformRefused::is`] recognizes it.
#[derive(Debug)]
pub struct PlatformRefused {
    pub why: String,
}

impl std::fmt::Display for PlatformRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the platform refused weft's call: {}", self.why)
    }
}

impl std::error::Error for PlatformRefused {}

impl PlatformRefused {
    /// Whether `e` is (or wraps) this answer.
    pub fn is(e: &anyhow::Error) -> bool {
        e.downcast_ref::<PlatformRefused>().is_some()
    }
}

/// The answer [`Runner::endpoint`] gives when the workers of the build
/// asked for cannot run at all: started, they exit (a local process, a
/// Cloud Run revision that failed), or the build's program is gone. A definite answer about that build, which no
/// retry changes: what runs on it ends at once and says so, rather than
/// waiting for a worker that will never come. [`WorkerWontStart::is`]
/// recognizes it.
#[derive(Debug)]
pub struct WorkerWontStart {
    /// Why, in the platform's words (its last lines, its reason).
    pub why: String,
}

impl std::fmt::Display for WorkerWontStart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the worker of this build cannot start: {}", self.why)
    }
}

impl std::error::Error for WorkerWontStart {}

impl WorkerWontStart {
    /// Whether `e` is (or wraps) this answer.
    pub fn is(e: &anyhow::Error) -> bool {
        e.downcast_ref::<WorkerWontStart>().is_some()
    }
}

/// The port [`Runner::front`] was asked to publish is held by another
/// program on the machine. [`PortTaken::of`] recognizes it.
#[derive(Debug)]
pub struct PortTaken {
    pub port: u16,
}

impl std::fmt::Display for PortTaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "port {} is held by another program", self.port)
    }
}

impl std::error::Error for PortTaken {}

impl PortTaken {
    /// The port, when `e` is (or wraps) this answer.
    pub fn of(e: &anyhow::Error) -> Option<u16> {
        e.downcast_ref::<PortTaken>().map(|taken| taken.port)
    }
}

/// Where to reach a project's worker server right now, and with what.
pub struct WorkerEndpoint {
    /// Base URL of the worker's HTTP server (`/_weft/...`, and the live
    /// caller paths).
    pub base_url: String,
    /// The bearer token the worker accepts from weft.
    pub bearer: String,
    /// Kept for as long as the caller talks to the worker: a platform
    /// that stops idle workers itself (the local one) counts these, so a
    /// worker is never stopped under a call it handed out.
    pub hold: Option<Box<dyn std::any::Any + Send + Sync>>,
}

impl WorkerEndpoint {
    /// The value of `weft_process::WORKER_AUTH_HEADER` on a call to this worker.
    pub fn auth_value(&self) -> String {
        worker_auth_value(&self.bearer)
    }
}

impl std::fmt::Debug for WorkerEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerEndpoint").field("base_url", &self.base_url).finish_non_exhaustive()
    }
}

/// What a platform holds that runs one project's workers, under the name
/// the platform knows it by (a service, a process).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldWorkers {
    /// The command a person deletes it with by hand, on this platform.
    pub delete_by_hand: String,
    pub project: uuid::Uuid,
    pub name: String,
}

#[async_trait]
pub trait Runner: Send + Sync {
    /// Make the project's workers run `target` (its image and settings).
    /// Idempotent; called when a project activates and whenever its
    /// image or settings change.
    async fn prepare(&self, target: &WorkerTarget) -> anyhow::Result<()>;

    /// An address to call the project's workers at, starting one if the
    /// platform needs that done by hand. A platform whose workers take
    /// minutes to come up waits on it as `patience` says: a
    /// [`Patience::Brief`] caller hears [`WorkerStarting`] after a short
    /// hold rather than being held through the whole bring-up. The
    /// platform refusing the call that brings them up or finds them is
    /// [`PlatformRefused`]; any other error is the platform giving no
    /// answer.
    async fn endpoint(&self, target: &WorkerTarget, patience: Patience) -> anyhow::Result<WorkerEndpoint>;

    /// How a call to the address [`Runner::endpoint`] gave for `target`
    /// went. Every caller of a worker reports every call here, and the one
    /// rule of [`WorkerCall::address_is_gone`] decides whether the address
    /// is forgotten.
    fn call_ended(&self, target: &WorkerTarget, call: WorkerCall) {
        if call.address_is_gone() {
            self.forget_address(target);
        }
    }

    /// The address remembered for `target` is gone. A platform that
    /// remembers addresses to spare itself lookups forgets this one, so
    /// the next `endpoint` asks the platform afresh; one that runs the
    /// workers itself looks at the worker before the next call goes to
    /// it. Platforms that remember nothing ignore it.
    fn forget_address(&self, target: &WorkerTarget) {
        let _ = target;
    }

    /// Make `target` the program the project's callers reach at its own
    /// address, straight, with nothing of weft's in between: on a cloud,
    /// the project's service sends its traffic to `target`'s revision; on
    /// a machine, `target`'s worker publishes the project's `port` itself
    /// and is kept running. `target`'s worker is up before anything
    /// moves; then whatever served the address before gives it up and
    /// keeps its runs until they end, and it gets the address back if
    /// `target` cannot take it. Answers the address, and never one
    /// another version still holds: that is an error saying so. A `port`
    /// a program that is not weft's holds is [`PortTaken`]. Idempotent.
    async fn front(&self, target: &WorkerTarget, port: Option<u16>) -> anyhow::Result<weft_core::projects::ProjectAddress>;

    /// `target` is what the project's workers run now: its image with the
    /// settings the project has stored, read from them by the caller, not
    /// from a copy that may predate a change. Let go of whatever the
    /// platform keeps running of that image under other settings (on a
    /// cloud, the revisions it deployed for them, their calls handed to
    /// `target`'s). Only the caller can say which settings are current:
    /// what the platform holds cannot, since a caller holding settings
    /// from before a change may bring them up again after it. Does
    /// nothing until `target` serves. An error names what is left; by
    /// then `target` already serves, so the caller logs it rather than
    /// failing the change that led here, and what is left takes no calls
    /// and goes at the next settling. Idempotent.
    async fn settle(&self, target: &WorkerTarget) -> anyhow::Result<()>;

    /// Stop serving the project's own address: nothing of it takes calls
    /// any more (every trigger it has was wiped). Its workers go once idle.
    async fn let_front_go(&self, project: uuid::Uuid) -> anyhow::Result<()>;

    /// Kill every worker the project has, outright (the runs on them die
    /// with them), and remove what runs them (a service). What removing a project does before it erases a row:
    /// a worker left alive would keep serving from what it remembers of a
    /// project that is gone. An error names what still runs and how to
    /// stop it by hand. Idempotent.
    async fn kill_workers(&self, project: uuid::Uuid) -> anyhow::Result<()>;

    /// Everything this install holds that runs a project's workers,
    /// whatever became of the project, found from what the platform
    /// itself says is this install's (its label, its registry): what
    /// [`Runner::kill_workers`] removes, project by project.
    async fn held_workers(&self) -> anyhow::Result<Vec<HeldWorkers>>;

    /// The project's workers whose nodes hold every thread and do not let
    /// go, for `weft status` to say so. None on a platform that watches its
    /// workers itself.
    async fn stuck_workers(&self, _project: uuid::Uuid) -> anyhow::Result<Vec<weft_core::projects::StuckWorker>> {
        Ok(Vec::new())
    }

    /// Remove what the platform keeps for the project beside what runs
    /// (on a cloud, the account its workers and infra ran as).
    /// Idempotent. A project's removal calls it once its workers are
    /// gone; a database reset calls it first, since nothing lists what it
    /// removes: a project whose retire failed still shows by what runs.
    async fn retire(&self, project: uuid::Uuid) -> anyhow::Result<()>;

    /// Remove what the platform keeps running from `image` (a process,
    /// a service revision), for an image about to be deleted because
    /// nothing references it. Idempotent.
    async fn forget_image(&self, image: &str) -> anyhow::Result<()>;
}

pub mod fake {
    use super::*;
    use parking_lot::Mutex;

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum RunnerCall {
        Prepare(WorkerTarget),
        Endpoint { project: uuid::Uuid },
        Front { target: WorkerTarget, port: Option<u16> },
        Settle(WorkerTarget),
        LetFrontGo { project: uuid::Uuid },
        KillWorkers { project: uuid::Uuid },
        Retire { project: uuid::Uuid },
        ForgetImage(String),
    }

    /// Answers the folders it was given; a project it was not given has
    /// none.
    #[derive(Default)]
    pub struct FakeProjectFolders {
        folders: Mutex<std::collections::HashMap<uuid::Uuid, std::path::PathBuf>>,
    }

    impl FakeProjectFolders {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn set(&self, project: uuid::Uuid, folder: impl Into<std::path::PathBuf>) {
            self.folders.lock().insert(project, folder.into());
        }
    }

    #[async_trait]
    impl ProjectFolders for FakeProjectFolders {
        async fn folder(&self, project: uuid::Uuid) -> anyhow::Result<Option<std::path::PathBuf>> {
            Ok(self.folders.lock().get(&project).cloned())
        }
    }

    /// Records every call; hands out `base_url` as the endpoint.
    pub struct FakeRunner {
        pub base_url: String,
        calls: Mutex<Vec<RunnerCall>>,
        /// What `held_workers` answers; a kill takes its project's out.
        held: Mutex<Vec<HeldWorkers>>,
        /// Why `held_workers` fails, when set.
        fail_held: Mutex<Option<String>>,
        /// Projects whose `kill_workers` fails (recorded, nothing removed).
        fail_kill: Mutex<Vec<uuid::Uuid>>,
        /// Projects whose `retire` fails, each from its how-manieth call
        /// on (0: every one).
        fail_retire: Mutex<Vec<(uuid::Uuid, usize)>>,
        /// Workers that start later: each is held once `held_workers` was
        /// asked that many times.
        starting: Mutex<Vec<(u32, HeldWorkers)>>,
        listings: Mutex<u32>,
    }

    impl FakeRunner {
        pub fn new(base_url: impl Into<String>) -> Self {
            Self {
                base_url: base_url.into(),
                calls: Mutex::new(Vec::new()),
                held: Mutex::new(Vec::new()),
                fail_held: Mutex::new(None),
                fail_kill: Mutex::new(Vec::new()),
                fail_retire: Mutex::new(Vec::new()),
                starting: Mutex::new(Vec::new()),
                listings: Mutex::new(0),
            }
        }

        /// Make the platform hold `name`, running `project`'s workers.
        pub fn hold(&self, project: uuid::Uuid, name: &str) {
            self.held.lock().push(HeldWorkers { project, name: name.to_string(), delete_by_hand: format!("delete-service {name}") });
        }

        /// Make every `held_workers` fail with `why`.
        pub fn fail_held_workers_with(&self, why: &str) {
            *self.fail_held.lock() = Some(why.to_string());
        }

        /// Make the platform hold `name`, running `project`'s workers,
        /// once `held_workers` was asked `listings` times: a worker
        /// something else starts meanwhile.
        pub fn hold_after(&self, listings: u32, project: uuid::Uuid, name: &str) {
            self.starting.lock().push((listings, HeldWorkers { project, name: name.to_string(), delete_by_hand: format!("delete-service {name}") }));
        }

        /// Make every `retire` of `project` fail once `after` of them
        /// went through (0: every one).
        pub fn fail_retires_of(&self, project: uuid::Uuid, after: usize) {
            self.fail_retire.lock().push((project, after));
        }

        /// Make every `kill_workers` of `project` fail.
        pub fn fail_kills_of(&self, project: uuid::Uuid) {
            self.fail_kill.lock().push(project);
        }

        pub fn calls(&self) -> Vec<RunnerCall> {
            self.calls.lock().clone()
        }
    }

    #[async_trait]
    impl Runner for FakeRunner {
        async fn prepare(&self, target: &WorkerTarget) -> anyhow::Result<()> {
            self.calls.lock().push(RunnerCall::Prepare(target.clone()));
            Ok(())
        }
        async fn endpoint(&self, target: &WorkerTarget, _patience: Patience) -> anyhow::Result<WorkerEndpoint> {
            self.calls.lock().push(RunnerCall::Endpoint { project: target.project });
            Ok(WorkerEndpoint { base_url: self.base_url.clone(), bearer: "fake".into(), hold: None })
        }
        async fn front(&self, target: &WorkerTarget, port: Option<u16>) -> anyhow::Result<weft_core::projects::ProjectAddress> {
            self.calls.lock().push(RunnerCall::Front { target: target.clone(), port });
            Ok(weft_core::projects::ProjectAddress::Serving { url: self.base_url.clone() })
        }
        async fn settle(&self, target: &WorkerTarget) -> anyhow::Result<()> {
            self.calls.lock().push(RunnerCall::Settle(target.clone()));
            Ok(())
        }
        async fn let_front_go(&self, project: uuid::Uuid) -> anyhow::Result<()> {
            self.calls.lock().push(RunnerCall::LetFrontGo { project });
            Ok(())
        }
        async fn kill_workers(&self, project: uuid::Uuid) -> anyhow::Result<()> {
            self.calls.lock().push(RunnerCall::KillWorkers { project });
            if self.fail_kill.lock().contains(&project) {
                anyhow::bail!("killing the workers of {project} failed");
            }
            self.held.lock().retain(|h| h.project != project);
            Ok(())
        }
        async fn held_workers(&self) -> anyhow::Result<Vec<HeldWorkers>> {
            if let Some(why) = self.fail_held.lock().clone() {
                anyhow::bail!(why);
            }
            let asked = {
                let mut listings = self.listings.lock();
                let asked = *listings;
                *listings += 1;
                asked
            };
            let mut starting = self.starting.lock();
            let mut held = self.held.lock();
            held.extend(starting.iter().filter(|(after, _)| *after <= asked).map(|(_, h)| h.clone()));
            starting.retain(|(after, _)| *after > asked);
            Ok(held.clone())
        }
        async fn retire(&self, project: uuid::Uuid) -> anyhow::Result<()> {
            let before = {
                let mut calls = self.calls.lock();
                let before = calls.iter().filter(|c| **c == RunnerCall::Retire { project }).count();
                calls.push(RunnerCall::Retire { project });
                before
            };
            if self.fail_retire.lock().iter().any(|(p, after)| *p == project && before >= *after) {
                anyhow::bail!("retiring {project} failed");
            }
            Ok(())
        }
        async fn forget_image(&self, image: &str) -> anyhow::Result<()> {
            self.calls.lock().push(RunnerCall::ForgetImage(image.to_string()));
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A worker with no room for an event (full, stopping, or still
    /// starting) costs the trigger's queue no failure; a no from the
    /// worker or the platform, and no answer at all, each cost one.
    #[test]
    fn only_a_worker_with_no_room_keeps_an_event_from_counting_a_failure() {
        use weft_core::door_fire::WaitsOn;
        let not_taken = |call: WorkerCall| {
            anyhow::Error::new(HandOverNotTaken { said: NotTaken::of(call), why: "the worker said so".into() })
        };
        let busy = not_taken(WorkerCall::Answered { status: 503, from_worker: true });
        assert_eq!(event_waits_on(&busy), WaitsOn::Room);
        assert_eq!(event_waits_on(&busy.context("handing the event over")), WaitsOn::Room, "read through added context");
        for failed in [
            WorkerCall::Answered { status: 500, from_worker: true },
            WorkerCall::Answered { status: 403, from_worker: false },
            WorkerCall::Answered { status: 503, from_worker: false },
            WorkerCall::NoAnswer { connect: true },
        ] {
            assert_eq!(event_waits_on(&not_taken(failed)), WaitsOn::Failure, "{failed:?}");
        }
        assert_eq!(event_waits_on(&anyhow::anyhow!("the connection dropped")), WaitsOn::Failure);
    }

    #[test]
    fn only_evidence_the_address_is_gone_forgets_it() {
        let gone = |call: WorkerCall| call.address_is_gone();
        assert!(gone(WorkerCall::NoAnswer { connect: true }));
        assert!(!gone(WorkerCall::NoAnswer { connect: false }), "a timeout says nothing about the address");
        assert!(gone(WorkerCall::Answered { status: 404, from_worker: false }), "the platform's 404: the service is gone");
        assert!(!gone(WorkerCall::Answered { status: 403, from_worker: false }), "the platform's 403 is a refusal at a right address");
        assert!(WorkerCall::Answered { status: 403, from_worker: false }.platform_refused());
        assert!(!WorkerCall::Answered { status: 403, from_worker: true }.platform_refused(), "the program's own 403");
        for busy in [429, 502, 503, 500] {
            assert!(!gone(WorkerCall::Answered { status: busy, from_worker: false }), "{busy} is the platform being busy");
        }
        assert!(!gone(WorkerCall::Answered { status: 404, from_worker: true }), "a route's own 404");
    }
}
