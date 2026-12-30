//! What a try of a node did outside itself, for the one question a retry
//! turns on: would running the body again do something twice?
//!
//! A new try runs the whole body again, so a call that worked before the
//! one that failed would go out a second time. Every door a body acts
//! through marks what it does in one [`Effects`], BEFORE doing it: the
//! clients `ctx` hands out (the [`Watch`] layer), and the other `ctx`
//! methods that act (`ContextHandle::effects`, [`acting`]). A mark is
//! taken back only when weft knows nothing was done: the call never
//! connected, or the service that got it refused it. What weft cannot
//! tell stays marked, saying what is not known. Progress the node keeps
//! (`ctx.keep`) takes marks away too, since the next try carries on after
//! it: a `once` those of its own work, a `save()` the node makes itself
//! all of them. What is still marked when the body fails makes the
//! failure final, unless the node says doing its work twice is safe.
//! They close when the body ends ([`watched`]): a task it left behind is
//! refused whatever would count from then on, so nothing it does through
//! its `ctx` comes after it was decided whether a new try follows. Two
//! doors carry no `ctx`, so from a spawned task weft cannot tell whose
//! they are and does not refuse them: `weft::net::tls_connect`, and the
//! client of a connection many runs share (`RunContext::shared` on an
//! access). The body has to await a task that uses one.
//!
//! Only a firing that would be run again has one: a node without
//! `_retry`, and the last try of one with it, keep none, and their
//! failures read exactly as they did before retries existed.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use super::reading::{self, Lost, Reading};
use super::Temporary;
use crate::error::{WeftError, WeftResult};

/// What this try did that a new one would do again.
#[derive(Debug)]
pub struct Effects {
    kept: Mutex<Kept>,
    /// The node says it declares what it does where weft cannot see
    /// (`features.declaresOutsideWork`), so what weft hands it to use
    /// there does not count by itself ([`Self::took`]).
    declares: bool,
    /// How many connections no try could be found for had been opened
    /// when this one started, or last saved ([`note_unplaced`]).
    unplaced_before: AtomicU64,
}

#[derive(Debug, Default)]
struct Kept {
    marks: Vec<Mark>,
    next_id: u64,
    /// The body ended ([`Effects::close`]).
    closed: bool,
    /// The refusing answers this try got, for a library that hands back
    /// only the status and the body ([`of_answer`]).
    refusals: Vec<Seen>,
    /// How the sends that got no answer ended, for the error a node or a
    /// library hands back bare ([`Effects::ending_of`]).
    endings: Vec<Ending>,
}

#[derive(Debug)]
struct Mark {
    id: u64,
    /// Finishes "this try had already ...".
    what: String,
    /// What is not known about it, finishing the same sentence.
    doubt: Option<String>,
    stands: Stands,
    /// The steps ([`OnceStep`]) it was made in, the outermost first.
    steps: Arc<[u64]>,
}

/// How a mark stands against a new try.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stands {
    /// A new try would do it again.
    Done,
    /// Still on its way: it counts, and a save made meanwhile does not
    /// account for it.
    OnItsWay,
    /// Refused, or never sent: nothing was done.
    Refused,
    /// A program call whose id names what it makes
    /// (`ProgramCall::names_its_result`), numbered since the last save: a
    /// new try makes it under the same number, is held to what it asked
    /// (`crate::retry::MadeCall`), and finds what the first one made. A
    /// save moves the numbers past it, and from then on it is
    /// [`Self::Done`].
    Answered,
}

/// What had come back when a save took the state it writes
/// ([`Effects::settled`]): all that save can account for.
pub(crate) struct Settled {
    marks: Vec<u64>,
    unplaced: u64,
}

/// How one send that got no answer ended. A bare `reqwest::Error` carries
/// nothing of weft's, so it is known again by where its cause sits in
/// memory and by what it says: two errors alive at different times can
/// share the first, never both with another call's.
#[derive(Debug)]
struct Ending {
    at: usize,
    said: String,
    fact: Option<Temporary>,
}

fn known_by(error: &reqwest::Error) -> (usize, String) {
    let at = std::error::Error::source(error).map_or(0, |cause| (cause as *const dyn std::error::Error).cast::<()>() as usize);
    (at, format!("{error:?}"))
}

impl Default for Effects {
    fn default() -> Self {
        Self { kept: Mutex::default(), declares: false, unplaced_before: AtomicU64::new(unplaced().0) }
    }
}

impl Effects {
    /// `declares`: the node's `features.declaresOutsideWork`.
    pub fn of_try(declares: bool) -> Arc<Self> {
        Arc::new(Self { declares, ..Self::default() })
    }

    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn mark(&self, what: String, stands: Stands) -> u64 {
        Self::mark_in(&mut self.lock(), what, stands)
    }

    /// [`Self::mark`] while the body runs. Once it ended, the refusal: read
    /// and marked under one lock, so an effect is either there when the
    /// next try is decided on, or never done.
    fn mark_open(&self, what: String, stands: Stands) -> WeftResult<u64> {
        let mut kept = self.lock();
        if kept.closed {
            return Err(WeftError::NodeFailed(format!(
                "refused, because the node's body had already returned or paused: a task it started would still have \
                 {what}, while weft may be running the node again. Wait for the task in the body (`.await` its handle) \
                 before returning"
            )));
        }
        Ok(Self::mark_in(&mut kept, what, stands))
    }

    fn mark_in(kept: &mut Kept, what: String, stands: Stands) -> u64 {
        let steps = STEP.try_with(Arc::clone).unwrap_or_default();
        let id = kept.next_id;
        kept.next_id += 1;
        kept.marks.push(Mark { id, what, doubt: None, stands, steps });
        id
    }

    fn settle(&self, id: u64, stands: Stands, doubt: Option<String>) {
        if let Some(mark) = self.lock().marks.iter_mut().find(|mark| mark.id == id) {
            mark.stands = stands;
            mark.doubt = doubt;
        }
    }

    /// The body ended: nothing it left running does anything more.
    fn close(&self) {
        self.lock().closed = true;
    }

    /// The body did `what`, said so it finishes "this try had already ...".
    pub fn did(&self, what: impl Into<String>) {
        self.mark(what.into(), Stands::Done);
    }

    /// The body is about to do `what`, said the same way: refused once it
    /// ended.
    pub fn does(&self, what: impl Into<String>) -> WeftResult<()> {
        self.mark_open(what.into(), Stands::Done).map(drop)
    }

    /// The body is handed something weft does not see the use of (a shared
    /// thing, a pool's item, an open pipe): it counts, unless the node
    /// declares what it does there, and is refused once the body ended.
    pub fn takes(&self, what: impl Into<String>) -> WeftResult<()> {
        if self.declares {
            return Ok(());
        }
        self.does(what)
    }

    /// The body made a program call that names its result: harmless to a
    /// new try until a save outside the step that made it.
    pub fn called(&self, what: impl Into<String>) {
        self.mark(what.into(), Stands::Answered);
    }

    /// `what` starts now and counts from now: a call dropped half way may
    /// have been carried out. Refused once the body ended.
    pub(crate) fn begin(self: &Arc<Self>, what: impl Into<String>) -> WeftResult<Begun> {
        let id = self.mark_open(what.into(), Stands::OnItsWay)?;
        Ok(Begun(Some(Done { effects: self.clone(), id })))
    }

    /// What has come back by now. A save takes it BEFORE the state it
    /// writes: what comes back while it writes is not in that state.
    pub(crate) fn settled(&self) -> Settled {
        let came_back = |mark: &&Mark| matches!(mark.stands, Stands::Done | Stands::Answered);
        Settled { marks: self.lock().marks.iter().filter(came_back).map(|mark| mark.id).collect(), unplaced: unplaced().0 }
    }

    /// The node saved its state itself (`Kept::save`), saying that
    /// everything it did up to there is in it.
    pub(crate) fn saved(&self, settled: &Settled) {
        self.unplaced_before.store(settled.unplaced, Ordering::SeqCst);
        self.moved_past(settled, |_| true);
    }

    /// `step` saved its result: what was done in it is not done again.
    /// What the body did outside it, before or beside it, is, unless the
    /// node kept that too.
    pub(crate) fn step_saved(&self, settled: &Settled, step: &OnceStep) {
        self.moved_past(settled, |mark| mark.steps.contains(&step.id()));
    }

    fn moved_past(&self, settled: &Settled, accounted: impl Fn(&Mark) -> bool) {
        let mut kept = self.lock();
        kept.marks.retain(|mark| !settled.marks.contains(&mark.id) || !accounted(mark));
        for mark in &mut kept.marks {
            if mark.stands == Stands::Answered {
                mark.stands = Stands::Done;
            }
        }
    }

    /// The first thing this try did, or may have done, that a new one
    /// would do again.
    pub fn first(&self) -> Option<String> {
        let marked = self.lock().marks.iter().find(|mark| matches!(mark.stands, Stands::Done | Stands::OnItsWay)).map(|mark| {
            format!("{}{}", mark.what, mark.doubt.as_deref().unwrap_or_default())
        });
        marked.or_else(|| {
            if self.declares {
                return None;
            }
            let (count, last) = unplaced();
            (count > self.unplaced_before.load(Ordering::SeqCst)).then(|| {
                format!(
                    "run while {last} was opened by a task weft cannot place: this node's own (open it in the node's body, \
                     and hand it to the task), or another's on the same worker"
                )
            })
        })
    }

    /// What a send that ended with `error`, and no answer, says, when it
    /// went out through a client this try was handed.
    pub(super) fn ending_of(&self, error: &reqwest::Error) -> Option<Option<Temporary>> {
        let (at, said) = known_by(error);
        self.lock().endings.iter().rev().find(|ending| ending.at == at && ending.said == said).map(|ending| ending.fact)
    }
}

/// The connections opened by a task no try could be found for: how many,
/// and to where the last one was.
static UNPLACED: Mutex<(u64, String)> = Mutex::new((0, String::new()));

fn unplaced() -> (u64, String) {
    UNPLACED.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// `what` was opened outside every try weft knows of. It may be a task
/// some try started, so every try it was opened under counts it.
pub(crate) fn note_unplaced(what: String) {
    let mut unplaced = UNPLACED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    *unplaced = (unplaced.0 + 1, what);
}

/// One piece of work a node keeps the result of (`Kept::once`): what is
/// done while it runs is marked as its own, so its save accounts for that
/// and for nothing the body does beside it.
#[derive(Debug, Clone)]
pub(crate) struct OnceStep(Arc<[u64]>);

impl OnceStep {
    pub(crate) fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let around = STEP.try_with(Arc::clone).unwrap_or_default();
        Self(around.iter().copied().chain([NEXT.fetch_add(1, Ordering::Relaxed)]).collect())
    }

    fn id(&self) -> u64 {
        *self.0.last().expect("a step has its own id")
    }

    /// Run `work` as this step's.
    pub(crate) async fn run<F: Future>(&self, work: F) -> F::Output {
        STEP.scope(self.0.clone(), work).await
    }
}

/// One effect on its way ([`Effects::begin`]). Dropped, it stays done.
#[must_use]
pub(crate) struct Begun(Option<Done>);

impl Begun {
    /// It came back: `refused` when it is known that nothing was done,
    /// else done, with what is not known about it.
    fn ended(mut self, refused: bool, doubt: Option<String>) -> Done {
        let done = self.0.take().expect("ended once");
        done.settle(refused, doubt);
        done
    }
}

impl Drop for Begun {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            done.settle(false, Some(", and never got its answer, so it may have been carried out".into()));
        }
    }
}

/// An effect that came back, carried by the answer that says so ([`Seen`]),
/// so whoever reads more of the answer can settle it for good.
#[derive(Clone, Debug)]
struct Done {
    effects: Arc<Effects>,
    id: u64,
}

impl Done {
    fn settle(&self, refused: bool, doubt: Option<String>) {
        let stands = if refused { Stands::Refused } else { Stands::Done };
        self.effects.settle(self.id, stands, doubt);
    }
}

/// Make one of weft's own calls for the node. `acts` is what it does that
/// a second one would do again, `None` when there is nothing: marked
/// before the call goes, and taken back only when its failure says it was
/// refused. Not made at all once the body ended. With no effects (no try
/// would follow) this is the call alone.
pub(crate) async fn acting<T>(
    effects: Option<Arc<Effects>>,
    acts: Option<String>,
    call: impl Future<Output = WeftResult<T>>,
) -> WeftResult<T> {
    acting_unless(effects, acts, call, |_| false).await
}

/// [`acting`] for a call whose answer can also say it did nothing.
pub(crate) async fn acting_unless<T>(
    effects: Option<Arc<Effects>>,
    acts: Option<String>,
    call: impl Future<Output = WeftResult<T>>,
    did_nothing: impl FnOnce(&T) -> bool,
) -> WeftResult<T> {
    let Some((effects, what)) = effects.zip(acts) else { return call.await };
    let begun = effects.begin(what)?;
    let answer = call.await;
    let (refused, doubt) = match &answer {
        Ok(answer) => (did_nothing(answer), None),
        Err(e) => (
            e.temporary().is_some_and(Temporary::is_refusal),
            Some(", and it failed in a way that does not say whether it was carried out".to_string()),
        ),
    };
    begun.ended(refused, doubt);
    answer
}

tokio::task_local! {
    /// `None` in a body no try would follow.
    static CURRENT: Option<Arc<Effects>>;
    static STEP: Arc<[u64]>;
}

/// Run a node's body, any body, with its try's effects known to the code
/// it runs ([`current`]): `None` when no try would follow. They close when
/// it ends.
pub async fn watched<F: Future>(effects: Option<Arc<Effects>>, body: F) -> F::Output {
    let ended = CURRENT.scope(effects.clone(), body).await;
    if let Some(effects) = effects {
        effects.close();
    }
    ended
}

/// The effects of the try this code runs in, when another try could
/// follow it. A task the body spawned does not see it: a failure there
/// is final, and what it did through a `ctx` client still counts.
pub fn current() -> Option<Arc<Effects>> {
    CURRENT.try_with(Option::clone).ok().flatten()
}

/// Whether this code runs in a node's body, a try to follow it or not. A
/// task a body spawned does not.
pub fn in_a_body() -> bool {
    CURRENT.try_with(|_| ()).is_ok()
}

/// A library's own report of a refusing answer (its status and its body),
/// read like one of weft's: for a node whose library makes the call on a
/// `ctx` client and hands back an error of its own. The client saw the
/// answer, so its `Retry-After` and whether it was the one the request
/// went to are known; an answer no `ctx` client saw is final.
pub fn of_answer(status: u16, body: &str) -> Option<Temporary> {
    let effects = current()?;
    let status = http::StatusCode::from_u16(status).ok()?;
    let body = serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
    let seen: Vec<Seen> = effects.lock().refusals.iter().filter(|seen| seen.status == status).cloned().collect();
    match seen.as_slice() {
        [] => reading::read(status, &body).passes.then(|| Temporary::not_known(reading::UNSEEN_CALL)),
        [one] => one.fact(&body),
        // Several calls got this status, and which one `body` came with is
        // not known: it can add a doubt to them, never clear one.
        several => {
            let read = reading::read(status, &body);
            if !read.refused {
                several.iter().for_each(|seen| seen.settle(read));
            }
            let asked = several.iter().filter_map(|seen| seen.asked).max();
            read.passes.then(|| Temporary { retry_after: asked, ..Temporary::marked(false) })
        }
    }
}

/// What a library says that got no answer to a call it made on a `ctx`
/// client, when it drops the error that says why (a timeout of its own):
/// nothing was done when nothing this try sent still stands.
pub fn of_unanswered() -> Option<Temporary> {
    let effects = current()?;
    let nothing_stands = effects.first().is_none() && !effects.lock().endings.is_empty();
    Some(if nothing_stands { Temporary::nothing_done() } else { Temporary::maybe_done() })
}

/// What an answer whose status says "not now" means for a node whose
/// output is the status itself (`HttpRequest`): the fact to fail with,
/// so weft asks again. `None` when no try would follow (none is left, or
/// the request may have been carried out), which leaves the node handing
/// the status out as the answer it is.
pub fn of_busy_answer(resp: &reqwest::Response) -> Option<Temporary> {
    current()?;
    let seen = Seen::on(resp)?;
    seen.fact(&serde_json::Value::Null).filter(|fact| fact.refused || seen.done.is_none())
}

/// A marker the runtime puts on a request that costs money: it counts
/// from the send unless it is known refused, even when sending it twice
/// is otherwise safe, because it would be paid twice.
#[derive(Debug, Clone, Copy)]
pub struct Paid;

/// What the [`Watch`] layer knows about an answer, on the answer itself (a
/// response extension) and, when it is a refusal, in the try's effects.
#[derive(Clone, Debug)]
pub(crate) struct Seen {
    status: http::StatusCode,
    asked: Option<Duration>,
    /// A redirect was followed: the answer is the next address's, and
    /// says nothing about the one that got the request.
    followed: bool,
    /// The request's mark; `None` for one that is harmless to send again.
    done: Option<Done>,
}

impl Seen {
    pub(crate) fn on(resp: &reqwest::Response) -> Option<Self> {
        resp.extensions().get::<Self>().cloned()
    }

    /// Whether sending the request again changes nothing.
    pub(crate) fn is_harmless(&self) -> bool {
        self.done.is_none()
    }

    /// What the answer says about trying again, with its mark settled the
    /// same way: the one door every reading of an answer goes through, the
    /// status alone (`body` `Null`) or with what its body says.
    pub(crate) fn fact(&self, body: &serde_json::Value) -> Option<Temporary> {
        let read = reading::read(self.status, body);
        self.settle(read);
        read.passes.then(|| Temporary { retry_after: self.asked, ..Temporary::marked(read.refused && !self.followed) })
    }

    /// The answer is a success that refuses inside its body, by the code it
    /// names: the fact, with its mark settled.
    pub(crate) fn refused_inside(&self, code: &str) -> Option<Temporary> {
        let read = reading::of_code(code);
        self.settle(read);
        read.passes.then(|| Temporary { retry_after: self.asked, ..Temporary::marked(read.refused && !self.followed) })
    }

    fn settle(&self, read: Reading) {
        let Some(done) = &self.done else { return };
        let doubt = if self.followed {
            Some(
                ", which redirected it, so the answer came from the next address and does not say whether the first one \
                 carried it out"
                    .to_string(),
            )
        } else if self.status.is_success() && !read.passes {
            None
        } else {
            Some(format!(", whose answer ({}) does not say whether it was carried out", self.status))
        };
        done.settle(read.refused && !self.followed, doubt);
    }
}

/// The layer a `ctx` client carries where another try could follow: a
/// request that is not a read, or that is paid for, counts from the moment
/// it is sent, unless it never connected or the service that got it
/// refused it.
struct Watch {
    /// The try the client was handed to, for a send from outside every
    /// body (a task). A body marks in its own try whoever the client was
    /// handed to, since a shared thing keeps one past the firing that
    /// built it. `None` for the client of a connection many runs share
    /// (`RunContext::shared`).
    effects: Option<Arc<Effects>>,
    /// Who the client talks to, when it is a connection's; the request's
    /// host otherwise.
    service: Option<String>,
}

#[async_trait::async_trait]
impl reqwest_middleware::Middleware for Watch {
    async fn handle(
        &self,
        req: reqwest::Request,
        extensions: &mut http::Extensions,
        next: reqwest_middleware::Next<'_>,
    ) -> reqwest_middleware::Result<reqwest::Response> {
        let of_sender = CURRENT.try_with(Option::clone).unwrap_or_else(|_| self.effects.clone());
        let Some(effects) = of_sender else { return next.run(req, extensions).await };
        let method = req.method().clone();
        let to = self.service.clone().unwrap_or_else(|| req.url().host_str().unwrap_or("a service").to_string());
        let repeat_safe = reading::is_read(&method) || extensions.get::<super::SafeToRepeat>().is_some();
        let paid = extensions.get::<Paid>().is_some();
        let acts = match (repeat_safe, paid) {
            (false, _) => Some(format!("sent a {method} request to '{to}'")),
            (true, true) => Some(format!("made a paid call to '{to}'")),
            (true, false) => None,
        };
        let begun = acts
            .map(|acts| effects.begin(acts))
            .transpose()
            .map_err(|ended| reqwest_middleware::Error::Middleware(anyhow::Error::new(ended)))?;
        let (sent, followed) = reading::with_hops(next.run(req, extensions)).await;
        let error = match sent {
            Ok(resp) => return Ok(answered(resp, &effects, begun, followed)),
            Err(error) => error,
        };
        let reqwest_middleware::Error::Reqwest(sent) = &error else { return Err(error) };
        let never_sent = !followed && (sent.is_connect() || sent.is_builder());
        if let Some(begun) = begun {
            begun.ended(never_sent, Some(", and its answer was lost, so it may have been carried out".into()));
        }
        let (at, said) = known_by(sent);
        let fact = reading::passes(sent).then(|| Temporary::marked(never_sent));
        effects.lock().endings.push(Ending { at, said, fact });
        Err(error)
    }
}

/// `resp`, with what weft knows about it on it, and on the error a read of
/// its body can end with.
fn answered(resp: reqwest::Response, effects: &Arc<Effects>, begun: Option<Begun>, followed: bool) -> reqwest::Response {
    let status = resp.status();
    let asked = super::retry_after(resp.headers(), chrono::Utc::now());
    // Settled for good by the reading just below.
    let done = begun.map(|begun| begun.ended(false, None));
    let seen = Seen { status, asked, followed, done };
    let _ = seen.fact(&serde_json::Value::Null);
    if !status.is_success() {
        effects.lock().refusals.push(seen.clone());
    }
    let refused = reading::read(status, &serde_json::Value::Null).refused && !followed;
    let mut resp = crate::net::with_body_stream(resp, |chunks| {
        futures::StreamExt::map(chunks, move |chunk| chunk.map_err(|error| Lost::body(error, refused)))
    });
    resp.extensions_mut().insert(seen);
    resp
}

fn with_watch(client: reqwest_middleware::ClientWithMiddleware, watch: Watch) -> reqwest_middleware::ClientWithMiddleware {
    crate::access::client::right_before_the_send(client, Arc::new(watch))
}

/// The layer that marks a call in the try whose body makes it, for a
/// client with none ([`watch_whoever_calls`] names the service).
pub(crate) fn marks_whoever_calls() -> Arc<dyn reqwest_middleware::Middleware> {
    Arc::new(Watch { effects: None, service: None })
}

/// `client` with what it does marked in `effects`. The layer sits last,
/// right before the send, so a request an outer layer refused marks
/// nothing.
pub(crate) fn watch(
    client: reqwest_middleware::ClientWithMiddleware,
    effects: Arc<Effects>,
    service: Option<&str>,
) -> reqwest_middleware::ClientWithMiddleware {
    with_watch(client, Watch { effects: Some(effects), service: service.map(str::to_string) })
}

/// [`watch`] for a client several runs share: each call is marked in the
/// try whose body makes it.
pub(crate) fn watch_whoever_calls(client: reqwest_middleware::ClientWithMiddleware, service: &str) -> reqwest_middleware::ClientWithMiddleware {
    with_watch(client, Watch { effects: None, service: Some(service.to_string()) })
}
