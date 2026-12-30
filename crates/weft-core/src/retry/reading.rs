//! Reading what a failure says about passing by itself off what an
//! outbound call came back with: the one table of refusing answers
//! ([`read`]), and the errors of the HTTP library, which only count when
//! weft saw the call they come from ([`of_outside`]).

use std::cell::Cell;
use std::error::Error;
use std::time::Duration;

use super::effects;
use super::Temporary;
use crate::access::client::Says;
use crate::error::WeftError;

/// A marker a node puts on one request to say that sending it twice is
/// safe (it carries a key the service dedups on, say):
/// `client.post(url).with_extension(weft::retry::SafeToRepeat)`. A read
/// (GET, HEAD, OPTIONS) needs none. A paid call still counts: twice is
/// paid twice.
#[derive(Debug, Clone, Copy)]
pub struct SafeToRepeat;

/// Whether sending `method` twice changes nothing by its own meaning.
pub fn is_read(method: &http::Method) -> bool {
    matches!(*method, http::Method::GET | http::Method::HEAD | http::Method::OPTIONS)
}

/// Said of a failed call weft did not see go out.
pub(crate) const UNSEEN_CALL: &str = "the call that failed did not go out through a client `ctx` gave this node, so weft \
     cannot tell whether it was carried out";

/// What a refusing answer says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Reading {
    /// The same request can pass later.
    pub passes: bool,
    /// The request is taken as not carried out: the answer says so, or it
    /// is a 503 ([`read`]).
    pub refused: bool,
}

/// OpenAI's word for an account with no credit left, answered 429: no wait
/// brings credit back.
const NO_CREDIT: &str = "insufficient_quota";

/// What an answer says, by the code it names ([`says`]) or its status.
/// `body` is its JSON (`Null` when not read, or not JSON).
///
/// "Worth trying again" and "nothing was done" are two facts, and only an
/// answer that turned the request away for its rate or its load says the
/// second. A 503 counts as one, whatever it names: that is what it most
/// often means, and whoever writes `_retry` accepts that a gateway may
/// also answer it for a service that died half way. A code in the body decides first, as Google answers its rate
/// limits 403: one of the service failing, not being there or running out
/// of time (`UNAVAILABLE`) may have acted, any other known code refused
/// the request. With no known code, 429 and 529 turned it away, and after a
/// 408, a 502 or a 504 it may have been carried out. Every other 4xx, 501 and 505 refused it for good, and
/// any other status, a bare 500 among them, says nothing.
pub(crate) fn read(status: http::StatusCode, body: &serde_json::Value) -> Reading {
    let codes: Vec<&str> = crate::access::spec::RefusalPaths::default().codes(body).into_iter().chain(error_codes(body)).collect();
    if codes.contains(&NO_CREDIT) {
        return Reading { passes: false, refused: true };
    }
    let (passes, refused) = match (Says::between(codes.into_iter().filter_map(says)), status.as_u16()) {
        (Some(Says::Failed) | None, 503) => (true, true),
        (Some(says), _) => says.read(),
        (None, 429 | 529) => (true, true),
        (None, 408 | 502 | 504) => (true, false),
        (None, 400..=499 | 501 | 505) => (false, true),
        _ => (false, false),
    };
    Reading { passes, refused }
}

impl Says {
    /// What a code says, as [`Reading`]'s two fields.
    fn read(self) -> (bool, bool) {
        match self {
            Says::Busy => (true, true),
            Says::Failed => (true, false),
            Says::Auth | Says::Other => (false, true),
        }
    }
}

/// What an error code says about trying again: the codes every reading of
/// an answer knows ([`Says::of_code`]), and those read here alone, which
/// leave what a refusal is elsewhere (`RefusalKind`) to its status.
fn says(code: &str) -> Option<Says> {
    match code {
        "rate_limited" | "rate_limit_exceeded" | "rate_limit_error" | "overloaded" | "overloaded_error" => Some(Says::Busy),
        _ => Says::of_code(code),
    }
}

/// The `type` and the `code` of a JSON error object
/// (`{"error": {"type": "overloaded_error"}}`), where several providers
/// put the code.
fn error_codes(body: &serde_json::Value) -> impl Iterator<Item = &str> {
    ["type", "code"].into_iter().filter_map(move |key| body.get("error")?.get(key)?.as_str())
}

/// What a refusal says that a service sent inside a success answer, by
/// the code it names (Slack's `ratelimited`). A code weft does not know
/// refused the request for good.
pub(crate) fn of_code(code: &str) -> Reading {
    let (passes, refused) = says(code).map_or((false, true), Says::read);
    Reading { passes, refused }
}

/// `Retry-After`, as seconds or as an HTTP date read against `now`.
pub fn retry_after(headers: &http::HeaderMap, now: chrono::DateTime<chrono::Utc>) -> Option<Duration> {
    let said = headers.get(http::header::RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(secs) = said.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    let at = chrono::DateTime::parse_from_rfc2822(said).ok()?;
    Some((at.with_timezone(&chrono::Utc) - now).to_std().unwrap_or(Duration::ZERO))
}

/// Whether a send, or the read of an answer, that failed with `error` can
/// pass later: it never connected, or its answer was lost (a timeout, a
/// connection cut mid-request or mid-body). Anything else (a request that
/// could not be built, a redirect loop, an answer that does not read as
/// what was asked) would fail the same way again.
pub(crate) fn passes(error: &reqwest::Error) -> bool {
    // An address weft refuses fails as a connection that was not made, and
    // is refused again next time.
    if crate::outside::Refused::in_error(error).is_some() {
        return false;
    }
    // The library calls a body that stopped arriving "decode" too, so
    // what tells an answer that came whole and does not read is the
    // parser's own error behind it.
    let cut_short = error.is_decode() && !came_whole(error);
    error.is_connect() || error.is_timeout() || error.is_body() || (error.is_request() && !error.is_builder()) || cut_short
}

/// Whether what failed is reading an answer that arrived whole: a JSON
/// parser's error stands behind it.
fn came_whole(error: &reqwest::Error) -> bool {
    let mut cause = error.source();
    while let Some(e) = cause {
        if e.is::<serde_json::Error>() {
            return true;
        }
        cause = e.source();
    }
    false
}

/// An answer that stopped arriving, as the stream of its bytes carries it:
/// what the HTTP library said, and what weft knows about the call it was
/// the answer to.
#[derive(Debug)]
pub struct Lost {
    during: Option<&'static str>,
    error: reqwest::Error,
    pub(super) fact: Option<Temporary>,
}

impl Lost {
    pub(super) fn body(error: reqwest::Error, refused: bool) -> Self {
        let fact = passes(&error).then(|| Temporary::marked(refused));
        Self { during: None, error, fact }
    }

    /// The bytes of a file weft fetches with a GET of its own stopped
    /// arriving: reads "`during`: ...", in the I/O error a byte stream
    /// carries.
    pub fn fetching(during: &'static str, error: reqwest::Error) -> std::io::Error {
        std::io::Error::other(Self { during: Some(during), ..Self::body(error, false) })
    }
}

impl std::fmt::Display for Lost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(during) = self.during {
            write!(f, "{during}: ")?;
        }
        self.error.fmt(f)
    }
}

impl Error for Lost {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.error)
    }
}

/// The fact an error from outside weft carries, for `node_err` and the
/// HTTP helpers, which would otherwise keep only its words. Known when
/// the call went out through a client `ctx` gave: the layer on it noted
/// how it ended. A lost call from anywhere else (a client the node built)
/// may have been carried out, whatever the error says: the library
/// follows redirects, so even one that "never connected" may have sent
/// the request to a first address. `None` where no other try could
/// follow, and for an error that would come back the same.
pub(crate) fn of_outside(error: &dyn std::any::Any) -> Option<Temporary> {
    effects::current()?;
    let error: &(dyn Error + 'static) = if let Some(error) = error.downcast_ref::<reqwest::Error>() {
        error
    } else if let Some(error) = error.downcast_ref::<std::io::Error>() {
        error
    } else {
        match error.downcast_ref::<reqwest_middleware::Error>()? {
            reqwest_middleware::Error::Reqwest(error) => error,
            reqwest_middleware::Error::Middleware(error) => &**error,
        }
    };
    let mut lost_unseen = false;
    known(error, &mut lost_unseen).unwrap_or_else(|| lost_unseen.then(|| Temporary::not_known(UNSEEN_CALL)))
}

/// What a library says that hands back the error of a call it made on a
/// `ctx` client, unwrapped: what weft saw of that call, for a node that
/// words its failure itself (`node_err` reads it by itself).
pub fn of_transport(error: &reqwest::Error) -> Option<Temporary> {
    of_outside(error)
}

/// What the first error of `error`'s chain weft knows says; `None` when it
/// knows none of them. `lost_unseen` is set when one is a lost call.
fn known(error: &(dyn Error + 'static), lost_unseen: &mut bool) -> Option<Option<Temporary>> {
    let mut at = Some(error);
    while let Some(e) = at {
        if let Some(lost) = e.downcast_ref::<Lost>() {
            return Some(lost.fact);
        }
        if let Some(weft) = e.downcast_ref::<WeftError>() {
            return Some(weft.temporary().copied());
        }
        if let Some(sent) = e.downcast_ref::<reqwest::Error>() {
            if let Some(status) = sent.status() {
                return Some(effects::of_answer(status.as_u16(), ""));
            }
            if let Some(fact) = effects::current().and_then(|effects| effects.ending_of(sent)) {
                return Some(fact);
            }
            *lost_unseen |= passes(sent);
        }
        // An I/O error hides what it wraps from `source`.
        if let Some(inner) = e.downcast_ref::<std::io::Error>().and_then(std::io::Error::get_ref) {
            if let Some(found) = known(inner, lost_unseen) {
                return Some(found);
            }
        }
        at = e.source();
    }
    None
}

tokio::task_local! {
    static FOLLOWED: Cell<bool>;
}

/// The redirects every client of weft's follows: the library's standard
/// ones (ten at most), noted for the call under way ([`with_hops`]).
pub fn follow_redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(follow)
}

/// Follow one redirect, as [`follow_redirects`] does: for a client whose
/// policy checks where it leads first.
pub(crate) fn follow(attempt: reqwest::redirect::Attempt) -> reqwest::redirect::Action {
    note_followed();
    reqwest::redirect::Policy::default().redirect(attempt)
}

/// A redirect was followed for the call under way ([`with_hops`]).
pub(crate) fn note_followed() {
    let _ = FOLLOWED.try_with(|followed| followed.set(true));
}

/// Run `send`, one send on a client of weft's: what it answered, and
/// whether a redirect was followed on the way. The answer is then the
/// next address's, and says nothing about the one that got the request.
pub async fn with_hops<F: std::future::Future>(send: F) -> (F::Output, bool) {
    FOLLOWED
        .scope(Cell::new(false), async {
            let out = send.await;
            (out, FOLLOWED.with(Cell::get))
        })
        .await
}

/// The failure of a call weft makes for the node by itself, `plain` or,
/// where another try could follow and the answer says so, temporary with
/// the same words. Whoever makes the call marks what it does (`acting`),
/// so the fact only says whether it was refused. `followed`: the answer
/// is a redirect's ([`with_hops`]).
pub fn failed_answer(
    status: http::StatusCode,
    headers: &http::HeaderMap,
    body: &str,
    followed: bool,
    message: String,
    plain: impl FnOnce(String) -> WeftError,
) -> WeftError {
    let asked = retry_after(headers, chrono::Utc::now());
    let reading = read(status, &serde_json::from_str(body).unwrap_or(serde_json::Value::Null));
    if effects::current().is_none() || !reading.passes {
        return plain(message);
    }
    Temporary { retry_after: asked, ..Temporary::marked(reading.refused && !followed) }.failure(message)
}

/// [`failed_answer`] for a call that got no answer, or lost it half way:
/// `error` is what the HTTP library said, alone or inside the I/O error
/// of a byte stream.
pub fn failed_call(
    error: &(dyn Error + 'static),
    followed: bool,
    message: String,
    plain: impl FnOnce(String) -> WeftError,
) -> WeftError {
    let fact = effects::current().and_then(|_| {
        let mut lost_unseen = false;
        match (known(error, &mut lost_unseen), error.downcast_ref::<reqwest::Error>()) {
            (Some(fact), _) => fact,
            (None, Some(sent)) => passes(sent).then(|| Temporary::marked(sent.is_connect() && !followed)),
            // A stream the node handed over, read off a client weft did
            // not see.
            (None, None) => lost_unseen.then(|| Temporary::not_known(UNSEEN_CALL)),
        }
    });
    match fact {
        Some(fact) => fact.failure(message),
        None => plain(message),
    }
}
