//! What weft's doors say about a call that failed, and what a try is held
//! to have done, on real connections: a loopback server answers, refuses,
//! redirects or hangs up, and the one question asked is whether another
//! try would follow ([`again`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::FutureExt;
use reqwest_middleware::ClientWithMiddleware;
use serde_json::json;

use super::effects::Effects;
use super::*;
use crate::access::client::{checked_send, flagged_call, send};
use crate::error::{NodeErrExt, WeftError, WeftResult};
use crate::node::{Node, NodeMetadata};
use crate::node_test::FakeRig;
use crate::storage::StorageScope;
use crate::RunContext;

/// A loopback server handing `answer` each request as "METHOD /path" and
/// sending what it returns, a whole HTTP answer ([`reply`]); hanging up on
/// an empty one.
async fn serving(answer: impl Fn(&str) -> String + Send + Sync + 'static) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else { return };
            let mut asked = Vec::new();
            let mut buf = [0u8; 8192];
            // The whole request: an answer to half of one can be lost.
            loop {
                let read = sock.read(&mut buf).await.unwrap_or(0);
                asked.extend_from_slice(&buf[..read]);
                let text = String::from_utf8_lossy(&asked).to_lowercase();
                let whole = text.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                    let length = head.lines().find_map(|line| line.strip_prefix("content-length: ")?.parse().ok());
                    body.len() >= length.unwrap_or(0)
                });
                if read == 0 || whole {
                    break;
                }
            }
            let asked = String::from_utf8_lossy(&asked).into_owned();
            let line = asked.split(" HTTP/").next().unwrap_or_default();
            let _ = sock.write_all(answer(line).as_bytes()).await;
        }
    });
    base
}

/// `headers`: each ending in "\r\n".
fn reply(status: u16, headers: &str, body: &str) -> String {
    format!("HTTP/1.1 {status} X\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}", body.len())
}

/// An answer whose body stops half way.
const CUT: &str = "HTTP/1.1 200 X\r\ncontent-length: 50\r\nconnection: close\r\n\r\n{\"half\":";

/// An address that refuses every connection, for as long as the socket is
/// held: no other test's server can take its port.
fn refusing() -> (tokio::net::TcpSocket, String) {
    let held = tokio::net::TcpSocket::new_v4().unwrap();
    held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let base = format!("http://{}", held.local_addr().unwrap());
    (held, base)
}

fn plain() -> ClientWithMiddleware {
    reqwest_middleware::ClientBuilder::new(crate::access::client::base_client().clone()).build()
}

/// Whether a try that failed with `error` is followed by another; the
/// note says why not.
fn again(error: &WeftError, effects: &Effects) -> Result<(), String> {
    let did = effects.first();
    let policy = Policy { times: 3, longest_wait_secs: DEFAULT_LONGEST_WAIT_SECS };
    match decide(&policy, &Tried { fact: error.temporary(), did: did.as_deref(), ..Tried::default() }, 0.0) {
        Verdict::Again { .. } => Ok(()),
        Verdict::Final { note } => Err(note),
    }
}

/// Make one call in a try of its own, on a client that try is handed.
async fn one_try<T>(call: impl AsyncFnOnce(ClientWithMiddleware) -> WeftResult<T>) -> (WeftResult<T>, Arc<Effects>) {
    let effects = Effects::of_try(false);
    let client = watch(plain(), effects.clone(), None);
    (watched(Some(effects.clone()), call(client)).await, effects)
}

/// [`one_try`] for a call that fails: whether another try follows.
async fn verdict<T>(call: impl AsyncFnOnce(ClientWithMiddleware) -> WeftResult<T>) -> Result<(), String> {
    let (answer, effects) = one_try(call).await;
    let Err(error) = answer else { panic!("the call fails") };
    again(&error, &effects)
}

/// The answers that say "not now", and what each says of a write and of a
/// read. A write needs an answer that turned it away for its rate or its
/// load, or a 503, whatever that one names: `_retry` accepts that a 503
/// may, rarely, have been carried out. No wait brings back the credit of a spent account.
#[tokio::test]
async fn a_write_is_tried_again_when_it_was_turned_away_or_answered_503() {
    let overloaded = "{\"error\":{\"type\":\"overloaded_error\"}}";
    let limited = "{\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\"}}";
    let google_down = "{\"error\":{\"code\":503,\"status\":\"UNAVAILABLE\"}}";
    let both = "{\"error\":{\"code\":503,\"status\":\"UNAVAILABLE\",\"errors\":[{\"reason\":\"rateLimitExceeded\"}]}}";
    let down = "{\"error\":\"service_unavailable\"}";
    let down_for_now = "{\"error\":\"temporarily_unavailable\"}";
    let too_slow = "{\"error\":\"request_timeout\"}";
    let no_credit = "{\"error\":{\"type\":\"insufficient_quota\",\"code\":\"insufficient_quota\"}}";
    let mut wrong = Vec::new();
    for (status, headers, body, write, read) in [
        (429, "", "", true, true),
        (408, "", "", false, true),
        (429, "", no_credit, false, false),
        (403, "", limited, true, true),
        (503, "", google_down, true, true),
        (503, "", both, true, true),
        (503, "", down, true, true),
        (500, "", down, false, true),
        (503, "", down_for_now, true, true),
        (400, "", too_slow, false, true),
        (529, "", "", true, true),
        (503, "retry-after: 2\r\n", "", true, true),
        (503, "", overloaded, true, true),
        (503, "", "", true, true),
        (503, "", no_credit, false, false),
        (502, "", "", false, true),
        (504, "", "", false, true),
        (502, "", overloaded, true, true),
        (500, "", "", false, false),
        (400, "", "", false, false),
        (404, "retry-after: 2\r\n", "", false, false),
    ] {
        let base = serving(move |_| reply(status, headers, body)).await;
        let wrote = verdict(async |client| checked_send(client.post(&base), "order").await).await;
        if wrote.is_ok() != write {
            wrong.push(format!("POST {status} {headers:?} {body:?}: {wrote:?}"));
        }
        let got = verdict(async |client| checked_send(client.get(&base), "read").await).await;
        if got.is_ok() != read {
            wrong.push(format!("GET {status} {headers:?} {body:?}: {got:?}"));
        }
        // A library that hands back the status and the body reads the same.
        for (write_or_read, expected) in [(http::Method::POST, write), (http::Method::GET, read)] {
            let (fact, effects) = one_try(async |client| {
                let resp = send(client.request(write_or_read, &base), "order").await?;
                let status = resp.status().as_u16();
                Ok(of_answer(status, &resp.text().await.unwrap()))
            })
            .await;
            let error = fact.unwrap().map_or_else(|| crate::error::node_error("refused"), |fact| fact.failure("busy"));
            if again(&error, &effects).is_ok() != expected {
                wrong.push(format!("of_answer {status} {headers:?} {body:?}, expected {expected}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    let base = serving(|_| reply(504, "", "")).await;
    let note = verdict(async |client| checked_send(client.post(&base), "order").await).await.unwrap_err();
    assert!(note.contains("(504 Gateway Timeout) does not say whether it was carried out") && note.contains("features.safeToRepeat"), "{note}");
    let marked = verdict(async |client| checked_send(client.post(&base).with_extension(SafeToRepeat), "order").await).await;
    assert_eq!(marked, Ok(()), "a request its node says is safe to send twice");
}

/// For a node that hands the status out itself: a busy answer is a
/// failure to try again exactly where a try would follow, and the last
/// try, like a node without `_retry`, gets the answer.
#[tokio::test]
async fn a_busy_status_is_a_failure_only_where_another_try_follows() {
    for (status, headers, write, read) in [(429, "", true, true), (408, "", false, true), (503, "retry-after: 1\r\n", true, true), (503, "", true, true), (504, "", false, true), (404, "", false, false)] {
        let base = serving(move |_| reply(status, headers, "")).await;
        for (method, expected) in [(http::Method::POST, write), (http::Method::GET, read)] {
            let (fact, _) = one_try(async |client| Ok(of_busy_answer(&send(client.request(method, &base), "ask").await?))).await;
            assert_eq!(fact.unwrap().is_some(), expected, "{status} {headers:?}");
            let resp = send(plain().get(&base), "ask").await.unwrap();
            assert_eq!(of_busy_answer(&resp), None, "no try follows");
        }
    }
}

/// A success that says no in its body refused the call when it names a
/// code; one that failed on its own side may have carried it out.
#[tokio::test]
async fn a_refusal_inside_a_success_counts_by_its_code() {
    for (code, follows, stands) in [("ratelimited", true, false), ("service_unavailable", false, true), ("fatal_error", false, true), ("not_in_channel", false, false)] {
        let base = serving(move |_| reply(200, "", &format!("{{\"ok\":false,\"error\":\"{code}\"}}"))).await;
        let (answer, effects) = one_try(async |client| flagged_call(client.post(&base), "ok", "error", "post").await).await;
        assert_eq!(again(&answer.unwrap_err(), &effects).is_ok(), follows, "{code}");
        assert_eq!(effects.first().is_some(), stands, "{code}: {:?}", effects.first());
    }
}

/// The write reached the first address and worked; whatever the address
/// it was sent on to answers says nothing about it.
#[tokio::test]
async fn a_redirect_never_clears_the_write_before_it() {
    let (_held, refused) = refusing();
    for (to, status, headers) in [
        ("/order", 429, ""),
        ("/after", 503, "retry-after: 1\r\n"),
        ("/after", 404, ""),
        (refused.as_str(), 0, ""),
    ] {
        for moved in [302, 303, 307] {
            let to = to.to_string();
            let hopped = AtomicBool::new(false);
            let base = serving(move |_| {
                if hopped.swap(true, Ordering::SeqCst) {
                    reply(status, headers, "")
                } else {
                    reply(moved, &format!("location: {to}\r\n"), "")
                }
            })
            .await;
            let url = format!("{base}/order");
            let (answer, effects) = one_try(async |client| checked_send(client.post(&url), "order").await).await;
            let note = again(&answer.unwrap_err(), &effects).expect_err("final");
            let did = effects.first().unwrap_or_else(|| panic!("{moved} then {status}: the write stands ({note})"));
            assert!(did.starts_with("sent a POST request to '127.0.0.1'"), "{did}");
        }
    }
    // A read followed to a busy address is still a read.
    let base = serving(|asked| if asked == "GET /a" { reply(302, "location: /b\r\n", "") } else { reply(429, "", "") }).await;
    assert_eq!(verdict(async |client| checked_send(client.get(format!("{base}/a")), "read").await).await, Ok(()));
}

/// What a lost call may have done is not known; one that never connected
/// did nothing.
#[tokio::test]
async fn a_lost_answer_is_final_for_a_write_and_harmless_for_a_read() {
    let hangs_up = serving(|_| String::new()).await;
    let cuts = serving(|_| CUT.into()).await;
    for base in [&hangs_up, &cuts] {
        let read_it = async |req: reqwest_middleware::RequestBuilder| -> WeftResult<String> {
            checked_send(req, "ask").await?.text().await.node_err("read the answer")
        };
        let wrote = verdict(async |client| read_it(client.post(base)).await).await;
        assert!(wrote.as_ref().is_err_and(|note| note.contains("features.safeToRepeat")), "{wrote:?}");
        assert_eq!(verdict(async |client| read_it(client.get(base)).await).await, Ok(()));
        assert_eq!(verdict(async |client| read_it(client.post(base).with_extension(SafeToRepeat)).await).await, Ok(()));
    }
    let (_held, refused) = refusing();
    assert_eq!(verdict(async |client| checked_send(client.post(&refused), "order").await).await, Ok(()));
    // Dropped on its way, nobody will ever know.
    let effects = Effects::of_try(false);
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", silent.local_addr().unwrap());
    let sending = watch(plain(), effects.clone(), None).post(url).send();
    tokio::time::timeout(Duration::from_millis(200), sending).await.unwrap_err();
    assert!(effects.first().is_some_and(|did| did.contains("never got its answer")), "{:?}", effects.first());
}

/// A client the node built is one weft never saw: whether its lost call,
/// or even its refused connection (it may have followed a redirect), was
/// carried out is not known, so it is final, saying so. Where no try
/// follows it fails as it always did.
#[tokio::test]
async fn a_failure_of_a_client_the_node_built_is_final() {
    let hangs_up = serving(|_| String::new()).await;
    let busy = serving(|_| reply(429, "", "")).await;
    let (_held, refused) = refusing();
    let own = crate::access::client::base_client();
    for url in [&hangs_up, &busy, &refused] {
        let ask = async || own.post(url).send().await.and_then(reqwest::Response::error_for_status).map(drop).node_err("order");
        let note = verdict(async |_| ask().await).await.unwrap_err();
        assert!(note.contains(UNSEEN_CALL) && note.contains("features.safeToRepeat"), "{url}: {note}");
        assert!(matches!(ask().await.unwrap_err(), WeftError::NodeFailed(_)), "without a try to follow");
    }
}

/// A paid call is never paid twice on weft's own judgement: sent and not
/// known refused, it counts even where sending it twice is safe.
#[tokio::test]
async fn a_paid_call_whose_answer_was_lost_is_final_even_for_a_read() {
    let hangs_up = serving(|_| String::new()).await;
    let gone = verdict(async |client| checked_send(client.get(&hangs_up).with_extension(Paid), "ask").await).await;
    assert!(gone.as_ref().is_err_and(|note| note.contains("made a paid call")), "{gone:?}");
    let safe = verdict(async |client| {
        checked_send(client.post(&hangs_up).with_extension(SafeToRepeat).with_extension(Paid), "ask").await
    })
    .await;
    assert!(safe.is_err(), "{safe:?}");
    let busy = serving(|_| reply(429, "", "")).await;
    assert_eq!(verdict(async |client| checked_send(client.post(&busy).with_extension(Paid), "ask").await).await, Ok(()));
}

/// The run's own infra: one address, opened for this run alone.
struct OneOfOurs(Arc<crate::outside::PrivateHosts>);

#[async_trait::async_trait]
impl crate::outside::OwnAddresses for OneOfOurs {
    async fn hosts_for(&self, url: &url::Url) -> Option<Arc<crate::outside::PrivateHosts>> {
        self.0.check_url(url).ok().map(|()| self.0.clone())
    }
}

/// A client whose list opens nothing, for a run whose own infra is `base`.
fn beside_own_infra(base: &str) -> ClientWithMiddleware {
    let nothing = crate::outside::opening_nothing();
    let ours = nothing.opening_written([base.trim_start_matches("http://")]).unwrap();
    crate::access::client::client_in(&crate::outside::Reach::of(nothing).with_own(Arc::new(OneOfOurs(ours))), Vec::new())
}

/// A call to the run's own infra leaves on another client than the one the
/// node holds. It is a call like any other all the same: what it did counts
/// (sent by hand too), and it ends with its run.
#[tokio::test]
async fn a_call_to_the_runs_own_infra_counts_and_ends_with_the_run() {
    let base = serving(|_| reply(200, "", "{}")).await;
    let effects = Effects::of_try(false);
    let client = watch(beside_own_infra(&base), effects.clone(), None);
    client.post(&base).send().await.expect("its own infra is reached");
    assert!(effects.first().is_some_and(|did| did.contains("sent a POST request")), "{:?}", effects.first());

    let by_hand = Effects::of_try(false);
    let request = reqwest::Client::new().post(&base).build().unwrap();
    let sent = watched(Some(by_hand.clone()), beside_own_infra(&base).execute(request)).await;
    sent.expect("its own infra is reached");
    assert!(by_hand.first().is_some_and(|did| did.contains("sent a POST request")), "{:?}", by_hand.first());

    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", silent.local_addr().unwrap());
    let flag = Arc::new(crate::cancellation::CancellationFlag::default());
    let client = crate::cancellation::ends_with_run(beside_own_infra(&base), flag.clone());
    let calling = tokio::spawn(client.post(&base).send());
    silent.accept().await.unwrap();
    flag.cancel_because(crate::run::CancelCause::User);
    let ended = tokio::time::timeout(Duration::from_secs(10), calling).await.expect("it ends with the run").unwrap();
    let ended = ended.unwrap_err();
    assert!(matches!(&ended, reqwest_middleware::Error::Middleware(why) if crate::cancellation::is_cancel(&**why)), "{ended:?}");
}

/// An address weft refuses is refused again next time, so no try follows,
/// written in numbers or behind a redirect.
#[tokio::test]
async fn a_refused_private_address_is_not_tried_again() {
    let (_held, inside) = refusing();
    let to = inside.clone();
    let outside = serving(move |_| reply(302, &format!("location: {to}\r\n"), "")).await;
    for url in [&inside, &outside] {
        let effects = Effects::of_try(false);
        let client = watch(beside_own_infra(&outside), effects.clone(), None);
        let error = watched(Some(effects.clone()), checked_send(client.get(url), "ask")).await.unwrap_err();
        assert!(error.to_string().contains("private_hosts"), "{url}: {error}");
        assert!(again(&error, &effects).is_err(), "{url}: {error}");
    }
}

/// A client many runs share marks the try whose body makes the call.
#[tokio::test]
async fn a_shared_client_marks_the_try_that_calls() {
    let base = serving(|_| reply(200, "", "{}")).await;
    let shared = watch_whoever_calls(plain(), "api");
    let (calls, beside) = (Effects::of_try(false), Effects::of_try(false));
    watched(Some(calls.clone()), shared.post(&base).send()).await.unwrap();
    watched(Some(beside.clone()), shared.get(&base).send()).await.unwrap();
    assert_eq!(calls.first().as_deref(), Some("sent a POST request to 'api'"));
    assert_eq!(beside.first(), None);
    shared.post(&base).send().await.expect("a run no try follows marks nothing");
}

/// A `once` accounts for what its own work did and nothing the body does
/// beside it; a save the node makes itself accounts for everything that
/// came back. A program call is numbered from the last save, so a save
/// that does not hold it makes it something done.
#[tokio::test]
async fn a_save_accounts_for_its_own_step_alone() {
    let effects = Effects::of_try(false);
    let step = OnceStep::new();
    effects.did("mailed beside it");
    step.run(async {
        effects.did("ordered in it");
        OnceStep::new().run(async { effects.did("paid in a step of its own") }).await;
    })
    .await;
    effects.step_saved(&effects.settled(), &step);
    assert_eq!(effects.first().as_deref(), Some("mailed beside it"));
    let under_way = effects.begin("uploaded it").unwrap();
    effects.saved(&effects.settled());
    assert_eq!(effects.first().as_deref(), Some("uploaded it"), "a call still on its way is in no save");
    drop(under_way);

    let effects = Effects::of_try(false);
    effects.called("started a run");
    assert_eq!(effects.first(), None, "the next try makes the same call and finds that run");
    effects.step_saved(&effects.settled(), &OnceStep::new());
    assert_eq!(effects.first().as_deref(), Some("started a run"));
}

/// A body given as a closure, as a node: `declares` is its
/// `features.declaresOutsideWork`.
struct Body<F> {
    declares: bool,
    run: F,
}

impl<F: Send + Sync> crate::node::NodeManifest for Body<F> {
    fn manifest(&self) -> &'static NodeMetadata {
        static MANIFESTS: std::sync::OnceLock<[NodeMetadata; 2]> = std::sync::OnceLock::new();
        let of = |declares: bool| {
            let features = if declares { json!({ "declaresOutsideWork": true }) } else { json!({}) };
            serde_json::from_value(json!({ "type": "Body", "label": "Body", "description": "test-only node", "features": features }))
                .expect("the manifest reads")
        };
        &MANIFESTS.get_or_init(|| [of(false), of(true)])[usize::from(self.declares)]
    }
}

#[async_trait::async_trait]
impl<F> Node for Body<F>
where
    F: Fn(RunContext) -> BoxFuture<'static, WeftResult<()>> + Send + Sync,
{
    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        (self.run)(ctx).await
    }
}

/// What a body left done after one try on a rig.
async fn left<F>(declares: bool, run: F) -> Option<String>
where
    F: Fn(RunContext) -> BoxFuture<'static, WeftResult<()>> + Send + Sync,
{
    let rig = FakeRig::new();
    rig.with_retry();
    rig.respond_status("GET", "/broken", 500, json!({}));
    rig.run(&Body { declares, run }, json!({})).await.ok().expect("the body returns");
    rig.would_repeat()
}

/// A state that is still being written when a call beside it comes back.
#[derive(serde::Deserialize)]
struct WrittenMeanwhile;

impl serde::Serialize for WrittenMeanwhile {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if let Some(effects) = current() {
            effects.did("ordered while the state was written");
        }
        serializer.serialize_unit_struct("WrittenMeanwhile")
    }
}

/// A save accounts for what had come back when it took the state, never
/// for what came back while it wrote it.
#[tokio::test]
async fn a_save_does_not_account_for_what_ended_while_it_wrote() {
    let saving = left(false, |ctx| {
        Box::pin(async move {
            let mut state = ctx.keep(WrittenMeanwhile).await?;
            ctx.done_outside("mailed before it")?;
            state.save().await
        })
    });
    assert_eq!(saving.await.as_deref(), Some("ordered while the state was written"));
}

/// Once the body ended, a task it left behind can still read, and is
/// refused everything that would count: nothing happens after weft decided
/// whether a new try follows. The refusal says how to have it done.
#[tokio::test]
async fn a_task_that_outlives_the_body_does_nothing_more() {
    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = asked.clone();
    let base = serving(move |line| {
        seen.lock().unwrap().push(line.split(' ').next().unwrap_or_default().to_string());
        reply(200, "", "{}")
    })
    .await;
    let (ended, body_ended) = tokio::sync::oneshot::channel::<()>();
    let (task, effects) = one_try(async |client| {
        let effects = current().expect("a try may follow");
        Ok(tokio::spawn(async move {
            body_ended.await.expect("the body ends");
            let sent = checked_send(client.post(&base), "order").await.map(drop);
            let paid = checked_send(client.get(&base).with_extension(Paid), "ask").await.map(drop);
            let own_call = async { panic!("a call of weft's own is not made") };
            let stored = acting(Some(effects.clone()), Some("stored the file 'x.txt'".into()), own_call).await;
            let shared = effects.takes("taken up the shared 'line'");
            let stopped = effects.does("stopped the runs tagged 'shop'");
            (vec![sent, paid, stored, shared, stopped], checked_send(client.get(&base), "read").await.map(drop))
        }))
    })
    .await;
    assert_eq!(effects.first(), None);
    ended.send(()).expect("the task waits");
    let (refused, read) = task.unwrap().await.expect("the task ends");
    for outcome in refused {
        let why = outcome.expect_err("refused").to_string();
        assert!(why.contains("body had already returned") && why.contains("`.await` its handle"), "{why}");
    }
    read.expect("a read is harmless");
    assert_eq!(*asked.lock().unwrap(), ["GET"]);
}

/// What a node says it does out of weft's sight is refused like the rest
/// once its body ended, so a task that says it first does not do it.
#[tokio::test]
async fn saying_what_is_done_outside_is_refused_after_the_body() {
    let said = left(false, |ctx| {
        Box::pin(async move {
            ctx.done_outside("sent the first mail")?;
            // The rig holds a body to letting go of its `ctx`, so its try
            // is closed from inside.
            watched(current(), async {}).await;
            let why = ctx.done_outside("sent the second mail").expect_err("refused").to_string();
            assert!(why.contains("would still have sent the second mail, while weft") && !why.contains("  "), "{why}");
            Ok(())
        })
    });
    assert_eq!(said.await.as_deref(), Some("sent the first mail"));
}

/// Work done outside weft's sight counts once it went through, or may
/// have, and not when it says nothing was done.
#[tokio::test]
async fn work_done_outside_stops_counting_only_when_it_did_nothing() {
    fn sending(ends: fn() -> WeftResult<()>) -> impl Fn(RunContext) -> BoxFuture<'static, WeftResult<()>> + Send + Sync {
        move |ctx| {
            Box::pin(async move {
                let sent = ctx.do_outside("sent the mail", async { ends() }).await;
                assert_eq!(sent.is_ok(), ends().is_ok(), "the work's own answer comes back");
                Ok(())
            })
        }
    }
    let sent = Some("sent the mail");
    assert_eq!(left(true, sending(|| Ok(()))).await.as_deref(), sent);
    assert_eq!(left(true, sending(|| Err(crate::error::temporary("busy")))).await, None);
    for unknown in [
        (|| Err(crate::retry::Temporary::maybe_done().failure("gone"))) as fn() -> WeftResult<()>,
        || Err(crate::error::node_error("broken")),
    ] {
        assert!(left(true, sending(unknown)).await.is_some_and(|did| did.starts_with("sent the mail, and it failed")));
    }
}

/// A client one firing put in a shared thing serves every later one: a
/// call counts for the body that makes it, never for the one that was
/// handed the client, whose try is over.
#[tokio::test]
async fn a_client_kept_in_a_shared_thing_counts_for_the_body_that_calls() {
    const SHOP: &str = "https://api.example/shop";
    for pooled in [false, true] {
        let rig = FakeRig::new();
        rig.with_retry();
        rig.respond("POST", "/shop", json!({}));
        let built = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let builds = built.clone();
        let run = move |ctx: RunContext| -> BoxFuture<'static, WeftResult<()>> {
            let builds = builds.clone();
            Box::pin(async move {
                let build = |()| async {
                    builds.fetch_add(1, Ordering::SeqCst);
                    Ok(ctx.http())
                };
                let client: ClientWithMiddleware = if pooled {
                    ctx.pool("shop", build).take().await?.clone()
                } else {
                    (*ctx.shared("shop", build).await?).clone()
                };
                // As a body no try follows makes it, then as this one does.
                watched(None, checked_send(client.post(SHOP), "order")).await?;
                assert_eq!(current().expect("a try may follow").first(), None, "the other body's call");
                checked_send(client.post(SHOP), "order").await.map(drop)
            })
        };
        let node = Body { declares: true, run };
        for firing in 1..=2 {
            rig.run(&node, json!({})).await.ok().unwrap_or_else(|_| panic!("firing {firing}, pooled: {pooled}"));
            assert_eq!(rig.would_repeat().as_deref(), Some("sent a POST request to 'api.example'"), "firing {firing}, pooled: {pooled}");
        }
        assert_eq!(built.load(Ordering::SeqCst), 1, "the second firing took the first one's client");
    }
}

/// weft does not see what a body does with a thing its worker keeps, so
/// taking one counts, unless the node says it declares it. One that could
/// not be made was not used.
#[tokio::test]
async fn taking_a_shared_thing_counts_unless_the_node_declares_its_work() {
    let shared = |ctx: RunContext| -> BoxFuture<'static, WeftResult<()>> {
        Box::pin(async move { ctx.shared("line", |()| async { Ok(7u32) }).await.map(drop) })
    };
    let pooled = |ctx: RunContext| -> BoxFuture<'static, WeftResult<()>> {
        Box::pin(async move { ctx.pool("lines", |()| async { Ok(7u32) }).take().await.map(drop) })
    };
    let failed = |ctx: RunContext| -> BoxFuture<'static, WeftResult<()>> {
        Box::pin(async move {
            ctx.shared("line", |()| async { Err::<u32, _>(crate::error::node_error("down")) }).await.map(drop).unwrap_err();
            ctx.pool("lines", |()| async { Err::<u32, _>(crate::error::node_error("down")) }).take().await.map(drop).unwrap_err();
            Ok(())
        })
    };
    assert!(left(false, shared).await.is_some_and(|did| did.starts_with("taken up the shared 'line'")));
    assert!(left(false, pooled).await.is_some_and(|did| did.starts_with("taken up the shared 'lines'")));
    assert_eq!(left(true, shared).await, None);
    assert_eq!(left(true, pooled).await, None);
    assert_eq!(left(false, failed).await, None);
}

/// Storing a file for the project counts from before the call: dropped
/// half way, or failed without saying whether it was stored, it may be
/// there. A file of the run alone goes with the run.
#[tokio::test]
async fn a_file_on_its_way_counts_before_it_is_stored() {
    fn dropped_half_way(ctx: &RunContext, scope: StorageScope) {
        let never_ends = Box::pin(futures::stream::pending());
        assert!(ctx.storage(scope).put_stream(never_ends, "text/plain", "x.txt", None).now_or_never().is_none());
    }
    let put = left(false, |ctx| {
        Box::pin(async move {
            dropped_half_way(&ctx, StorageScope::Project);
            Ok(())
        })
    });
    assert!(put.await.is_some_and(|did| did.starts_with("stored the file 'x.txt', and never got its answer")));
    let of_the_run = left(false, |ctx| {
        Box::pin(async move {
            dropped_half_way(&ctx, StorageScope::Run);
            Ok(())
        })
    });
    assert_eq!(of_the_run.await, None);
    let fetched = left(false, |ctx| {
        Box::pin(async move {
            let files = ctx.storage(StorageScope::Project);
            files.put_from_url("https://api.example/broken", None, Some("y.txt"), None).await.unwrap_err();
            Ok(())
        })
    });
    assert!(fetched.await.is_some_and(|did| did.starts_with("stored the file 'y.txt', and it failed")));
    let copied = left(false, |ctx| {
        Box::pin(async move {
            let gone = crate::storage::FileHandle::Url {
                url: "https://api.example/broken".into(),
                mime_type: "text/plain".into(),
                filename: "z.txt".into(),
                size_bytes: 1,
            };
            ctx.storage(StorageScope::Project).copy(&gone, None).await.unwrap_err();
            Ok(())
        })
    });
    assert!(copied.await.is_some_and(|did| did.contains("z.txt")));
}

/// A live session counts from its dial, and stops counting only when the
/// dial says nothing was opened.
#[tokio::test]
async fn a_session_being_dialled_counts() {
    struct Dials(Option<fn() -> WeftError>);
    #[async_trait::async_trait]
    impl crate::access::socket::SocketDial for Dials {
        async fn dial(&self, _url: &str) -> WeftResult<crate::access::socket::ProviderSocket> {
            match self.0 {
                Some(error) => Err(error()),
                None => std::future::pending().await,
            }
        }
    }
    let left = |dials: Dials| {
        let effects = Effects::of_try(false);
        let dial = crate::access::socket::RunDial {
            inner: Arc::new(dials),
            flag: crate::cancellation::CancellationFlag::new_arc(),
            watched: Some((effects.clone(), "voice".into())),
        };
        let _ = crate::access::socket::SocketDial::dial(&dial, "wss://voice.example").now_or_never();
        effects.first()
    };
    assert!(left(Dials(None)).is_some_and(|did| did.starts_with("opened a live session with 'voice', and never")));
    assert!(left(Dials(Some(|| crate::error::node_error("the session broke")))).is_some());
    assert_eq!(left(Dials(Some(|| crate::error::temporary("nobody answered")))), None);
}
