//! The public events receiver: `POST /events/{service}/{topic}`,
//! where providers deliver the pushes that serve `provider_events`
//! subscriptions on the dial-in transport.
//!
//! The dispatcher stays secret-free: the raw request (exact bytes,
//! headers, query) is forwarded to the broker, which holds the
//! registered apps' secrets and answers a verdict.
//!
//! Then this side does what it owns, and STOPS there. It owns the
//! public door, the verdict, narrowing the candidates to the signals
//! hanging off the connections the broker named, holding each to its
//! tenant, and pushing every resulting fire through the same lifecycle
//! gate every external fire passes (a parked project parks the fire; a
//! wiped one refuses it). It does NOT own which signals a push feeds:
//! that reads a trigger kind's own settings, the kinds live in the
//! listener, and asking it is one call (`/match_push`). Nothing here
//! names a kind, and a new sort of push-fed trigger is listener code
//! only.
//!
//! Delivery is at-least-once: the 200 goes out only once every matched
//! fire is with its trigger (a run, or a place in its queue), and a push
//! some trigger could not take is answered 5xx so the provider sends it
//! again. The triggers are offered the push all at once, so one that is
//! slow or cannot take it holds back none of the others, and no worker is
//! waited for past [`PUSH_ANSWER_WITHIN`] of the push arriving: an
//! offer its worker has not settled by then puts the event in its
//! trigger's queue and goes on from there
//! (`crate::api::signal::fire_named_signal_by`). That bounds the workers,
//! which are what takes long (one asleep takes many seconds to start).
//! The steps around them are not bounded by it and take what they take,
//! normally milliseconds: the broker's check of the
//! push, the listener's match, each trigger's gate read, the queue write,
//! and an answer to a waiting run. A push sent again is the same
//! event: each fire is named after the push and its signal
//! ([`push_name`]), so the triggers that took it the first time recognize
//! it (a durable trigger starts no second run; a fast one only knows a
//! run still going on the same copy of its worker) and only the ones that
//! did not take it start one.

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use serde_json::Value;
use std::collections::BTreeMap;
use weft_task_store::db::Client as _;

use weft_broker_client::protocol::{EventVerdict, EventVerifyRequest};

use crate::state::DispatcherState;

/// One matched subscription, ready to fire.
struct MatchedSignal {
    token: String,
    payload: Value,
}

/// How long after a push arrived the workers of the triggers it feeds
/// are waited for at the longest, whatever they are doing (asleep,
/// starting, busy): past it, an event not settled goes in its queue and
/// the provider is answered. Providers give up on a push quickly and send
/// it again (Slack after 3 seconds), and stop sending to an address that
/// keeps answering late, so this stays under the shortest of them with
/// room for the queue write and the way back. It counts from the arrival:
/// the broker's check and the match come out of the same seconds, and if
/// they alone pass it, every event goes in its queue at once. They are not
/// cut short by it: a push whose check or match is slow is answered late,
/// which a provider treats as a push to send again.
const PUSH_ANSWER_WITHIN: std::time::Duration = std::time::Duration::from_secs(2);

/// For how long two pushes that carry no id of their own and say exactly
/// the same count as one event. A provider that sends a push again does
/// it within minutes of a failed answer, so the first retries fall in the
/// window; two pushes further apart that truly say the same are two
/// events. The window is a fixed slice of the clock, so a retry that
/// crosses its edge is a new event too.
const SAME_PUSH_WINDOW_SECS: i64 = 300;

/// The name of the event one push is, the same when the provider sends it
/// again. With `event_id`, the provider's own id for it (the service's
/// `eventId`), nothing else is read. Without one, the push is told by what
/// it says (its body, and the named fields, which carry what it says in
/// its headers), within [`SAME_PUSH_WINDOW_SECS`] of the clock `now`.
fn push_name(service: &str, topic: &str, event_id: Option<&str>, body: &[u8], named_event: &Value, now: i64) -> String {
    match event_id {
        Some(id) => format!("push:{service}/{topic}:id:{id}"),
        None => {
            let mut says = body.to_vec();
            says.push(0);
            says.extend_from_slice(named_event.to_string().as_bytes());
            let says = weft_core::project::hash::sha256_hex(&says);
            format!("push:{service}/{topic}:says:{says}:{}", now.div_euclid(SAME_PUSH_WINDOW_SECS))
        }
    }
}

/// Offer a push to each signal it feeds, all of them at the same time,
/// and answer the failures: none waits for another, and none is left out
/// for what became of another.
async fn offer_each<T, F, Fut>(matched: Vec<T>, offer: F) -> Vec<(StatusCode, String)>
where
    F: FnMut(T) -> Fut,
    Fut: std::future::Future<Output = Result<(), (StatusCode, String)>>,
{
    futures::future::join_all(matched.into_iter().map(offer)).await.into_iter().filter_map(Result::err).collect()
}

/// What a provider is told of a push some of its triggers did not take:
/// the first failure's status (they are all 5xx), and each one's reason.
fn not_taken(matched: usize, failed: &[(StatusCode, String)]) -> Option<(StatusCode, String)> {
    let (status, _) = failed.first()?;
    let reasons: Vec<&str> = failed.iter().map(|(_, why)| why.as_str()).collect();
    Some((*status, format!("{} of the {matched} triggers this event feeds did not take it ({}); send it again", failed.len(), reasons.join("; "))))
}

/// POST /events/{service}/{topic}: accept one provider push.
pub async fn receive_event(
    State(state): State<DispatcherState>,
    Path((service, topic)): Path<(String, String)>,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let answer_by = tokio::time::Instant::now() + weft_core::time_scale::scaled(PUSH_ANSWER_WITHIN);
    // The path segments ride into SQL and log lines; hold them to the
    // service charset before anything else.
    if !weft_core::node::is_valid_provider_name(&service)
        || !weft_core::node::is_valid_provider_name(&topic)
    {
        return (StatusCode::NOT_FOUND, "unknown event source").into_response();
    }

    let verify = EventVerifyRequest {
        service: service.clone(),
        topic: topic.clone(),
        body_b64: base64::engine::general_purpose::STANDARD.encode(&body),
        headers: weft_core::net::request_headers(&headers),
        query,
        // The route is POST-mounted (address-proving handshakes POST
        // too); schemes that sign the method cover this literal.
        method: "POST".to_string(),
    };
    let verdict: EventVerdict =
        match crate::broker_admin::forward_json(&state, weft_broker_client::protocol::EVENTS_VERIFY, &verify).await {
            Ok(v) => v,
            // The broker's status class IS the answer: a forged push
            // meets its 401 verbatim, an unknown source its 404.
            Err((status, msg)) => return (status, msg).into_response(),
        };

    match verdict {
        EventVerdict::Challenge { body, content_type } => (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, content_type)],
            body,
        )
            .into_response(),
        EventVerdict::Drop { reason } => {
            tracing::debug!(
                target: "weft_dispatcher::provider_events",
                %service, %topic, %reason,
                "verified push dropped"
            );
            StatusCode::OK.into_response()
        }
        EventVerdict::Deliver { named_event, targets, signal_token, event_id } => {
            let matched = match match_signals(
                &state,
                &service,
                &topic,
                &named_event,
                &targets,
                signal_token,
            )
            .await
            {
                Ok(m) => m,
                Err(e) => {
                    tracing::error!(
                        target: "weft_dispatcher::provider_events",
                        %service, %topic, error = %format!("{e:#}"),
                        "subscription matching failed"
                    );
                    return (StatusCode::INTERNAL_SERVER_ERROR, "matching failed".to_string())
                        .into_response();
                }
            };
            // The provider is told "delivered" only once every matched
            // fire is on the durable side (a run, or a place in its
            // trigger's queue), and by `answer_by` whatever the workers
            // do. Every one is tried, at the same time: a trigger that
            // cannot take the push (its queue is full) is no reason to
            // keep it from the others. Any such failure answers
            // 5xx, saying why, so the provider sends the push again; the
            // triggers that took it recognize it by its name then. A
            // lifecycle refusal (a wiped project's 410) is a final answer
            // a retry cannot change, so it stays inside the 200.
            let name = push_name(&service, &topic, event_id.as_deref(), &body, &named_event, crate::lease::now_unix());
            let count = matched.len();
            let failed = offer_each(matched, |m| dispatch_one(&state, m, &name, answer_by)).await;
            match not_taken(count, &failed) {
                Some(answer) => answer.into_response(),
                None => StatusCode::OK.into_response(),
            }
        }
    }
}

/// The signals this push feeds, with each one's payload.
///
/// Two steps, and the split between them is the tier boundary. HERE:
/// narrow the candidates to the signals hanging off the connections the
/// broker named, and hold each to the tenant it was matched under. THE
/// LISTENER: decide which of those the push actually addresses and what
/// it wakes with, because that reads a kind's own settings (its topic,
/// its subscription scope) and applies the signal's filter through the
/// one gate every fire passes.
///
/// Nothing in this function names a signal kind, and nothing in it reads
/// a kind's config. That is the point: a second kind of push-fed trigger
/// lands as listener code, and a push that feeds one is not silently
/// matched by nothing here.
async fn match_signals(
    state: &DispatcherState,
    service: &str,
    topic: &str,
    named_event: &Value,
    targets: &[weft_broker_client::protocol::EventTargetWire],
    signal_token: Option<String>,
) -> anyhow::Result<Vec<MatchedSignal>> {
    // Entry AND resume signals both feed from pushes: a trigger fires
    // a fresh run, an awaited signal (a node parked on
    // a wait on `ProviderEvents`, e.g. a Slack button wait)
    // resumes its run. The lifecycle gate downstream already
    // routes each by its row's own is_resume; a resume signal always
    // carries a predicate pinning it to its minted correlation id
    // (registration refuses a predicate-less provider_events resume),
    // so a broad push never resumes the wrong wait.
    let rows = match signal_token {
        Some(token) => {
            state
                .pg_pool
                .query(
                    "SELECT token, tenant_id, access_id FROM signal
                     WHERE token = $1",
                    &[&token],
                )
                .await?
        }
        None => {
            let access_ids: Vec<String> =
                targets.iter().map(|t| t.access_id.clone()).collect();
            // `access_id` is written on the row at register time from
            // the spec, exactly so this match is one indexed filter
            // instead of a spec-parsing table scan.
            state
                .pg_pool
                .query(
                    "SELECT token, tenant_id, access_id FROM signal
                     WHERE access_id = ANY($1)",
                    &[&access_ids],
                )
                .await?
        }
    };

    let mut candidates: Vec<String> = Vec::new();
    for row in rows {
        let token: String = row.try_get("token")?;
        let tenant_id: String = row.try_get("tenant_id")?;
        let access_id: Option<String> = row.try_get("access_id")?;
        // Defense in depth on the account-routed path: the signal's
        // connection must belong to the tenant the broker matched it
        // under. A mismatch means the rows drifted; refuse the pair
        // rather than fire across the wall. This is a tenancy check,
        // not a routing one, which is why it stays on this side.
        if !targets.is_empty() {
            let target_ok = targets.iter().any(|t| {
                access_id.as_deref() == Some(t.access_id.as_str()) && t.tenant_id == tenant_id
            });
            if !target_ok {
                continue;
            }
        }
        candidates.push(token);
    }
    if candidates.is_empty() {
        return Ok(Vec::new());
    }

    // Ask the listener, once for all of them: one account-routed push can
    // feed many subscriptions, and a call per candidate would make the
    // provider wait on a round trip each.
    let push = weft_core::signal::listener_protocol::PushEvent {
        service: service.to_string(),
        topic: topic.to_string(),
        event: named_event.clone(),
    };
    Ok(state
        .listener
        .match_push(&push, &candidates)
        .await?
        .into_iter()
        .map(|m| MatchedSignal { token: m.token, payload: m.payload })
        .collect())
}

/// Push one fire through the shared lifecycle gate (park / refuse /
/// dispatch). A lifecycle refusal (4xx: the project is wiped, the
/// token gone) is a final answer, logged and absorbed; an
/// infrastructure failure (5xx) bubbles as `Err` with its reason, so the
/// receive handler answers 5xx and the provider redelivers. The fire is
/// the event `name` for this signal, under the same id each time the push
/// comes.
async fn dispatch_one(state: &DispatcherState, m: MatchedSignal, name: &str, answer_by: tokio::time::Instant) -> Result<(), (StatusCode, String)> {
    let fire_id = weft_core::door_fire::fire_named(&m.token, name);
    match crate::api::signal::fire_named_signal_by(state, &m.token, m.payload, fire_id, answer_by).await {
        Ok(status) => {
            tracing::debug!(
                target: "weft_dispatcher::provider_events",
                token = %m.token, status = %status.as_u16(),
                "event fire dispatched"
            );
            Ok(())
        }
        Err((status, msg)) if status.is_server_error() => {
            tracing::error!(
                target: "weft_dispatcher::provider_events",
                token = %m.token, status = %status.as_u16(), %msg,
                "event fire failed"
            );
            Err((status, msg))
        }
        Err((status, msg)) => {
            tracing::warn!(
                target: "weft_dispatcher::provider_events",
                token = %m.token, status = %status.as_u16(), %msg,
                "event fire refused"
            );
            Ok(())
        }
    }
}

#[cfg(test)]
mod push_identity {
    use super::*;
    use serde_json::json;

    /// A push sent again is the same event for each signal it feeds, and
    /// another event for every other signal; a push with an id of its own
    /// is told by that id alone, and one without by what it says, for a
    /// while.
    #[test]
    fn a_push_sent_again_makes_the_same_fire_of_each_signal() {
        let fire = |token: &str, name: &str| weft_core::door_fire::fire_named(token, name);
        let named = |id: Option<&str>, body: &[u8], now: i64| push_name("slack", "messages", id, body, &json!({ "text": "hi" }), now);
        let now = 1_700_000_100;

        // The provider's id: the body, its length and the hour do not matter.
        let first = named(Some("Ev1"), b"{\"retry\":0}", now);
        assert_eq!(first, named(Some("Ev1"), b"{\"retry\":1,\"reason\":\"timeout\"}", now + 86_400));
        assert_ne!(first, named(Some("Ev2"), b"{\"retry\":0}", now));
        assert_eq!(fire("sig-a", &first), fire("sig-a", &first));
        assert_ne!(fire("sig-a", &first), fire("sig-b", &first), "each signal it feeds gets a fire of its own");
        assert_ne!(first, push_name("slack", "reactions", Some("Ev1"), b"", &json!({}), now), "another topic's ids are its own");

        // No id: the same words within the window are one event, and two
        // events past it, or when anything they say differs.
        let window = now - now.rem_euclid(SAME_PUSH_WINDOW_SECS);
        let said = named(None, b"{\"a\":1}", window);
        assert_eq!(said, named(None, b"{\"a\":1}", window + SAME_PUSH_WINDOW_SECS - 1));
        assert_ne!(said, named(None, b"{\"a\":1}", window + SAME_PUSH_WINDOW_SECS), "the same words later are a new event");
        assert_ne!(said, named(None, b"{\"a\":2}", window));
        // A push that says everything in its headers has an empty body:
        // the named fields tell two of them apart.
        let headers_only = |number: u64| push_name("google", "drive_changes", None, b"", &json!({ "messageNumber": number }), window);
        assert_ne!(headers_only(7), headers_only(8));
    }

    /// The triggers a push feeds are offered it at the same time: one
    /// whose worker takes half a minute to say what became of it does not
    /// make the ones offered after it wait, where each used to wait for
    /// the one before.
    #[tokio::test(start_paused = true)]
    async fn a_slow_trigger_holds_back_none_of_the_others() {
        let began = tokio::time::Instant::now();
        let settled = std::sync::Mutex::new(Vec::new());
        let failed = offer_each(vec![("slow", 30), ("fast", 0), ("later", 1)], |(token, secs)| {
            let settled = &settled;
            async move {
                tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
                settled.lock().unwrap().push((token, began.elapsed().as_secs()));
                Ok(())
            }
        })
        .await;
        assert!(failed.is_empty());
        assert_eq!(*settled.lock().unwrap(), [("fast", 0), ("later", 1), ("slow", 30)], "each settles in its own time");
    }

    /// A trigger that cannot take a push keeps it from none of the
    /// others: A, B and C are all offered it though B's queue is full.
    #[tokio::test]
    async fn a_trigger_that_cannot_take_a_push_holds_back_none_of_the_others() {
        let offered = std::sync::Mutex::new(Vec::new());
        let failed = offer_each(vec!["a", "b", "c"], |token| {
            offered.lock().unwrap().push(token);
            async move {
                match token {
                    "b" => Err((StatusCode::SERVICE_UNAVAILABLE, "b's queue is full".to_string())),
                    _ => Ok(()),
                }
            }
        })
        .await;
        assert_eq!(*offered.lock().unwrap(), ["a", "b", "c"]);
        assert_eq!(failed, [(StatusCode::SERVICE_UNAVAILABLE, "b's queue is full".to_string())]);
    }

    /// The provider is answered with every reason a trigger did not take
    /// its push, and 200 when they all did.
    #[test]
    fn a_push_not_taken_everywhere_says_by_how_many_and_why() {
        assert_eq!(not_taken(3, &[]), None);
        let full = (StatusCode::SERVICE_UNAVAILABLE, "the event was not taken: its trigger's queue of waiting events is full".to_string());
        let (status, said) = not_taken(3, &[full]).unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(said.starts_with("1 of the 3 triggers this event feeds did not take it") && said.contains("queue of waiting events is full") && said.ends_with("send it again"), "{said}");
    }
}

#[cfg(test)]
mod tier_boundary {
    /// This module's own source, read at compile time.
    const SOURCE: &str = include_str!("provider_events.rs");

    /// The source WITHOUT this test module, since the list of things to
    /// look for would otherwise be found in the looking.
    fn code() -> &'static str {
        SOURCE.split("#[cfg(test)]").next().expect("a split always yields a first piece")
    }

    /// The public events receiver must hold NO knowledge of any trigger
    /// kind. It takes the push at the door, has it verified, narrows the
    /// candidates by connection, and asks the listener which of them the
    /// push feeds; the listener owns the rest because the rest is a
    /// kind's own vocabulary.
    ///
    /// This is a source check rather than a behaviour check on purpose.
    /// The damage from putting the knowledge back is SILENT: a second
    /// sort of push-fed trigger simply never matches, the provider is
    /// answered 200, and nothing fires anywhere with no error to see. So
    /// the thing to catch is the shape, at the moment somebody writes
    /// it, not a symptom later.
    #[test]
    fn the_receiver_names_no_kind_and_reads_no_kind_config() {
        // Each of these was here before the matching moved to the
        // listener, and each is one way the knowledge creeps back.
        let forbidden = [
            // Matching rows by kind tag.
            ("\"provider_events\"", "match signals by kind tag"),
            // Parsing a signal's spec to read a kind's settings.
            ("spec_json", "parse a signal spec to read a kind's config"),
            // A kind's own config keys.
            ("\"topic\"", "read a kind's topic setting"),
            ("\"scope\"", "read a kind's subscription scope"),
            // The filter gate, which the listener owns for every kind.
            ("predicate::matches", "re-implement the shared filter gate"),
        ];
        for (needle, what) in forbidden {
            assert!(
                !code().contains(needle),
                "the events receiver must not {what}: found `{needle}`. \
                 Which signals a push feeds is the listener's answer \
                 (`/match_push`), because it reads a trigger kind's own \
                 settings. Adding it back here means a new push-fed kind \
                 silently matches nothing."
            );
        }
    }
}
