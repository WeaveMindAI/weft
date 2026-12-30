//! Periodic HTTP poll handler. Hits the configured URL once per wake,
//! every `interval_secs`, and fires the response body (JSON if it
//! parses, else a JSON string), or, in delta mode, one fire per new item
//! past the cursor kept on the signal row. Nothing runs between polls:
//! each wake polls once and sets the next, carrying the row along
//! (`WakeBody::row`), so a poll that found nothing new touches no
//! database, and the row is written only when the cursor moves or the
//! polls start failing, fail long enough to say so loudly, or work again.
//!
//! As an entry trigger every fire starts a fresh run. As a parked
//! run's wait (`state.wait`, a node waiting for an outside job to
//! finish) the first poll runs at once, so a job already done resumes
//! the run without waiting an interval, and the first answer that passes
//! the signal's filter resumes it; after that the signal polls no more.
//! Meanwhile the wait keeps the raw last answer it read, written to the
//! row only when it changed, which the waiting node shows and a reader
//! of its state parses (`KindHandler::last_answer`).
//! Delta mode is refused there: its first poll primes silently, which
//! would swallow the very answer the run waits for.
//!
//! A delta feed that answers in pages, newest first, declares how to ask
//! for the next one (`PollDelta::paging`): each poll follows the pages
//! until one holds an item already seen, and fires every new item it
//! read. Past `MAX_PAGES` pages of new items it fails the poll, naming the
//! trigger, and fires nothing: a burst is caught up whole or not at all,
//! never cut to its newest pages.


use anyhow::Result;
use serde_json::Value;
use tracing::warn;
use weft_core::primitive::{SignalAuth, SignalRouting, SignalSpec, SignalSurface};
use weft_core::signal::{PollEndpoint, Signal};

use weft_core::signal::listener_protocol::LastAnswer;
use crate::registry::RegisteredSignal;

use async_trait::async_trait;

use super::{BetweenFires, KindHandler, LiveCtx, RowState, SpawnCtx, WakeFrom, Woke, Woken};
use weft_core::live::{LiveFeed, LiveItem};

pub struct PollEndpointHandler;

#[async_trait]
impl KindHandler for PollEndpointHandler {
    fn tag(&self) -> &'static str {
        PollEndpoint::TAG
    }

    fn between_fires(&self, _spec: &SignalSpec, _kind_state: &Value) -> Result<BetweenFires> {
        Ok(BetweenFires::Wakes)
    }

    fn compute_routing(&self, _spec: &SignalSpec) -> Result<SignalRouting> {
        Ok(SignalRouting {
            surface: SignalSurface::Internal,
            auth: SignalAuth::None,
            auth_config: Value::Null,
        })
    }

    /// An entry starts unprimed: its first poll primes the cursor
    /// silently. A run's wait pins its first poll at the moment it was
    /// asked for, so the job it waits on is checked at once.
    fn compute_initial_state(&self, _spec: &SignalSpec, asked_at_unix_ms: i64, is_resume: bool) -> Result<Value> {
        let first_poll_at_ms = is_resume.then_some(asked_at_unix_ms);
        Ok(PollState { first_poll_at_ms, ..PollState::default() }.to_value())
    }

    /// The feed a poll reads: where it asks and how, how the answer
    /// parses and where the cursor sits in it, and the connection that
    /// signs it. Its cadence, its filters and what a fire carries are not
    /// part of it: changing them reads the same feed.
    fn source(&self, spec: &SignalSpec) -> Result<Option<Value>> {
        let poll: PollEndpoint = serde_json::from_value(spec.config.clone())
            .map_err(|e| anyhow::anyhow!("malformed poll_endpoint spec: {e}"))?;
        Ok(Some(feed_of(&poll, &spec.access)))
    }

    /// The cursor, so what the feed queued since is delivered rather than
    /// discarded by priming again (on an acknowledged-cursor feed like
    /// Telegram, priming again would tell the provider to drop it). The
    /// failure streak is the last registration's, and starts over.
    ///
    /// A cursor that cannot be read is not carried: the poll primes again,
    /// from what the feed holds then ([`super::carried_or_fresh`]).
    fn carry(&self, _spec: &SignalSpec, prior: &Value) -> Result<Value> {
        Ok(carried(prior))
    }

    fn check_resume(&self, spec: &SignalSpec) -> Result<()> {
        let poll: PollEndpoint = serde_json::from_value(spec.config.clone())
            .map_err(|e| anyhow::anyhow!("malformed poll_endpoint spec: {e}"))?;
        anyhow::ensure!(
            poll.delta.is_none(),
            "a run waiting on a poll_endpoint cannot use delta mode: its first poll primes the \
             cursor silently, which would swallow the answer the run waits for. Drop `delta` and \
             say when the answer is the one to resume on with filters (for example `status` \
             matching `COMPLETED|FAILED`)"
        );
        Ok(())
    }

    /// The next point on the poll's grid: every `interval_secs` counted
    /// from the epoch, so everyone asking within one interval (a
    /// registration and the rehydrate after it, two copies of the
    /// listener) names the same moment and sets one wake. A slow poll
    /// or a late wake skips the points it missed rather than polling in
    /// a burst to catch up.
    ///
    /// A run's wait first polls at its pinned moment (when it was asked
    /// for), and stops for good once it delivered its answer.
    fn next_wake(&self, spec: &SignalSpec, state: &Value, _from: WakeFrom, now_ms: i64) -> Result<Option<i64>> {
        let poll: PollEndpoint = serde_json::from_value(spec.config.clone())
            .map_err(|e| anyhow::anyhow!("malformed poll_endpoint spec: {e}"))?;
        // A state that does not read names no moment of its own, so the
        // poll comes at its usual one and decides what that means: a
        // trigger starts over from now, a run's wait ends.
        let state = PollState::read(state).unwrap_or_default();
        if state.resumed {
            return Ok(None);
        }
        if let Some(first) = state.first_poll_at_ms {
            return Ok(Some(first));
        }
        Ok(Some(next_grid_point(now_ms, poll.interval_secs)))
    }

    async fn on_wake(&self, spec: &SignalSpec, woken: Woken, ctx: SpawnCtx) -> Result<Option<Woke>> {
        let poll: PollEndpoint = serde_json::from_value(spec.config.clone())
            .map_err(|e| super::for_good(anyhow::anyhow!("malformed poll_endpoint spec: {e}")))?;
        // Registration refuses this (`check_resume`); a row that holds it
        // anyway was written past that check and is refused here too.
        if woken.is_resume && poll.delta.is_some() {
            return Err(super::for_good(anyhow::anyhow!("a run waiting on a poll_endpoint cannot use delta mode")));
        }
        poll_once(&poll, spec, woken.stored, woken.is_resume, woken.now_ms, &ctx).await
    }

    /// A poll's state rides from one wake to the next, and most polls
    /// change nothing worth writing.
    fn wakes_from_body(&self) -> bool {
        true
    }

    /// An item that found no room stays after the cursor, so a poll made
    /// as soon as there is room offers it again.
    fn wakes_when_room_is_made(&self) -> bool {
        true
    }

    /// A poll has no address either: what somebody wants to see is
    /// what it is reading and how often, plus whether its last polls
    /// went through.
    fn live(&self, ctx: &LiveCtx<'_>) -> LiveFeed {
        let sig = ctx.sig;
        let poll = match super::config_for_display::<PollEndpoint>(sig, "Polling") {
            Ok(poll) => poll,
            Err(feed) => return feed,
        };
        let mut items: Vec<LiveItem> =
            super::configured_url_item("Polling", &poll.url).into_iter().collect();
        items.push(LiveItem::text("Every", format!("{}s", poll.interval_secs)));
        // The status is read off the row (`sig.kind_state`), since each
        // poll may have run on another copy of the listener.
        match sig.kind_state.as_ref().map(PollState::read) {
            Some(Ok(state)) => {
                items.push(LiveItem::text("State", state.status_line()));
                match &state.answer {
                    Some(LastAnswer::Kept(text)) => items.push(LiveItem::text("Last answer", text.clone())),
                    Some(LastAnswer::TooLarge(bytes)) => items.push(LiveItem::text(
                        "Last answer",
                        format!("{bytes} bytes, more than the {ANSWER_KEPT_BYTES} bytes a wait keeps of it"),
                    )),
                    None => {}
                }
            }
            Some(Err(e)) => items.push(LiveItem::text("State", format!("{e:#}"))),
            None => {}
        }
        LiveFeed::new(items)
    }

    /// What the wait kept of its last poll's answer.
    fn last_answer(&self, sig: &RegisteredSignal) -> Option<LastAnswer> {
        PollState::read(sig.kind_state.as_ref()?).ok()?.answer
    }

    fn render(&self, _token: &str, _sig: &RegisteredSignal) -> Result<Option<Value>> {
        Ok(None)
    }
}

/// The feed a poll reads, as [`KindHandler::source`] says it.
fn feed_of(poll: &PollEndpoint, access: &Option<weft_core::primitive::AccessRef>) -> Value {
    serde_json::json!({
        "url": poll.url,
        "method": poll.method,
        "body": poll.body,
        "format": poll.format,
        "delta": poll.delta,
        "connection": access.as_ref().map(|access| &access.id),
    })
}

/// The first multiple of `interval_secs` (from the epoch) strictly after
/// `now_ms`.
fn next_grid_point(now_ms: i64, interval_secs: u64) -> i64 {
    let step = (interval_secs.max(1) as i64).saturating_mul(1000);
    (now_ms.div_euclid(step) + 1).saturating_mul(step)
}

/// A poll's durable state, all of it on the signal row: each wake may
/// land on a different copy of the listener, so nothing about the poll
/// lives in a process between wakes.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PollState {
    /// The delta cursor (what was already delivered). PRIMED iff present:
    /// a priming poll that pinned nothing (an empty first page) leaves it
    /// absent, and a primed cursor never falls back to the prime value,
    /// which on a queue-draining feed means "discard everything queued".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delta: Option<Value>,
    /// Polls in a row that failed, as the wakes carry it; the row has the
    /// count as of the last change worth writing (`worth_writing`).
    #[serde(default, skip_serializing_if = "is_zero")]
    consecutive_failures: u32,
    /// Why the last of them failed. Absent once a poll went through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_failure: Option<String>,
    /// A run's wait only: the moment its first poll is pinned at (when
    /// the wait was asked for). Gone once a poll ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_poll_at_ms: Option<i64>,
    /// A run's wait only: an answer passed the filter and was handed to
    /// the run, so there is nothing left to poll for.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    resumed: bool,
    /// A run's wait only: the raw body its last successful poll read,
    /// kept through the failures after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    answer: Option<LastAnswer>,
}

/// The most of a wait's last answer kept on its row, in bytes: a status
/// answer is small, and one that embeds its results would ride every
/// wake and every write of the row.
const ANSWER_KEPT_BYTES: usize = 64 * 1024;

/// What a wait keeps of the body its last poll read: the body itself, or
/// its size past [`ANSWER_KEPT_BYTES`].
fn last_answer_of(body: &str) -> LastAnswer {
    match body.len() <= ANSWER_KEPT_BYTES {
        true => LastAnswer::Kept(body.to_string()),
        false => LastAnswer::TooLarge(body.len() as u64),
    }
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

impl PollState {
    /// The state on the row, with the items it says were taken
    /// ([`Taken`]) checked too, so a state that reads here reads
    /// everywhere.
    fn read(state: &Value) -> Result<Self> {
        let read: Self = serde_json::from_value(state.clone()).map_err(|e| anyhow::anyhow!("malformed poll_endpoint state {state}: {e}"))?;
        Taken::read(read.delta.as_ref())?;
        Ok(read)
    }

    fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("a poll state always serializes")
    }

    /// What the node's display says about the polls, from the row, which
    /// is written as they start failing, as the streak reaches
    /// [`POLL_FAILURE_ESCALATION`], and as they work again.
    fn status_line(&self) -> String {
        match (&self.last_failure, self.consecutive_failures) {
            (Some(why), n) if n >= POLL_FAILURE_ESCALATION => format!("{why} (failed {n} or more in a row)"),
            (Some(why), n) if n > 0 => format!("{why} (failing)"),
            _ if self.resumed => "answered".to_string(),
            _ => "polling".to_string(),
        }
    }
}

/// Whether going from `before` to `next` is worth writing to the row: the
/// cursor or the wait moved, a wait's answer changed, or the polls went
/// from working to failing, to the streak worth an error
/// ([`POLL_FAILURE_ESCALATION`]), or back. A failure more in a streak is
/// not: the running count rides with the wakes.
fn worth_writing(before: &PollState, next: &PollState) -> bool {
    let at = |s: &PollState| (s.consecutive_failures > 0, s.consecutive_failures >= POLL_FAILURE_ESCALATION);
    fn moved(s: &PollState) -> (&Option<Value>, Option<i64>, bool, &Option<LastAnswer>) {
        (&s.delta, s.first_poll_at_ms, s.resumed, &s.answer)
    }
    moved(before) != moved(next) || at(before) != at(next)
}

/// What [`store`] did.
enum Stored {
    /// Written: the version the poll stands at.
    At(i64),
    /// Another wake moved it first; its write stands, and the next poll
    /// is set from the row (`super::set_next_after_losing`).
    Lost,
    /// The write could not be made (logged), so whether the row moved is
    /// unknown: the next poll reads the row instead of carrying the
    /// state, and starts from whatever the row says (the older state,
    /// which re-offers items rather than lose them, when the write never
    /// landed).
    Unknown,
}

/// Move the poll's state from `seq` to `next`, as a claim: of two copies
/// that polled at the same state, one write lands and the other's is
/// dropped (they read the same feed, so either answer stands), and only
/// the one that landed goes on.
async fn store(ctx: &SpawnCtx, seq: i64, next: &PollState) -> Stored {
    match ctx.fire.claim_kind_state(next.to_value(), seq).await {
        Ok(true) => Stored::At(seq + 1),
        Ok(false) => {
            tracing::debug!(target: "weft_listener::poll_endpoint", token = %ctx.fire.token(), "another copy moved this poll's state first; its write and its next poll stand");
            Stored::Lost
        }
        Err(e) => {
            warn!(target: "weft_listener::poll_endpoint", token = %ctx.fire.token(), error = %format!("{e:#}"), "poll state write failed; the next poll reads the row");
            Stored::Unknown
        }
    }
}

/// One poll: fetch, fire what is new, persist the advanced cursor.
/// For a run's wait (`is_resume`), a fire that went out is the answer:
/// the state records it and no further poll is set. A filtered answer
/// (the job is not done yet) keeps polling.
/// Answers the state the signal now stands at. A failed poll fires
/// nothing and moves no cursor; it counts the streak on the row, where
/// the node's display reads it, and a streak that keeps growing
/// escalates to an error so a misconfigured trigger is never
/// indistinguishable from a quiet feed.
async fn poll_once(
    poll: &PollEndpoint,
    spec: &SignalSpec,
    stored: RowState,
    is_resume: bool,
    now_ms: i64,
    ctx: &SpawnCtx,
) -> Result<Option<Woke>> {
    let RowState { state: kind_state, seq } = stored;
    let access = &spec.access;
    let url = poll.url.as_str();
    // A trigger's cursor that cannot be read never stops it: the poll
    // primes again from what the feed holds now, firing nothing older, and
    // says what it may have missed. A run's wait has no place to start
    // over from: its state not reading ends it.
    let (before, lost) = match PollState::read(&kind_state) {
        Ok(before) => (before, false),
        Err(e) if is_resume => return Err(super::for_good(e)),
        Err(e) => {
            ctx.fire.may_have_missed(&super::lost_place("its feed", &e)).await;
            (PollState::default(), true)
        }
    };
    if before.resumed {
        // A wake that was already set when the answer went out.
        return Ok(Some(Woke { state: kind_state, seq: Some(seq) }));
    }
    let state = before.delta.clone();
    let token = ctx.fire.token();
    let failed = |what: &str, detail: String| {
        let streak = before.consecutive_failures + 1;
        if streak >= POLL_FAILURE_ESCALATION {
            tracing::error!(
                target: "weft_listener::poll_endpoint",
                %token, %url, consecutive_failures = streak, error = %detail,
                "{what}; this trigger has not produced a successful poll in {streak} attempts, \
                 check its endpoint and recipe",
            );
        } else {
            warn!(target: "weft_listener::poll_endpoint", %token, %url, error = %detail, "{what}; will retry next poll");
        }
        PollState {
            delta: before.delta.clone(),
            consecutive_failures: streak,
            last_failure: Some(format!("{what}: {detail}")),
            answer: before.answer.clone(),
            ..PollState::default()
        }
    };
    let next = 'poll: {
        // Signed-in polls keep the connection's credential between polls
        // (`crate::reach`) and fetch it again when the endpoint refuses
        // it. No connection = a plain client.
        // A connection the broker says is gone or needs a reconnect stays
        // so: the poll gives up until it is registered again. Any other
        // failure to resolve it is a failed poll, counted like the
        // endpoint's own.
        let client = match crate::listener_access::client_for(access, &spec.written_hosts, url, ctx).await {
            Ok((c, _)) => c,
            Err(e) if crate::listener_access::answered_for_good(&e) => return Err(super::for_good(e)),
            Err(e) => break 'poll failed("connection resolve failed", format!("{e:#}")),
        };
        let poll_url = match poll_url(url, poll.delta.as_ref(), state.as_ref()) {
            Ok(u) => u,
            // A primed-but-unreadable cursor must NEVER fall back to the
            // prime value: on a queue-draining feed the prime means
            // "discard everything".
            Err(e) => break 'poll failed("cursor unusable", format!("{e:#}")),
        };
        let body = match fetch(&client, poll, &poll_url, None, access, ctx).await {
            Ok(body) => body,
            Err((what, detail)) => break 'poll failed(what, detail),
        };
        let Some(delta) = &poll.delta else {
            // Plain mode: every poll fires the whole response. It has no
            // replay cursor; the delivery outcome is already logged by
            // the fire path. A run's wait is answered by the first fire
            // that went out; one that did not keeps it polling.
            let kept = is_resume.then(|| last_answer_of(&body));
            let answer = super::event_source::coerce_text_payload(&body);
            let carried = weft_core::signal::poll_endpoint::carried(&answer, &poll.carry);
            let outcome = ctx.fire.fire_judged(&answer, carried, "poll_endpoint").await;
            if outcome == crate::event_context::FireOutcome::UnknownSignal {
                return Ok(gone(ctx));
            }
            let resumed = is_resume && outcome == crate::event_context::FireOutcome::Fired;
            break 'poll PollState { resumed, answer: kept, ..PollState::default() };
        };

        // Delta mode: fire once per NEW item, then persist the advanced
        // cursor. The declared format decides how the body becomes the
        // item-bearing JSON.
        let parsed: Value = match poll.format {
            weft_core::signal::PollFormat::Json => match serde_json::from_str(&body) {
                Ok(v) => v,
                Err(e) => break 'poll failed("delta poll needs a JSON response", e.to_string()),
            },
            weft_core::signal::PollFormat::Feed => match feed_items(&body) {
                Ok(v) => v,
                Err(e) => break 'poll failed("delta poll needs an RSS/Atom feed", e),
            },
        };
        let mut items = match page_items(delta, &parsed) {
            Ok(items) => items.clone(),
            Err(e) => break 'poll failed("delta poll skipped", e.to_string()),
        };
        // A paged feed: the next pages, while the last one read holds only
        // new items. The priming poll reads the first page alone: it pins
        // the newest items, and activation means "from now on".
        if let (Some(paging), Some(seen)) = (&delta.paging, state.as_ref()) {
            let mut page = parsed;
            let mut last = items.clone();
            let mut pages = 1;
            loop {
                match reaches_seen(delta, &last, seen) {
                    Ok(true) => break,
                    Ok(false) => {}
                    Err(e) => break 'poll failed("delta poll skipped", e.to_string()),
                }
                let Some(cursor) = next_cursor(&page, &paging.next) else { break };
                if pages == weft_core::access::client::MAX_PAGES {
                    break 'poll failed(
                        "paged poll ran past its page limit",
                        format!(
                            "more than {} pages of new items since the last poll, and none fired: poll more \
                             often (`interval_secs`) or ask for bigger pages, so a poll catches up within the limit",
                            weft_core::access::client::MAX_PAGES
                        ),
                    );
                }
                let body = match fetch(&client, poll, &poll_url, Some((&paging.sent_in, cursor.as_str())), access, ctx).await {
                    Ok(body) => body,
                    Err((what, detail)) => break 'poll failed(what, detail),
                };
                page = match serde_json::from_str(&body) {
                    Ok(v) => v,
                    Err(e) => break 'poll failed("delta poll needs a JSON response", e.to_string()),
                };
                last = match page_items(delta, &page) {
                    Ok(items) => items.clone(),
                    Err(e) => break 'poll failed("delta poll skipped", e.to_string()),
                };
                items.extend(last.iter().cloned());
                pages += 1;
            }
        }
        let (fires, idle_state) = match delta_advance(delta, &items, state.as_ref(), now_ms) {
            Ok(x) => x,
            Err(e) => break 'poll failed("delta poll skipped", e.to_string()),
        };
        // The first successful poll PRIMES the cursor silently
        // (activation means "from now on"); `delta_advance` returns no
        // fires for it by construction. Each fire carries the state that
        // acknowledges EXACTLY it, and the cursor advances to the last
        // item that actually delivered: a dropped enqueue stops the
        // batch, so its item (and everything after it) is re-offered next
        // poll, as is one that found no room in its trigger's queue.
        // Items taken before the one that stopped it are not offered
        // again, even when they share its cursor value ([`Taken`]). An
        // item offered again all the same (this listener died between its
        // fire and the write of the cursor, or two copies polled at the
        // same cursor) fires under the same name ([`Names`]), so the run
        // it started is recognized.
        let advanced = if fires.is_empty() {
            idle_state.or(state.clone())
        } else {
            let feed = weft_core::project::hash::sha256_hex(feed_of(poll, access).to_string().as_bytes());
            let mut advanced = state.clone();
            let mut names = Names::new(&feed, delta, state.as_ref());
            for (payload, state_after) in fires {
                let name = names.of(&payload, &state_after);
                match ctx.fire.fire_as(payload, "poll_endpoint", &name).await {
                    crate::event_context::FireOutcome::UnknownSignal => return Ok(gone(ctx)),
                    // Not delivered (a transient failure, or no room in
                    // the trigger's queue): hold the cursor so the next
                    // poll offers the item again.
                    crate::event_context::FireOutcome::EnqueueFailed
                    | crate::event_context::FireOutcome::NoRoom
                    | crate::event_context::FireOutcome::NotHeld => break,
                    crate::event_context::FireOutcome::Fired | crate::event_context::FireOutcome::Filtered => {
                        advanced = Some(state_after);
                    }
                }
            }
            advanced
        };
        PollState { delta: advanced, ..PollState::default() }
    };
    // After a cursor that could not be read, always: the row must hold a
    // state that reads, or every poll would say the same again.
    let seq = match lost || worth_writing(&before, &next) {
        true => match store(ctx, seq, &next).await {
            Stored::At(seq) => Some(seq),
            Stored::Lost => return Ok(None),
            Stored::Unknown => None,
        },
        false => Some(seq),
    };
    Ok(Some(Woke { state: next.to_value(), seq }))
}

/// One answer of the feed, as the registered recipe asks for it: a POST
/// feed (a query endpoint) sends its declared body, a GET feed the bare
/// URL. `page` is a paged feed's next page: its cursor, carried where the
/// feed takes it. A refused, failed or unreadable answer is the failure
/// to count, as what failed and why.
async fn fetch(
    client: &weft_core::reqwest_middleware::ClientWithMiddleware,
    poll: &PollEndpoint,
    poll_url: &str,
    page: Option<(&weft_core::signal::PageCursorIn, &str)>,
    access: &Option<weft_core::primitive::AccessRef>,
    ctx: &SpawnCtx,
) -> Result<String, (&'static str, String)> {
    let body = match (&poll.body, page) {
        (body, Some((weft_core::signal::PageCursorIn::Body(field), cursor))) => {
            let mut body = match body {
                Some(Value::Object(fields)) => fields.clone(),
                // Validation refuses a body that is not an object beside a
                // body cursor; a row past that check fails the poll.
                Some(other) => return Err(("paged poll cannot carry its cursor", format!("the body is not a JSON object: {other}"))),
                None => serde_json::Map::new(),
            };
            body.insert(field.clone(), Value::String(cursor.to_string()));
            Some(Value::Object(body))
        }
        (body, _) => body.clone(),
    };
    let mut request = match poll.method {
        weft_core::signal::PollMethod::Get => client.get(poll_url),
        weft_core::signal::PollMethod::Post => {
            let req = client.post(poll_url);
            match &body {
                Some(b) => req.json(b),
                None => req,
            }
        }
    };
    if let Some((weft_core::signal::PageCursorIn::Query(name), cursor)) = page {
        request = request.query(&[(name.as_str(), cursor)]);
    }
    let resp = match request.send().await {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => {
            let status = r.status();
            if access.is_some() && crate::listener_access::is_refusal(r).await {
                crate::listener_access::refused(ctx);
            }
            return Err(("non-success poll", status.to_string()));
        }
        Err(e) => return Err(("poll request failed", weft_core::access::client::send_error(e))),
    };
    resp.text().await.map_err(|e| ("poll body read failed", e.to_string()))
}

/// The next page's cursor in a paged feed's answer, at `path`: absent,
/// not a string, or empty means the answer was the last page.
fn next_cursor(answer: &Value, path: &str) -> Option<String> {
    weft_core::access::spec::lookup_path(answer, path)
        .and_then(Value::as_str)
        .filter(|cursor| !cursor.is_empty())
        .map(str::to_string)
}

/// Whether a page of a paged feed holds an item the stored delta state
/// `seen` already knows: one whose cursor field is at or below the
/// stored high-water mark (mode `max`), or whose id is remembered (mode
/// `set`). Paging stops there. An item without the field is the same
/// recipe error `delta_advance` names.
fn reaches_seen(delta: &weft_core::signal::PollDelta, page: &[Value], seen: &Value) -> anyhow::Result<bool> {
    let Some(field) = &delta.cursor_field else {
        anyhow::bail!("a paged delta needs a cursor_field to tell an item already seen");
    };
    let key = |item: &Value| {
        weft_core::access::spec::lookup_path(item, field)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("an item carries nothing at cursor_field '{field}'"))
    };
    match delta.mode {
        weft_core::signal::DeltaMode::Max => {
            let Some(stored) = seen.get("cursor") else { return Ok(true) };
            for item in page {
                if cursor_cmp(&key(item)?, stored) != std::cmp::Ordering::Greater {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        weft_core::signal::DeltaMode::Set => {
            let remembered: Vec<String> = seen.get("seen").and_then(Value::as_array).into_iter().flatten().map(id_of).collect();
            for item in page {
                if remembered.contains(&id_of(&key(item)?)) {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }
}

/// An item's id as the set mode remembers it: a string as itself, any
/// other value as its JSON.
fn id_of(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// The broker knows the signal no more (it went, or no longer listens):
/// it polls no more, whatever wakes it carried.
fn gone(ctx: &SpawnCtx) -> Option<Woke> {
    tracing::info!(target: "weft_listener::poll_endpoint", token = %ctx.fire.token(), "the signal is gone; it polls no more");
    None
}

/// Consecutive failed polls before the per-poll warning escalates to
/// an error naming the streak.
const POLL_FAILURE_ESCALATION: u32 = 3;

/// An RSS/Atom body as the delta pipeline's item JSON:
/// `{ "items": [{ id, title, link, summary, published, author }] }`.
/// The id is the feed's own GUID; an entry without one gets a hash of its
/// link and title, and one without a link either gets a hash of what it
/// says, so the same entry has the same id at every poll. (The parser on
/// its own gives the last kind a random id, which would make it new each
/// time.)
fn feed_items(body: &str) -> Result<Value, String> {
    let feed = feed_rs::parser::Builder::new()
        .id_generator(|links, title, uri| match links {
            [] => String::new(),
            _ => feed_rs::parser::generate_id(links, title, uri),
        })
        .build()
        .parse(body.as_bytes())
        .map_err(|e| format!("feed does not parse: {e}"))?;
    let items: Vec<Value> = feed
        .entries
        .iter()
        .map(|e| {
            let link = e.links.first().map(|l| l.href.clone());
            let title = e.title.as_ref().map(|t| t.content.clone());
            // In UTC, whatever zone the feed wrote it in.
            let published = e
                .published
                .as_ref()
                .or(e.updated.as_ref())
                .and_then(|at| chrono::DateTime::from_timestamp_micros(at.timestamp().as_microsecond()));
            let id = match e.id.as_str() {
                "" => {
                    let summary = e.summary.as_ref().map(|s| &s.content);
                    let written = e.published.as_ref().map(|at| at.timestamp().as_microsecond());
                    let says = serde_json::json!([title, summary, written]).to_string();
                    weft_core::project::hash::sha256_hex(says.as_bytes())
                }
                given => given.to_string(),
            };
            serde_json::json!({
                "id": id,
                "title": title,
                "link": link,
                "summary": e.summary.as_ref().map(|s| s.content.clone()),
                "published": published.map(|at| at.to_rfc3339()),
                "author": e.authors.first().map(|a| a.name.clone()),
            })
        })
        .collect();
    Ok(serde_json::json!({ "items": items }))
}

/// The URL one poll tick actually requests: the configured URL, plus
/// the acknowledged-cursor parameter when the spec declares one and a
/// numeric cursor is stored. The priming poll (no stored state at
/// all) sends the declared `prime` value instead when one is set (a
/// queue-draining feed's "give me only the newest" idiom); bare URL
/// otherwise. A PRIMED state whose cursor does not read as a number
/// is an error, never a re-prime: on a queue-draining feed the prime
/// value means "discard everything queued".
fn poll_url(
    url: &str,
    delta: Option<&weft_core::signal::PollDelta>,
    state: Option<&Value>,
) -> anyhow::Result<String> {
    let Some(cp) = delta.and_then(|d| d.cursor_param.as_ref()) else {
        return Ok(url.to_string());
    };
    let value = match state {
        None => match cp.prime {
            Some(prime) => prime,
            None => return Ok(url.to_string()),
        },
        Some(s) => {
            let cursor = s.get("cursor").and_then(|c| match c {
                Value::Number(n) => n.as_i64(),
                Value::String(s) => s.parse().ok(),
                _ => None,
            });
            match cursor {
                Some(cursor) => cursor.saturating_add(cp.offset),
                None => anyhow::bail!(
                    "the stored cursor ({}) is not a number, but the '{}' \
                     cursor parameter needs one; the feed's cursor field \
                     answered a non-numeric value",
                    s.get("cursor").unwrap_or(&Value::Null),
                    cp.name,
                ),
            }
        }
    };
    let sep = if url.contains('?') { '&' } else { '?' };
    Ok(format!("{url}{sep}{}={value}", cp.name))
}

/// What one poll advanced by: the new items as `(cursor, item)` pairs in
/// ascending cursor order, and the state to store for the next poll.
type DeltaAdvance = (Vec<(Value, Value)>, Option<Value>);

/// The item array of one answer of a delta feed, at `delta.items` (the
/// answer itself when empty).
fn page_items<'a>(delta: &weft_core::signal::PollDelta, response: &'a Value) -> anyhow::Result<&'a Vec<Value>> {
    let items = if delta.items.is_empty() {
        response
    } else {
        weft_core::access::spec::lookup_path(response, &delta.items)
            .ok_or_else(|| anyhow::anyhow!("the response carries nothing at '{}'", delta.items))?
    };
    items.as_array().ok_or_else(|| anyhow::anyhow!("'{}' is not an array in the response", delta.items))
}

/// The pure delta step over the items one poll read (every page of a
/// paged feed, in the order read). Returns the NEW items past `state` as
/// `(payload, state_after)` pairs, each `state_after` being the durable
/// state that acknowledges exactly that item and everything before it
/// (so the caller can persist a PREFIX when a fire fails mid-batch),
/// plus the idle state to persist when nothing fires (priming, a
/// shrunken positional array); an idle of `None` means NOTHING to
/// persist (a cursor-mode priming poll that saw an empty page stays
/// unprimed). `state` `None` = unprimed: no fires, prime to the
/// current end. Each payload is wrapped as
/// `{ "item": <the item> }`; POSITIONAL mode adds `"index"` (the
/// item's 0-based array position), which is a stable row address there
/// because the array only grows (a spreadsheet row number). Field and
/// set modes carry NO index: their arrays may reorder between polls,
/// so a page position is meaningless, and a stable payload is what
/// lets a retried enqueue of the same item collapse onto the in-flight
/// task instead of delivering it twice.
///
/// Positional mode (no cursor_field): the array only grows; new =
/// items beyond the stored `count`. A SHRUNKEN array re-baselines to
/// the shorter length without firing (rows were deleted; the items
/// that later reappear at those positions are genuinely new).
///
/// Field mode: new = items whose field orders strictly above the
/// stored `cursor` (numeric compare when both sides parse as numbers,
/// else lexicographic), OFFERED IN ASCENDING cursor order so the
/// prefix-acknowledge rule holds. An item missing the field is an
/// error naming it (the recipe is wrong; the caller skips the poll
/// loudly rather than silently dropping items).
fn delta_advance(
    delta: &weft_core::signal::PollDelta,
    items: &[Value],
    state: Option<&Value>,
    now_ms: i64,
) -> anyhow::Result<DeltaAdvance> {
    match &delta.cursor_field {
        None => {
            let seen = state.and_then(|s| s.get("count")).and_then(Value::as_u64);
            // A count starts over at `now_ms` (priming, a shrunken
            // array): the rows counted from there are other rows than the
            // ones that stood at those positions before, and `since` is
            // what tells their events apart ([`Names`]).
            let Some(seen) = seen.filter(|seen| *seen as usize <= items.len()) else {
                return Ok((Vec::new(), Some(serde_json::json!({ "count": items.len(), "since": now_ms }))));
            };
            let since = state.and_then(|s| s.get("since")).cloned();
            let counted = |count: usize| match &since {
                Some(since) => serde_json::json!({ "count": count, "since": since }),
                // A count kept from before `since` existed.
                None => serde_json::json!({ "count": count }),
            };
            let fires = items
                .iter()
                .enumerate()
                .skip(seen as usize)
                .map(|(i, item)| (serde_json::json!({ "item": item, "index": i }), counted(i + 1)))
                .collect();
            Ok((fires, Some(counted(items.len()))))
        }
        Some(field) => {
            let mut keyed = Vec::with_capacity(items.len());
            for item in items {
                let key = weft_core::access::spec::lookup_path(item, field)
                    .ok_or_else(|| {
                        anyhow::anyhow!("an item carries nothing at cursor_field '{field}'")
                    })?
                    .clone();
                // An acknowledged-cursor feed does arithmetic on the
                // cursor (`stored + offset` on the next poll's URL), so
                // a non-numeric key must be refused HERE, before it is
                // ever stored, not discovered at URL-build time.
                if delta.cursor_param.is_some()
                    && !matches!(&key, Value::Number(_))
                    && !matches!(&key, Value::String(s) if s.parse::<i64>().is_ok())
                {
                    anyhow::bail!(
                        "cursor_field '{field}' answered a non-numeric value ({key}), \
                         but the acknowledged-cursor parameter needs a number"
                    );
                }
                keyed.push((key, item.clone()));
            }
            if delta.mode == weft_core::signal::DeltaMode::Set {
                let (fires, idle) = set_advance(keyed, state);
                return Ok((fires, Some(idle)));
            }
            let stored = state.and_then(|s| s.get("cursor")).cloned();
            let Some(stored) = stored else {
                // Priming: pin the cursor at the current max. An EMPTY
                // first page persists NOTHING (stay unprimed): there
                // is no cursor to pin, and a persisted cursor-less
                // state would read as primed-but-unreadable forever.
                let max = keyed.iter().map(|(k, _)| k.clone()).max_by(cursor_cmp);
                let idle = max.map(|m| serde_json::json!({ "cursor": m }));
                return Ok((Vec::new(), idle));
            };
            // New items ascending by cursor, so acknowledging a prefix
            // of the fires never skips an unfired item's key.
            let mut fresh: Vec<(usize, (Value, Value))> = keyed
                .into_iter()
                .enumerate()
                .filter(|(_, (k, _))| cursor_cmp(k, &stored) == std::cmp::Ordering::Greater)
                .collect();
            fresh.sort_by(|(_, (a, _)), (_, (b, _))| cursor_cmp(a, b));
            // Items sharing a cursor value: the cursor moves onto that
            // value only with the last of them (moved there by the first,
            // it would pass over the others if one failed to fire). Until
            // then the state keeps which of them were taken (`taken`), so
            // a poll offers again only the ones that were not.
            let before = Taken::read(state)?;
            if let Some(mut left) = before.clone() {
                fresh.retain(|(_, (k, item))| !left.took(k, item));
            }
            let equal = |a: &Value, b: &Value| cursor_cmp(a, b) == std::cmp::Ordering::Equal;
            let mut fires = Vec::with_capacity(fresh.len());
            // Where the cursor stands behind the value being offered, and
            // which items of that value are taken once this one is.
            let mut cursor = stored.clone();
            let mut group: Option<Taken> = None;
            for (i, (_, (k, item))) in fresh.iter().enumerate() {
                let last_of_its_value = !fresh.get(i + 1).is_some_and(|(_, (next, _))| equal(next, k));
                let after = match last_of_its_value {
                    true => {
                        cursor = k.clone();
                        group = None;
                        serde_json::json!({ "cursor": k })
                    }
                    false => {
                        let mut taken = group
                            .take()
                            .or_else(|| before.clone().filter(|taken| equal(&taken.at, k)))
                            .unwrap_or_else(|| Taken::at(k.clone()));
                        taken.add(item);
                        let after = serde_json::json!({ "cursor": cursor, "taken": taken.to_value() });
                        group = Some(taken);
                        after
                    }
                };
                fires.push((serde_json::json!({ "item": item }), after));
            }
            Ok((fires, state.cloned()))
        }
    }
}

/// The items sharing the cursor value `at` that were taken while another
/// of them was not, so the cursor could not move onto that value: how
/// many of each, by the hash of the whole item (two of them may be word
/// for word the same). Kept in the state beside the cursor (`taken`); a
/// state without it reads as none taken.
#[derive(Debug, Clone, PartialEq)]
struct Taken {
    at: Value,
    same: std::collections::BTreeMap<String, u64>,
}

impl Taken {
    fn at(at: Value) -> Self {
        Self { at, same: Default::default() }
    }

    fn read(state: Option<&Value>) -> anyhow::Result<Option<Self>> {
        let Some(taken) = state.and_then(|s| s.get("taken")) else { return Ok(None) };
        let unreadable = || anyhow::anyhow!("the poll's state keeps which items it took in a shape this weft cannot read: {taken}");
        let at = taken.get("at").cloned().ok_or_else(unreadable)?;
        let same = serde_json::from_value(taken.get("same").cloned().unwrap_or(Value::Null)).map_err(|_| unreadable())?;
        Ok(Some(Self { at, same }))
    }

    fn to_value(&self) -> Value {
        serde_json::json!({ "at": self.at, "same": self.same })
    }

    fn hash(item: &Value) -> String {
        weft_core::project::hash::sha256_hex(item.to_string().as_bytes())
    }

    /// How many items the same as `item` were taken at cursor value `key`.
    fn count(&self, key: &Value, item: &Value) -> u64 {
        match cursor_cmp(key, &self.at) {
            std::cmp::Ordering::Equal => self.same.get(&Self::hash(item)).copied().unwrap_or(0),
            _ => 0,
        }
    }

    fn add(&mut self, item: &Value) {
        *self.same.entry(Self::hash(item)).or_insert(0) += 1;
    }

    /// Whether `item` at `key` is one of the taken ones, counting it off:
    /// of three the same with two taken, the third answers no.
    fn took(&mut self, key: &Value, item: &Value) -> bool {
        if cursor_cmp(key, &self.at) != std::cmp::Ordering::Equal {
            return false;
        }
        match self.same.get_mut(&Self::hash(item)) {
            Some(left) if *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        }
    }
}

/// Names the events of one poll's new items, in the order they are
/// offered: an item has the same name each time a poll offers it again,
/// so the run it starts is born once ([`FireContext::fire_as`]). `feed`
/// is the hash of the feed read ([`feed_of`]): the same token pointed at
/// another feed names other events.
///
/// - A row of a growing array is its position in the count it belongs to
///   (`since`).
/// - An item of a set (`DeltaMode::Set`) is its id and nothing else: an
///   id is one item, and what else the feed says of it may change from
///   one request to the next (a link signed afresh each time).
/// - An item above a cursor is its cursor value, a hash of the whole
///   item, and which one it is among the items of this poll that are the
///   same in both: two entries may share a value (written in the same
///   second) and even be word for word the same, and they are that many
///   events. The count goes on from the ones the state says were taken
///   ([`Taken`]), which a poll does not offer again: of two the same with
///   one taken, the one offered is the second.
struct Names<'a> {
    feed: &'a str,
    delta: &'a weft_core::signal::PollDelta,
    /// The items taken at the cursor value the state stands before.
    taken: Option<Taken>,
    /// How many items each cursor-mode name was given to, the taken ones
    /// and this poll's.
    same: std::collections::HashMap<String, u64>,
}

impl<'a> Names<'a> {
    /// `state` is the poll's state before its items are offered.
    fn new(feed: &'a str, delta: &'a weft_core::signal::PollDelta, state: Option<&Value>) -> Self {
        // A state `delta_advance` could not read never gets this far.
        let taken = Taken::read(state).ok().flatten();
        Self { feed, delta, taken, same: std::collections::HashMap::new() }
    }

    fn of(&mut self, payload: &Value, state_after: &Value) -> String {
        let (feed, item) = (self.feed, &payload["item"]);
        let Some(field) = &self.delta.cursor_field else {
            return format!("{feed}:row:{}:{}", state_after.get("since").unwrap_or(&Value::Null), payload["index"]);
        };
        let at = weft_core::access::spec::lookup_path(item, field);
        let key = at.map(id_of).unwrap_or_default();
        if self.delta.mode == weft_core::signal::DeltaMode::Set {
            return format!("{feed}:item:{key}");
        }
        let name = format!("{feed}:item:{key}:{}", Taken::hash(item));
        let already = match (&self.taken, at) {
            (Some(taken), Some(at)) => taken.count(at, item),
            _ => 0,
        };
        let nth = self.same.entry(name.clone()).or_insert(already);
        *nth += 1;
        format!("{name}:{}", *nth - 1)
    }
}

/// How many seen ids the set mode remembers. Far above any sane poll
/// page size; the cap only exists so the row's state cannot grow
/// without bound on a huge feed.
const SEEN_SET_CAP: usize = 1000;

/// The set-mode delta step: fire items whose id is not in the stored
/// seen list. The persisted memory keeps ids in RECENCY order: the
/// current page's acknowledged ids first (they are definitionally the
/// most recent), then the stored ids, truncated at the cap. That
/// ordering is load-bearing: an id still visible on every page must
/// never age out of the memory (a pinned message would re-fire each
/// time it cycled back in); only genuinely-gone ids may. Each fire's
/// `state_after` adds exactly the ids acknowledged so far, so a
/// mid-batch failure re-offers only the unfired ids next poll. When
/// nothing fires the stored state is returned VERBATIM: a feed that
/// merely reordered its page must not churn a durable write per tick.
/// Unprimed = prime silently, exactly like the other modes.
fn set_advance(
    keyed: Vec<(Value, Value)>,
    state: Option<&Value>,
) -> (Vec<(Value, Value)>, Value) {
    let stored: Option<Vec<String>> = state.and_then(|s| s.get("seen")).map(|seen| {
        seen.as_array()
            .into_iter()
            .flatten()
            .map(id_of)
            .collect()
    });
    let current_ids: Vec<String> = keyed.iter().map(|(k, _)| id_of(k)).collect();
    let Some(stored) = stored else {
        // Priming: remember the page in its own (recency) order.
        let mut seen: Vec<String> = Vec::with_capacity(current_ids.len());
        for id in current_ids {
            if !seen.contains(&id) {
                seen.push(id);
            }
        }
        seen.truncate(SEEN_SET_CAP);
        return (Vec::new(), serde_json::json!({ "seen": seen }));
    };

    // The seen-memory once the ids in `acknowledged` have fired: page
    // ids that are stored-or-acknowledged (page order), then stored
    // ids off the page, truncated.
    let seen_with = |acknowledged: &[String]| -> Value {
        let mut seen: Vec<String> = Vec::with_capacity(current_ids.len());
        for id in &current_ids {
            let known = stored.iter().any(|s| s == id) || acknowledged.iter().any(|a| a == id);
            if known && !seen.iter().any(|s| s == id) {
                seen.push(id.clone());
            }
        }
        for id in &stored {
            if !seen.iter().any(|s| s == id) {
                seen.push(id.clone());
            }
        }
        seen.truncate(SEEN_SET_CAP);
        serde_json::json!({ "seen": seen })
    };

    let mut fires = Vec::new();
    let mut acknowledged: Vec<String> = Vec::new();
    for (k, item) in keyed.iter() {
        let id = id_of(k);
        if stored.iter().any(|s| s == &id) || acknowledged.iter().any(|a| a == &id) {
            continue;
        }
        acknowledged.push(id);
        fires.push((serde_json::json!({ "item": item }), seen_with(&acknowledged)));
    }
    // Nothing new: keep the stored state verbatim (no write for pure
    // page reordering).
    let idle = state.cloned().unwrap_or_else(|| serde_json::json!({ "seen": stored }));
    (fires, idle)
}

/// Order two cursor values: numeric when both sides are (or parse as)
/// numbers, else by their string form. Total, so `max_by` is safe.
fn cursor_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    let num = |v: &Value| -> Option<f64> {
        match v {
            Value::Number(n) => n.as_f64(),
            Value::String(s) => s.parse().ok(),
            _ => None,
        }
    };
    match (num(a), num(b)) {
        (Some(x), Some(y)) => x.partial_cmp(&y).unwrap_or(std::cmp::Ordering::Equal),
        _ => {
            let s = |v: &Value| match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            s(a).cmp(&s(b))
        }
    }
}

inventory::submit!(&PollEndpointHandler as &dyn KindHandler);

/// What a registration again starts from (`KindHandler::carry`).
fn carried(prior: &Value) -> Value {
    let kept = PollState::read(prior).map(|prior| PollState { delta: prior.delta, ..PollState::default() }.to_value());
    super::carried_or_fresh(PollEndpoint::TAG, kept, PollState::default().to_value())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use weft_core::signal::PollDelta;

    /// A registration again works whatever the row keeps: a cursor that
    /// reads is carried, and a state or a `taken` that does not read is
    /// left behind for a fresh start.
    #[test]
    fn a_place_that_cannot_be_read_never_refuses_the_registration_again() {
        let fresh = PollState::default().to_value();
        let good = json!({ "delta": { "cursor": 7, "taken": { "at": 8, "same": { "abc": 1 } } }, "consecutive_failures": 3 });
        assert_eq!(carried(&good), json!({ "delta": { "cursor": 7, "taken": { "at": 8, "same": { "abc": 1 } } } }), "the cursor, without the failures");

        for unreadable in [json!("not a state"), json!({ "delta": { "cursor": 7, "taken": { "same": {} } } }), json!({ "delta": { "taken": { "at": 8, "same": [1] } } })] {
            PollState::read(&unreadable).expect_err("it does not read");
            assert_eq!(carried(&unreadable), fresh, "{unreadable}");
        }
    }

    /// The delta step over one answer of the feed.
    fn advance(d: &PollDelta, response: &Value, state: Option<&Value>) -> anyhow::Result<DeltaAdvance> {
        delta_advance(d, page_items(d, response)?, state, NOW_MS)
    }

    /// The moment the polls of these tests run at.
    const NOW_MS: i64 = 1_700_000_000_000;

    fn positional() -> PollDelta {
        PollDelta {
            items: "values".into(),
            cursor_field: None,
            mode: Default::default(),
            cursor_param: None,
            paging: None,
        }
    }

    fn by_field(f: &str) -> PollDelta {
        PollDelta {
            items: "items".into(),
            cursor_field: Some(f.into()),
            mode: Default::default(),
            cursor_param: None,
            paging: None,
        }
    }

    fn by_set(f: &str) -> PollDelta {
        PollDelta {
            items: "items".into(),
            cursor_field: Some(f.into()),
            mode: weft_core::signal::DeltaMode::Set,
            cursor_param: None,
            paging: None,
        }
    }

    /// First poll primes silently; growth fires exactly the tail,
    /// each fire acknowledging exactly its own prefix (so a mid-batch
    /// enqueue failure re-offers only the unfired tail); a shrunken
    /// array re-baselines without firing.
    #[test]
    fn positional_delta_fires_the_tail_only() {
        let d = positional();
        let (fires, s1) = advance(&d, &json!({ "values": [1, 2] }), None).unwrap();
        assert!(fires.is_empty());
        let s1 = s1.unwrap();
        assert_eq!(s1, json!({ "count": 2, "since": NOW_MS }));

        let (fires, s2) = delta_advance(&d, &[json!(1), json!(2), json!(3), json!(4)], Some(&s1), NOW_MS + 60_000).unwrap();
        assert_eq!(
            fires,
            vec![
                (json!({ "item": 3, "index": 2 }), json!({ "count": 3, "since": NOW_MS })),
                (json!({ "item": 4, "index": 3 }), json!({ "count": 4, "since": NOW_MS })),
            ]
        );
        let s2 = s2.unwrap();
        assert_eq!(s2, json!({ "count": 4, "since": NOW_MS }), "idle state = whole page acknowledged");

        let (fires, s3) = delta_advance(&d, &[json!(1)], Some(&s2), NOW_MS + 120_000).unwrap();
        assert!(fires.is_empty());
        assert_eq!(s3.unwrap(), json!({ "count": 1, "since": NOW_MS + 120_000 }), "a shrunken array counts from now");

        // A count kept from before `since` existed goes on as it is.
        let (fires, idle) = advance(&d, &json!({ "values": [1, 2, 3] }), Some(&json!({ "count": 2 }))).unwrap();
        assert_eq!(fires, vec![(json!({ "item": 3, "index": 2 }), json!({ "count": 3 }))]);
        assert_eq!(idle.unwrap(), json!({ "count": 3 }));
    }

    /// An item a poll offers again has the name it had the first time,
    /// whatever else the poll read; two items are two names, even when
    /// they share their cursor value; and a row that takes the position
    /// of a deleted one is another event.
    /// Of the items sharing a cursor value, a poll offers again only the
    /// ones not taken, each under the name it had; a state from before
    /// `taken` was kept reads as none taken.
    #[test]
    fn of_items_sharing_a_cursor_value_only_the_ones_not_taken_come_back() {
        let d = by_field("at");
        let page = json!({ "items": [ { "at": "2", "says": "a" }, { "at": "2", "says": "b" }, { "at": "2", "says": "b" } ] });
        let offered = |page: &Value, state: &Value| -> Vec<(Value, String, Value)> {
            let (fires, _) = delta_advance(&d, page_items(&d, page).unwrap(), Some(state), NOW_MS).unwrap();
            let mut names = Names::new("feed", &d, Some(state));
            fires.into_iter().map(|(payload, after)| (payload["item"]["says"].clone(), names.of(&payload, &after), after)).collect()
        };
        let first = offered(&page, &json!({ "cursor": "1" }));
        assert_eq!(first.len(), 3, "a state with no `taken` offers them all");

        // `a` and the first `b` were taken, the second `b` was not.
        let kept = first[1].2.clone();
        assert_eq!(kept["cursor"], json!("1"), "the cursor waits behind the value: {kept}");
        let again = offered(&page, &kept);
        assert_eq!(again.len(), 1, "{again:?}");
        assert_eq!((&again[0].0, &again[0].1), (&first[2].0, &first[2].1), "the one not taken, under the name it had");
        assert_eq!(again[0].2, json!({ "cursor": "2" }), "the last of them moves the cursor, and `taken` goes");

        // Nothing new to offer: the state stays whole.
        let only_a = json!({ "items": [ { "at": "2", "says": "a" } ] });
        let (fires, idle) = delta_advance(&d, page_items(&d, &only_a).unwrap(), Some(&kept), NOW_MS).unwrap();
        assert!(fires.is_empty());
        assert_eq!(idle, Some(kept.clone()));

        let unreadable = json!({ "cursor": "1", "taken": { "at": "2", "same": "x" } });
        assert!(delta_advance(&d, page_items(&d, &page).unwrap(), Some(&unreadable), NOW_MS).is_err());
    }

    #[test]
    fn an_item_offered_again_keeps_its_name() {
        let names = |d: &PollDelta, page: &Value, state: &Value, now_ms: i64| -> Vec<String> {
            let (fires, _) = delta_advance(d, page_items(d, page).unwrap(), Some(state), now_ms).unwrap();
            let mut names = Names::new("feed", d, Some(state));
            fires.iter().map(|(payload, after)| names.of(payload, after)).collect()
        };

        let d = by_field("at");
        let state = json!({ "cursor": "1" });
        let first = json!({ "items": [ { "at": "2", "says": "a" }, { "at": "2", "says": "b" } ] });
        let again = json!({ "items": [ { "at": "3", "says": "c" }, { "at": "2", "says": "b" }, { "at": "2", "says": "a" } ] });
        let (first, again) = (names(&d, &first, &state, NOW_MS), names(&d, &again, &state, NOW_MS + 60_000));
        assert_eq!(first.len(), 2);
        assert_ne!(first[0], first[1], "two items sharing a cursor value are two events");
        assert_eq!(again.len(), 3);
        for name in &first {
            assert!(again.contains(name), "{name} changed between two polls: {again:?}");
        }

        let d = by_set("id");
        let state = json!({ "seen": ["m1"] });
        let first = json!({ "items": [ { "id": "m2" }, { "id": "m1" } ] });
        let again = json!({ "items": [ { "id": "m3" }, { "id": "m2" }, { "id": "m1" } ] });
        let (first, again) = (names(&d, &first, &state, NOW_MS), names(&d, &again, &state, NOW_MS + 60_000));
        assert_eq!(first.len(), 1);
        assert_eq!(again.len(), 2);
        assert!(again.contains(&first[0]), "{first:?} changed between two polls: {again:?}");
        // What the feed says of an item beside its id may change at each
        // request (a link signed afresh): it is the same event.
        let signed = |link: &str| json!({ "items": [ { "id": "m2", "file": link }, { "id": "m1" } ] });
        assert_eq!(names(&d, &signed("https://files.test/a?sig=1"), &state, NOW_MS), names(&d, &signed("https://files.test/a?sig=2"), &state, NOW_MS));

        // Two entries that are word for word the same, under one cursor
        // value, are two events, named alike each time the poll offers
        // them; neither moves the cursor until both went, so one that
        // failed to fire is offered again and not passed over.
        let d = by_field("at");
        let state = json!({ "cursor": "1" });
        let twins = json!({ "items": [ { "at": "2", "says": "a" }, { "at": "2", "says": "a" }, { "at": "3", "says": "a" } ] });
        let twice = names(&d, &twins, &state, NOW_MS);
        assert_eq!(twice.len(), 3);
        assert_ne!(twice[0], twice[1], "two identical entries are two events");
        assert_eq!(twice, names(&d, &twins, &state, NOW_MS + 60_000), "and keep their names at the next poll");
        let (fires, _) = delta_advance(&d, page_items(&d, &twins).unwrap(), Some(&state), NOW_MS).unwrap();
        let cursors: Vec<&Value> = fires.iter().map(|(_, after)| &after["cursor"]).collect();
        assert_eq!(cursors, [&json!("1"), &json!("2"), &json!("3")], "the first twin leaves the cursor behind them both");

        let d = positional();
        let grown = json!({ "values": [1, 2, 3] });
        let counted = json!({ "count": 2, "since": NOW_MS });
        assert_eq!(names(&d, &grown, &counted, NOW_MS + 1), names(&d, &grown, &counted, NOW_MS + 60_000));
        // The array shrank to two rows and grew back: row 2 is a new row.
        let recounted = json!({ "count": 2, "since": NOW_MS + 120_000 });
        assert_ne!(names(&d, &grown, &counted, NOW_MS), names(&d, &grown, &recounted, NOW_MS));

        // The same item read from another feed is another event.
        let (fires, _) = delta_advance(&d, &[json!(1), json!(2), json!(3)], Some(&counted), NOW_MS).unwrap();
        assert_ne!(Names::new("a", &d, None).of(&fires[0].0, &fires[0].1), Names::new("b", &d, None).of(&fires[0].0, &fires[0].1));
    }

    /// Field mode: strictly-above the stored cursor fires; the cursor
    /// is the max seen; numeric strings compare numerically ("9" <
    /// "10"); a missing field is a loud error.
    #[test]
    fn field_delta_fires_above_the_cursor() {
        let d = by_field("id");
        let two = json!({ "items": [ { "id": "9" }, { "id": "10" } ] });
        let (fires, s1) = advance(&d, &two, None).unwrap();
        assert!(fires.is_empty());
        let s1 = s1.unwrap();
        assert_eq!(s1, json!({ "cursor": "10" }));

        // A priming poll over an EMPTY page persists NOTHING: there is
        // no cursor to pin, and staying unprimed means the next
        // non-empty page primes for real.
        let (fires, empty_prime) = advance(&d, &json!({ "items": [] }), None).unwrap();
        assert!(fires.is_empty());
        assert_eq!(empty_prime, None, "empty priming page stays unprimed");

        let three = json!({ "items": [ { "id": "10" }, { "id": "11" }, { "id": "9" } ] });
        let (fires, s2) = advance(&d, &three, Some(&s1)).unwrap();
        assert_eq!(
            fires,
            vec![(json!({ "item": { "id": "11" } }), json!({ "cursor": "11" }))]
        );
        assert_eq!(
            s2.unwrap(),
            json!({ "cursor": "10" }),
            "idle state keeps the stored cursor"
        );
        let s2 = fires_final_state(&d, &three, &s1);

        // An empty poll keeps the cursor.
        let (fires, s3) = advance(&d, &json!({ "items": [] }), Some(&s2)).unwrap();
        assert!(fires.is_empty());
        let s3 = s3.unwrap();
        assert_eq!(s3, json!({ "cursor": "11" }));

        let err = advance(&d, &json!({ "items": [ { "other": 1 } ] }), Some(&s3))
            .unwrap_err()
            .to_string();
        assert!(err.contains("cursor_field"), "{err}");
    }

    /// The state after firing every item of a page (what the loop
    /// persists when the whole batch enqueues).
    fn fires_final_state(d: &PollDelta, page: &serde_json::Value, state: &serde_json::Value) -> serde_json::Value {
        let (fires, idle) = advance(d, page, Some(state)).unwrap();
        fires.into_iter().last().map(|(_, s)| s).or(idle).expect("a primed poll persists")
    }

    /// Multiple new items are offered ASCENDING by cursor, each
    /// acknowledging its own prefix: a failure after the first fire
    /// persists the first item's cursor, never a later one's.
    #[test]
    fn field_delta_acknowledges_ascending_prefixes() {
        let d = by_field("id");
        let stored = json!({ "cursor": 5 });
        let page = json!({ "items": [ { "id": 8 }, { "id": 6 }, { "id": 7 } ] });
        let (fires, _) = advance(&d, &page, Some(&stored)).unwrap();
        let states: Vec<_> = fires.iter().map(|(_, s)| s.clone()).collect();
        assert_eq!(
            states,
            vec![json!({ "cursor": 6 }), json!({ "cursor": 7 }), json!({ "cursor": 8 })],
            "ascending order, per-item acknowledge"
        );
    }

    /// Set mode: unseen ids fire regardless of order (a newest-first
    /// mailbox listing); seen ids never re-fire; priming is silent.
    #[test]
    fn set_delta_fires_unseen_ids_only() {
        let d = by_set("id");
        let first = json!({ "items": [ { "id": "b" }, { "id": "a" } ] });
        let (fires, s1) = advance(&d, &first, None).unwrap();
        assert!(fires.is_empty());
        let s1 = s1.unwrap();
        assert_eq!(s1, json!({ "seen": ["b", "a"] }));

        // A NEW id lands at the top (newest-first feed); the old ones
        // are still on the page and must not re-fire.
        let second = json!({ "items": [ { "id": "c" }, { "id": "b" }, { "id": "a" } ] });
        let (fires, idle) = advance(&d, &second, Some(&s1)).unwrap();
        assert_eq!(fires.len(), 1);
        assert_eq!(fires[0].0, json!({ "item": { "id": "c" } }));
        assert_eq!(fires[0].1, json!({ "seen": ["c", "b", "a"] }));
        assert_eq!(idle.unwrap(), s1, "idle keeps the stored state verbatim");
        let s2 = fires[0].1.clone();

        // An id dropping off the page stays remembered: it must not
        // re-fire if it reappears within the memory window. And a
        // page that merely reordered writes NOTHING (idle == stored).
        let third = json!({ "items": [ { "id": "a" }, { "id": "c" } ] });
        let (fires, idle) = advance(&d, &third, Some(&s2)).unwrap();
        assert!(fires.is_empty());
        assert_eq!(idle.unwrap(), s2, "pure reordering never churns a durable write");
    }

    /// The seen memory is RECENCY-ordered: acknowledged page ids
    /// first, then the stored ids, so the cap always evicts
    /// genuinely-gone ids and a persistently-visible item can never
    /// age out and re-fire.
    #[test]
    fn set_memory_keeps_visible_ids_ahead_of_the_cap() {
        let d = by_set("id");
        let stored = json!({ "seen": ["old1", "pinned", "old2"] });
        let page = json!({ "items": [ { "id": "pinned" }, { "id": "new" } ] });
        let (fires, _) = advance(&d, &page, Some(&stored)).unwrap();
        assert_eq!(fires.len(), 1);
        assert_eq!(fires[0].0, json!({ "item": { "id": "new" } }));
        // Visible ids lead; off-page ids trail in their stored order.
        assert_eq!(fires[0].1, json!({ "seen": ["pinned", "new", "old1", "old2"] }));
    }

    /// The acknowledged-cursor parameter rides the URL only once a
    /// cursor exists, added to the configured offset; priming and
    /// param-less specs poll the bare URL.
    #[test]
    fn poll_url_appends_the_cursor_param() {
        let delta: weft_core::signal::PollDelta = serde_json::from_value(json!({
            "items": "result",
            "cursor_field": "update_id",
            "cursor_param": { "name": "offset", "offset": 1 }
        }))
        .unwrap();
        let url = "https://api.example/getUpdates?limit=100";
        assert_eq!(poll_url(url, Some(&delta), None).unwrap(), url, "priming poll is bare");

        // A declared prime value rides the UNPRIMED poll (Telegram's
        // offset=-1 drain idiom); the cursor takes over once stored.
        let priming: weft_core::signal::PollDelta = serde_json::from_value(json!({
            "items": "result",
            "cursor_field": "update_id",
            "cursor_param": { "name": "offset", "offset": 1, "prime": -1 }
        }))
        .unwrap();
        assert_eq!(
            poll_url(url, Some(&priming), None).unwrap(),
            "https://api.example/getUpdates?limit=100&offset=-1"
        );
        assert_eq!(
            poll_url(url, Some(&priming), Some(&json!({ "cursor": 41 }))).unwrap(),
            "https://api.example/getUpdates?limit=100&offset=42"
        );
        assert_eq!(
            poll_url(url, Some(&delta), Some(&json!({ "cursor": 41 }))).unwrap(),
            "https://api.example/getUpdates?limit=100&offset=42"
        );
        assert_eq!(
            poll_url("https://api.example/u", Some(&delta), Some(&json!({ "cursor": "7" })))
                .unwrap(),
            "https://api.example/u?offset=8",
            "string cursors parse; bare URLs get '?'"
        );
        assert_eq!(poll_url(url, None, Some(&json!({ "cursor": 41 }))).unwrap(), url);

        // A PRIMED state whose cursor is not numeric errors instead of
        // silently re-priming (on a draining feed the prime value
        // means "discard everything queued").
        assert!(poll_url(url, Some(&priming), Some(&json!({ "cursor": "abc" }))).is_err());
        assert!(poll_url(url, Some(&priming), Some(&json!({}))).is_err());

        // An extreme cursor saturates instead of wrapping negative (a
        // wrapped value would read as a drain instruction).
        assert_eq!(
            poll_url("https://x/u", Some(&delta), Some(&json!({ "cursor": i64::MAX }))).unwrap(),
            format!("https://x/u?offset={}", i64::MAX),
        );
    }


    /// A paged answer's next cursor is a non-empty string at its path;
    /// anything else is the last page.
    #[test]
    fn the_next_cursor_ends_on_anything_but_a_string() {
        assert_eq!(next_cursor(&json!({ "meta": { "next": "abc" } }), "meta.next").as_deref(), Some("abc"));
        for last in [json!({}), json!({ "meta": { "next": "" } }), json!({ "meta": { "next": null } }), json!({ "meta": { "next": 3 } })] {
            assert_eq!(next_cursor(&last, "meta.next"), None, "{last}");
        }
    }

    /// Paging stops at a page holding an item at or below the stored mark
    /// (max) or one remembered (set); a page of only new items reads on,
    /// and an item without the cursor field is the recipe's error.
    #[test]
    fn paging_stops_at_a_page_holding_a_seen_item() {
        let max = by_field("id");
        let mark = json!({ "cursor": 10 });
        assert!(!reaches_seen(&max, &[json!({ "id": 12 }), json!({ "id": 11 })], &mark).unwrap());
        assert!(reaches_seen(&max, &[json!({ "id": 11 }), json!({ "id": 10 })], &mark).unwrap());
        assert!(reaches_seen(&max, &[json!({ "id": 9 })], &mark).unwrap());
        let set = by_set("id");
        let seen = json!({ "seen": ["a", "b"] });
        assert!(!reaches_seen(&set, &[json!({ "id": "d" }), json!({ "id": "c" })], &seen).unwrap());
        assert!(reaches_seen(&set, &[json!({ "id": "c" }), json!({ "id": "b" })], &seen).unwrap());
        assert!(reaches_seen(&set, &[json!({ "other": 1 })], &seen).unwrap_err().to_string().contains("cursor_field"));
    }

    /// The items path itself failing is loud, not a silent no-fire.
    #[test]
    fn missing_items_path_is_an_error() {
        let err = advance(&positional(), &json!({ "rows": [] }), None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("values"), "{err}");
    }

    /// An RSS body parses into the delta pipeline's item JSON, ids
    /// falling back to the link when the feed mints no GUID; garbage
    /// is a loud parse error.
    #[test]
    fn feed_bodies_become_item_json() {
        let rss = r#"<?xml version="1.0"?>
            <rss version="2.0"><channel><title>Blog</title>
              <item><title>Post one</title><link>https://b.example/1</link>
                <guid>tag:1</guid><description>first</description>
                <pubDate>Tue, 10 Jun 2025 09:30:00 +0200</pubDate></item>
              <item><title>Post two</title><link>https://b.example/2</link></item>
            </channel></rss>"#;
        let parsed = feed_items(rss).unwrap();
        let items = parsed["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["id"], json!("tag:1"));
        assert_eq!(items[0]["title"], json!("Post one"));
        assert_eq!(items[0]["summary"], json!("first"));
        assert_eq!(items[0]["published"], json!("2025-06-10T07:30:00+00:00"), "in UTC, whatever zone the feed names");
        assert_eq!(items[1]["published"], json!(null));
        let synthesized = items[1]["id"].as_str().unwrap();
        assert!(
            !synthesized.is_empty() && synthesized != "tag:1",
            "a guid-less entry gets a synthesized stable id: {synthesized}"
        );
        assert_eq!(
            feed_items(rss).unwrap()["items"][1]["id"].as_str().unwrap(),
            synthesized,
            "the synthesized id is stable across polls"
        );
        assert!(feed_items("not a feed").is_err());
    }

    /// An entry with neither a GUID nor a link keeps one id from poll to
    /// poll, so it fires once, and two such entries keep apart.
    #[test]
    fn a_feed_entry_without_guid_or_link_keeps_its_id() {
        let rss = r#"<?xml version="1.0"?>
            <rss version="2.0"><channel><title>Status</title>
              <item><title>Down</title><description>since 9:00</description></item>
              <item><title>Down</title><description>since 11:00</description></item>
            </channel></rss>"#;
        let ids = || {
            let items = feed_items(rss).unwrap();
            [items["items"][0]["id"].as_str().unwrap().to_string(), items["items"][1]["id"].as_str().unwrap().to_string()]
        };
        let first = ids();
        assert_eq!(first, ids());
        assert_ne!(first[0], first[1]);
    }

    /// Everyone asking within one interval names the same moment, so a
    /// registration and the rehydrate after it set one wake; the next
    /// point is always strictly ahead, so a late wake skips what it
    /// missed.
    #[test]
    fn the_poll_grid_names_one_moment_per_interval() {
        assert_eq!(next_grid_point(0, 30), 30_000);
        assert_eq!(next_grid_point(29_999, 30), 30_000);
        assert_eq!(next_grid_point(30_000, 30), 60_000, "a point already reached is behind");
        assert_eq!(next_grid_point(1_000, 30), next_grid_point(12_345, 30));
        assert_eq!(next_grid_point(95_000, 30), 120_000, "late by two points: skip to the next");
    }
}
