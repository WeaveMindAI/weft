//! Signal-related dispatcher routes. Every endpoint here either relays a
//! fire to the listener or reads/writes the durable signal table.

use std::sync::Arc;

use anyhow::Context;
use axum::{
    extract::{Path, RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    Json,
};
use serde_json::Value;
use weft_core::door_fire::Fired;
use weft_task_store::db::Client as _;

use crate::authenticator::{authorize_project, CallerTenant};
use crate::state::DispatcherState;

pub use weft_task_store::parked_fires::{park, ParkAppend, ParkRefusal};
pub use weft_task_wire::parked_fires::{park_backoff_secs, Waiting};

/// What became of an entry's event handed to the worker's door.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Landed {
    /// A run started, or had already.
    Done,
    /// Its trigger takes no work or is gone, so nothing brings the event
    /// back.
    Dropped { reason: String },
    /// It waits in its trigger's queue on `on`: the trigger is parked, its
    /// runs at once are all going, what it reads is not ready, or its
    /// worker was out of reach.
    Waits { reason: String, on: weft_core::door_fire::WaitsOn },
    /// A caller past the trigger's per-caller limit, and when to come back.
    Refused { reason: String, retry_after_secs: u64 },
    /// Not taken: it had to wait (`reason`) and its trigger's queue of
    /// waiting events is full. Whoever sent it is told to send it again.
    NoRoom { reason: String },
    /// Another hand-over of the same event is at its worker's door and has
    /// not ended: this one knows nothing of what becomes of the event, and
    /// the other may still fail to keep it. Whoever handed it over keeps
    /// it (a queue offers it again), and a sender is never told it was
    /// taken on this alone.
    BeingTaken,
}

/// Every trigger's events in `project_id` that stand in a queue whose
/// head waits on something no clock brings (`parked_fire.waits_for`: an
/// instance's value, infra, picks, or a hand-over that kept failing): how
/// many (the head, and the events held up behind it), and what the head
/// waits on (of the queue stopped last, for a trigger with several).
///
/// A wait is written by the hand-over of a head (`parked_fires::park`), so
/// an event that just went in shows here once the sweep has offered it to
/// its worker again, a moment later.
pub async fn waiting_fires(
    pool: &weft_task_store::db::Pool,
    project_id: uuid::Uuid,
) -> anyhow::Result<std::collections::BTreeMap<weft_core::activation::ActivationKey, weft_core::program::WaitingFires>> {
    let rows: Vec<(String, Option<String>, i64, String)> = pool
        .all(
            "SELECT s.activation_trigger, s.instance_id, \
                    sum((SELECT count(*) FROM parked_fire q WHERE q.token = p.token))::bigint, \
                    (array_agg(p.waits_for ORDER BY p.seq DESC))[1] \
             FROM parked_fire p JOIN signal s ON s.token = p.token \
             WHERE s.project_id = $1 AND s.activation_trigger IS NOT NULL AND p.waits_for IS NOT NULL \
               AND p.seq = (SELECT min(h.seq) FROM parked_fire h WHERE h.token = p.token) \
             GROUP BY s.activation_trigger, s.instance_id",
            &[&project_id],
        )
        .await?;
    rows.into_iter()
        .map(|(trigger, instance, fires, waits_for)| {
            let instance = instance
                .map(weft_core::instance::InstanceId::new)
                .transpose()
                .map_err(|e| anyhow::anyhow!("signal.instance_id for trigger {trigger}: {e}"))?;
            let key = weft_core::activation::ActivationKey::new(trigger, weft_core::instance::Owner::from_instance(instance));
            let waits = weft_task_wire::parked_fires::WaitsFor::parse(&waits_for)?;
            Ok((key, weft_core::program::WaitingFires { fires: fires as u32, on: waits.on, reason: waits.reason }))
        })
        .collect()
}

/// `POST /signal/{token}`. Dispatcher entry point for every
/// stateless signal fire (webhook, form submission, extension's
/// resume completion): routed by token through [`take_event`].
pub async fn fire_signal(
    State(state): State<DispatcherState>,
    caller: crate::api::CallerAddress,
    Path(token): Path<String>,
    body: Option<Json<Value>>,
) -> axum::response::Response {
    let payload = body.map(|Json(v)| v).unwrap_or(Value::Null);
    fire_signal_inner(&state, &token, &caller, payload).await
}

/// `POST /signal/{token}/skip`. A person declines what a waiting run
/// asked: the waiting node ends skipped, every output of it closed, and
/// what reads them skips in turn. Sibling firings of the same run
/// keep going. Only a waiting run's question can be skipped; an entry
/// has nothing to decline. The answer is weft's own
/// (`WaitAnswer::Skipped`), never a value the signal's kind processes,
/// so no kind can mistake it for an answer.
///
/// Auth: signal token alone (knowing it = permission to skip).
/// Same auth model as fire: a consumer that can answer the form
/// can also refuse to answer it.
pub async fn skip_signal(
    State(state): State<DispatcherState>,
    Path(token): Path<String>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let routing = match presented_signal_routing(&state, &token).await {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    if let Err(refused) = skippable(&routing) {
        return refused.into_response();
    }
    answer_run(&state, &token, &routing, weft_core::primitive::WaitAnswer::Skipped).await.into_response()
}

/// Whether the signal `routing` reads may be skipped at the public door:
/// only a question a waiting run asked, never an entry (it has nothing to
/// decline) nor a signal with no public surface.
fn skippable(routing: &FireGateInfo) -> Result<(), (StatusCode, &'static str)> {
    if routing.surface_kind == "internal" {
        return Err((StatusCode::NOT_FOUND, "internal signal kind has no public surface"));
    }
    if !routing.is_resume {
        return Err((StatusCode::CONFLICT, "only a question a waiting run asked can be skipped; this signal starts runs"));
    }
    Ok(())
}

async fn fire_signal_inner(
    state: &DispatcherState,
    token: &str,
    caller: &crate::api::CallerAddress,
    payload: Value,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let routing = match presented_signal_routing(state, token).await {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    fire_checked(state, token, &routing, payload, caller).await.into_response()
}

async fn fire_checked(
    state: &DispatcherState,
    token: &str,
    routing: &FireGateInfo,
    payload: Value,
    caller: &crate::api::CallerAddress,
) -> Result<StatusCode, GateRefusal> {
    // Internal-surface signals (Timer, SSE) have no public path;
    // they fire from inside the listener via the FireSignal broker
    // task. External callers that somehow guess the token still hit
    // our public handler; refuse loudly instead of silently
    // swallowing.
    if routing.surface_kind == "internal" {
        return Err((StatusCode::NOT_FOUND, "internal signal kind has no public surface".to_string()).into());
    }
    // The caller is counted against the entry's per-caller limit at the
    // worker's door.
    // A call names no event of its own: each one is a new event.
    take_event(state, token, routing, payload, Some(caller.key()), uuid::Uuid::new_v4()).await
}

/// Fire one registered signal through [`take_event`], looked up by
/// token, for an event weft itself brings with nobody to count as its
/// caller: a wait woken by hand (`crate::actions::run_admin`, `weft
/// wake`). It takes exactly the path every other event of the signal
/// does.
pub(crate) async fn fire_registered_signal(
    state: &DispatcherState,
    token: &str,
    payload: Value,
    fire_id: uuid::Uuid,
) -> Result<StatusCode, (StatusCode, String)> {
    let routing = lookup_signal_routing(state, token).await?;
    // No caller to count: only the entry's own limits apply (at the
    // worker's door), and an event past them waits in its trigger's queue
    // for room.
    take_event(state, token, &routing, payload, None, fire_id).await.map_err(Into::into)
}

/// [`fire_registered_signal`] for an event that has a name of its own
/// (`fire_id` is the same each time it is brought) and whose sender must
/// be answered by the moment `by`, whatever its worker does: a provider's
/// push, which the provider sends again when the answer is late.
///
/// - An event still in its trigger's queue from the last time it was
///   brought is not offered again: the queue has it. Read with the
///   signal's row, in the one statement.
/// - An entry's event is offered to its worker on a task of its own, so a
///   sender that hangs up stops nothing. Answered in time, it costs what
///   [`take_event`] costs.
/// - Not answered by `by`, the event goes in its trigger's queue, held by
///   this offer, and the sender is told it was taken: it is in the
///   database. The same offer then goes on as the hand-over of that held
///   event (`crate::parked_drain::offer_by`), so the worker's late answer
///   and the queued event are one hand-over, and one run in either mode.
///   Once the event left the queue that way, the offer hands over what
///   stood behind it (`crate::parked_drain::after_offer`).
/// - An event its worker says another hand-over is still bringing is told
///   taken only once it is seen kept, and not taken otherwise
///   ([`Landed::BeingTaken`]).
///
/// `by` bounds the wait for the worker alone. The gate read before it,
/// and an answer to a waiting run (one transaction, no worker called),
/// take the time they take.
pub(crate) async fn fire_named_signal_by(
    state: &DispatcherState,
    token: &str,
    payload: Value,
    fire_id: uuid::Uuid,
    by: tokio::time::Instant,
) -> Result<StatusCode, (StatusCode, String)> {
    let (row, queued) = named_gate(&state.pg_pool, token, fire_id)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the signal", e))?
        .ok_or((StatusCode::NOT_FOUND, "unknown signal token".to_string()))?;
    let routing = gate_info(&row).map_err(NotDone::from)?;
    if !matches!(EventRoad::of(&routing), EventRoad::Entry) {
        return take_event(state, token, &routing, payload, None, fire_id).await.map_err(Into::into);
    }
    if queued {
        tracing::info!(target: "weft_dispatcher::signal", %token, %fire_id, "an event brought again is still in its trigger's queue; it is not offered a second time");
        return Ok(StatusCode::OK);
    }
    let why = "its worker had not said what became of it when its sender had to be answered";
    let waiting = weft_task_wire::parked_fires::waiting(fire_id, payload.clone(), None, None, 0, weft_core::door_fire::WaitsOn::Room, why);
    let fire = entry_fire(token, payload, None, fire_id);
    let (told, said) = tokio::sync::oneshot::channel();
    let (state, token) = (state.clone(), token.to_string());
    tokio::spawn(async move {
        let handing = fire_entry(&state, &routing, fire);
        let offered = match crate::parked_drain::offer_by(&state.pg_pool, &token, waiting, handing, by, told).await {
            Ok(offered) => offered,
            Err(e) => {
                tracing::error!(target: "weft_dispatcher::signal", %token, %fire_id, error = %format!("{e:#}"), "an event queued while its worker was slow could not be settled; its hold runs out and the sweep hands it over again");
                return;
            }
        };
        let sources = crate::parked_drain::Sources::of(&state);
        let due = match crate::parked_drain::after_offer(&state.pg_pool, &state, &sources, &token, routing.asked_by, offered).await {
            Ok(due) => due,
            Err(e) => {
                tracing::error!(target: "weft_dispatcher::signal", %token, %fire_id, error = %format!("{e:#}"), "the events queued behind one whose worker was slow could not be handed over; the sweep's next look hands them over");
                return;
            }
        };
        if let Err(e) = crate::parked_drain::book(&state, due).await {
            tracing::error!(target: "weft_dispatcher::signal", %token, %fire_id, error = %format!("{e:#}"), "the look at a queued event's next turn could not be booked");
        }
    });
    let landed = said.await.map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "the offer of the event ended without saying what became of it".to_string()))?;
    sender_answer(landed).map_err(Into::into)
}

/// The gate read of signal `token` for an event that has a name
/// (`fire_id`), which also says whether that event is in a trigger's
/// queue already: one probe of the queue's unique key on the event's id,
/// in the statement every event's gate read makes. `None`: no such signal.
pub async fn named_gate(
    pool: &weft_task_store::db::Pool,
    token: &str,
    fire_id: uuid::Uuid,
) -> anyhow::Result<Option<(weft_task_store::db::Row, bool)>> {
    const QUEUED: &str = ", EXISTS (SELECT 1 FROM parked_fire p WHERE p.fire_id = $2) AS queued";
    let Some(row) = pool.opt::<weft_task_store::db::Row>(&gate_select(QUEUED, BY_TOKEN), &[&token, &fire_id]).await? else { return Ok(None) };
    let queued = row.try_get("queued")?;
    Ok(Some((row, queued)))
}

/// An entry's event as the install hands it to its worker's door.
pub(crate) fn entry_fire(token: &str, payload: Value, caller: Option<String>, fire_id: uuid::Uuid) -> weft_core::door_fire::DoorFire {
    weft_core::door_fire::DoorFire {
        token: token.to_string(),
        // The event's own id: the same when whoever brought it
        // brings it again, so the run it starts and its place in
        // the queue are found again (`weft_core::door_fire::fire_named`).
        fire_id,
        payload,
        caller,
        sender_instance: None,
        // A fire the install hands over is the trigger's: one a
        // holder picked up was held to its holder when it was kept
        // (`/v1/door/park_fire`), and none other names one.
        held_by: None,
        attempts: 0,
        released: false,
    }
}

/// What the sender of an entry's event is answered, by what became of it.
fn sender_answer(landed: anyhow::Result<Landed>) -> Result<StatusCode, GateRefusal> {
    match landed.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("hand the event to its worker: {e:#}")))? {
        Landed::Done | Landed::Dropped { .. } | Landed::Waits { .. } => Ok(StatusCode::OK),
        // Said as it is, so a sender that tries again (most
        // webhook senders do on a 503) keeps the event.
        Landed::NoRoom { reason } => Err(GateRefusal {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: format!(
                "the event was not taken: {reason}, and this trigger's queue of waiting events is full \
                 ({} at most); send it again later",
                weft_task_store::parked_fires::MAX_PARKED_ENTRY_FIRES
            ),
            retry_after_secs: None,
        }),
        Landed::Refused { reason, retry_after_secs } => Err(GateRefusal {
            status: StatusCode::TOO_MANY_REQUESTS,
            message: format!("too many calls: {reason}; try again in {retry_after_secs}s"),
            retry_after_secs: Some(retry_after_secs),
        }),
        // Nothing says the event is kept anywhere: the sender still has
        // it, and is told to bring it again.
        Landed::BeingTaken => Err(GateRefusal {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "the event was not taken: another delivery of it is still being handed to its worker, and it is not \
                      kept yet; send it again"
                .to_string(),
            retry_after_secs: None,
        }),
    }
}

/// Why a fire was not taken, as its sender is answered: the status and
/// the message, and when to try again for a caller past a limit.
#[derive(Debug)]
pub(crate) struct GateRefusal {
    pub status: StatusCode,
    pub message: String,
    pub retry_after_secs: Option<u64>,
}

impl From<(StatusCode, String)> for GateRefusal {
    fn from((status, message): (StatusCode, String)) -> Self {
        Self { status, message, retry_after_secs: None }
    }
}

impl From<GateRefusal> for (StatusCode, String) {
    fn from(refused: GateRefusal) -> Self {
        (refused.status, refused.message)
    }
}

impl axum::response::IntoResponse for GateRefusal {
    fn into_response(self) -> axum::response::Response {
        match self.retry_after_secs {
            Some(secs) => (self.status, [(axum::http::header::RETRY_AFTER, secs.to_string())], self.message).into_response(),
            None => (self.status, self.message).into_response(),
        }
    }
}

/// Where an event that reached a signal through the install goes, read
/// off the signal's own row ([`FireGateInfo`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EventRoad {
    /// It answers the run that waits on the signal.
    Answer,
    /// It starts a run of the signal's trigger, at its worker's door.
    Entry,
    /// The signal is an address callers reach live (`/connect/...`),
    /// where the worker answers them: no event starts a run of it.
    ServedLive,
}

impl EventRoad {
    /// The road of an event of the signal `routing` reads. A run's wait
    /// is answered whatever its surface; an entry with an address of its
    /// own (`surface_kind` `public_entry`) is served live.
    pub(crate) fn of(routing: &FireGateInfo) -> Self {
        match (routing.is_resume, routing.surface_kind.as_str()) {
            (true, _) => Self::Answer,
            (false, "public_entry") => Self::ServedLive,
            (false, _) => Self::Entry,
        }
    }
}

/// What a caller is told who sent an event to an address that is served
/// live, naming `at`, where to call it.
fn served_live(at: &str) -> (StatusCode, String) {
    (
        StatusCode::NOT_FOUND,
        format!("this address is a route, and a route is served at /connect: call it at {at}"),
    )
}

/// One chokepoint for every event that reaches a signal through the
/// install (a call at its doors, a provider's push, an answer to a waiting
/// run). What the event is comes from the signal's row, already read
/// ([`EventRoad`]): no kind is asked, and no kind is named here. An
/// entry's event goes to the worker's door ([`fire_entry`]), which applies
/// the trigger's standing and limits the way it does for a caller; an
/// answer to a waiting run goes to [`answer_run`], which applies the
/// standing here (an answer has no door). A signal removed since its row
/// was read is found gone by either: the door drops the event, and the
/// answer finds no wait.
pub(crate) async fn take_event(
    state: &DispatcherState,
    token: &str,
    routing: &FireGateInfo,
    payload: Value,
    caller: Option<String>,
    fire_id: uuid::Uuid,
) -> Result<StatusCode, GateRefusal> {
    match EventRoad::of(routing) {
        EventRoad::Answer => Ok(answer_run(state, token, routing, weft_core::primitive::WaitAnswer::Given { value: payload }).await?),
        EventRoad::ServedLive => Err(served_live("its /connect address").into()),
        EventRoad::Entry => sender_answer(fire_entry(state, routing, entry_fire(token, payload, caller, fire_id)).await),
    }
}

/// THE one way an answer reaches a waiting run (entrance 2), whatever
/// brought it (a call at `/signal/{token}`, an answer a listener picked up,
/// `weft wake`, a parked answer drained): `value` is already the kind's.
/// Its run's trigger decides, by the rule `weft_core::arrival` states:
///
/// - **Live**: it reaches its run now (`SignalStore::answer`).
/// - **Wait**: it waits in the wait's queue (one answer per wait), and the
///   parked-fire drain hands it over once the trigger is back.
/// - **Refused**: 410 Gone; the trigger takes no work any more.
pub(crate) async fn answer_run(
    state: &DispatcherState,
    token: &str,
    routing: &FireGateInfo,
    answer: weft_core::primitive::WaitAnswer,
) -> Result<StatusCode, NotDone> {
    use anyhow::Context as _;
    match routing.standing().arrival(crate::lease::now_unix()) {
        weft_core::arrival::Arrival::Live => {
            let answered = state.registrations.answer(token, &answer).await.context("answer")?;
            match answered {
                crate::store::Answered::Reached { consumed } => {
                    // The row is gone now, so the listener only learns of
                    // it from here.
                    state.listener.unregister_many(&consumed).await;
                    Ok(StatusCode::OK)
                }
                crate::store::Answered::RunEnded { consumed } => {
                    state.listener.unregister_many(&consumed).await;
                    Err(NotDone::refused(StatusCode::GONE, "the run this answers has ended"))
                }
                crate::store::Answered::Gone => {
                    Err(NotDone::refused(StatusCode::CONFLICT, "suspension already answered; duplicate submission ignored"))
                }
            }
        }
        // An answer for a waiting run whose trigger takes no work any more:
        // there is no run to hand it to now, or later.
        weft_core::arrival::Arrival::Refused => Err(NotDone::refused(StatusCode::GONE, "This no longer takes answers.")),
        weft_core::arrival::Arrival::Wait => {
            let waiting = weft_task_wire::parked_fires::waiting_answer(uuid::Uuid::new_v4(), answer);
            // The shared park names its refusal; never swallow one under a
            // 200.
            match park(&state.pg_pool, token, &waiting, None).await.context("park")? {
                ParkAppend::Parked => Ok(StatusCode::OK),
                ParkAppend::Refused(ParkRefusal::ResumeAlreadyAnswered) => {
                    Err(NotDone::refused(StatusCode::CONFLICT, "suspension already answered; duplicate submission ignored"))
                }
                ParkAppend::Refused(ParkRefusal::RowGone) => {
                    Err(NotDone::refused(StatusCode::CONFLICT, "suspension already answered; duplicate submission ignored"))
                }
                refused @ ParkAppend::Refused(ParkRefusal::QueueFull | ParkRefusal::AlreadyQueued | ParkRefusal::NotHeld) => {
                    Err(anyhow::anyhow!("park: an answer with a fresh id, in no holder's name, was refused: {refused:?}").into())
                }
            }
        }
    }
}

/// Why a signal was not read, or an answer not handed to its run.
#[derive(Debug)]
pub(crate) enum NotDone {
    /// The install's own answer about the signal: a status and its words.
    Refused(StatusCode, String),
    /// A call under it failed. The cause is kept whole, so whoever runs
    /// this for a task can tell a database that did not take the call
    /// (`weft_task_store::db::database_did_not_take`) from a real failure.
    Failed(anyhow::Error),
}

impl NotDone {
    fn refused(status: StatusCode, message: &str) -> Self {
        Self::Refused(status, message.to_string())
    }
}

impl From<anyhow::Error> for NotDone {
    fn from(e: anyhow::Error) -> Self {
        Self::Failed(e)
    }
}

impl From<NotDone> for (StatusCode, String) {
    fn from(not_done: NotDone) -> Self {
        match not_done {
            NotDone::Refused(status, message) => (status, message),
            NotDone::Failed(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")),
        }
    }
}

impl From<NotDone> for GateRefusal {
    fn from(not_done: NotDone) -> Self {
        <(StatusCode, String)>::from(not_done).into()
    }
}

impl axum::response::IntoResponse for NotDone {
    fn into_response(self) -> axum::response::Response {
        <(StatusCode, String)>::from(self).into_response()
    }
}

// `crate::lease::now_unix` is the canonical wall-clock reader.

/// Fire-time projection: just the three lifecycle fields the gate
/// actually reads (status + accepting + deadline) plus the project
/// id needed for tenant routing. `fires_visible_to_consumers` is
/// not on the fire path: it gates consumer enumeration in
/// `visible_signals`, never decides whether to park / refuse / pass.
pub struct FireGateInfo {
    pub project_id: uuid::Uuid,
    /// The signal's own owning tenant, frozen on the row at register time. The
    /// fire path stamps tasks/spawns with THIS, not a re-derivation through the
    /// tenant router, so the answer comes from the same source that authorized
    /// the register.
    pub tenant_id: String,
    /// The governing activation's status (`Active` when none governs it).
    pub status: crate::activation_store::ProjectStatus,
    pub accepting_fires: bool,
    pub fires_deadline_unix: Option<i64>,
    pub surface_kind: String,
    /// A resume token answers one waiting run; an entry starts new ones.
    pub is_resume: bool,
    /// The binary of the program its trigger is armed on (an entry's),
    /// read off the same row: where its events are handed.
    pub binary_hash: Option<String>,
    /// Who has its source asked again when its queue that had been full
    /// has room (`signal.holds`, `signal.wakes_for_room`); `None`: nobody.
    pub asked_by: Option<crate::parked_drain::AskedBy>,
}

impl FireGateInfo {
    /// How the governing activation stands, for the arrival rule.
    pub(crate) fn standing(&self) -> weft_core::arrival::Standing {
        weft_core::arrival::Standing {
            status: self.status,
            accepting_fires: self.accepting_fires,
            fires_deadline_unix: self.fires_deadline_unix,
        }
    }
}

/// The gate columns of a signal, read through the activation that
/// governs it (`signal.activation_trigger` + `signal.instance_id`, the one
/// join `SIGNAL_ACTIVATION_JOIN`). No governing activation reads as
/// live and accepting.
///
/// `more` is appended to the columns read (`""`: nothing more), for a
/// caller that reads something else of the event in the same statement;
/// `which` is the condition that picks the signal `s` ([`BY_TOKEN`]).
fn gate_select(more: &str, which: &str) -> String {
    format!(
        "SELECT s.token, s.project_id, s.tenant_id, s.surface_kind, \
                s.is_resume, s.binary_hash, s.holds, s.wakes_for_room, \
                COALESCE(a.status, 'active') AS status, \
                COALESCE(a.accepting_fires, TRUE) AS accepting_fires, \
                a.fires_deadline_unix{more} \
         FROM signal s {} \
         WHERE {which}",
        weft_broker_client::protocol::SIGNAL_ACTIVATION_JOIN,
    )
}

/// The one signal of token `$1`, for [`gate_select`].
const BY_TOKEN: &str = "s.token = $1";

/// An entry signal of a trigger, found by the trigger rather than by its
/// token ([`entry_of_trigger`]).
pub struct TriggerEntrySignal {
    pub token: String,
    /// Whose copy it is; `None` for the shared trigger's.
    pub instance: Option<weft_core::instance::InstanceId>,
    /// The program its trigger is armed on.
    pub definition_hash: Option<String>,
    pub routing: FireGateInfo,
}

/// The entry signal of `project`'s trigger `trigger` (spelled as its
/// activation is keyed): the copy of `instance` when it has one, else, with
/// `or_shared`, the shared one. `None`: it has neither registered.
pub async fn entry_of_trigger(
    pool: &weft_task_store::db::Pool,
    project: uuid::Uuid,
    trigger: &str,
    instance: Option<&weft_core::instance::InstanceId>,
    or_shared: bool,
) -> anyhow::Result<Option<TriggerEntrySignal>> {
    let row = pool
        .opt::<weft_task_store::db::Row>(
            &gate_select(
                ", s.instance_id, s.definition_hash",
                "s.project_id = $1 AND s.activation_trigger = $2 AND NOT s.is_resume \
                 AND (s.instance_id = $3 OR (s.instance_id IS NULL AND $4)) \
                 ORDER BY s.instance_id NULLS LAST LIMIT 1",
            ),
            &[&project, &trigger, &instance.map(|instance| instance.as_str()), &or_shared],
        )
        .await?;
    let Some(row) = row else { return Ok(None) };
    let instance: Option<String> = row.try_get("instance_id")?;
    Ok(Some(TriggerEntrySignal {
        token: row.try_get("token")?,
        instance: instance.map(weft_core::instance::InstanceId::new).transpose().map_err(anyhow::Error::msg)?,
        definition_hash: row.try_get("definition_hash")?,
        routing: gate_info(&row)?,
    }))
}

fn gate_info(row: &weft_task_store::db::Row) -> anyhow::Result<FireGateInfo> {
    fn get_err(e: impl std::error::Error + Send + Sync + 'static) -> anyhow::Error {
        anyhow::Error::new(e).context("row")
    }
    let status_str: String = row.try_get("status").map_err(get_err)?;
    Ok(FireGateInfo {
        project_id: row.try_get("project_id").map_err(get_err)?,
        tenant_id: row.try_get("tenant_id").map_err(get_err)?,
        status: crate::activation_store::ProjectStatus::parse(&status_str)
            .ok_or_else(|| anyhow::anyhow!("unknown activation status '{status_str}'"))?,
        accepting_fires: row.try_get("accepting_fires").map_err(get_err)?,
        fires_deadline_unix: row.try_get("fires_deadline_unix").map_err(get_err)?,
        surface_kind: row.try_get("surface_kind").map_err(get_err)?,
        is_resume: row.try_get("is_resume").map_err(get_err)?,
        binary_hash: row.try_get("binary_hash").map_err(get_err)?,
        asked_by: crate::parked_drain::AskedBy::of(
            row.try_get("holds").map_err(get_err)?,
            row.try_get("wakes_for_room").map_err(get_err)?,
        ),
    })
}

pub(crate) async fn lookup_signal_routing(
    state: &DispatcherState,
    token: &str,
) -> Result<FireGateInfo, NotDone> {
    lookup_routing(&state.pg_pool, token).await
}

/// [`lookup_signal_routing`], from the database alone.
pub(crate) async fn lookup_routing(pool: &weft_task_store::db::Pool, token: &str) -> Result<FireGateInfo, NotDone> {
    find_signal_routing(pool, token).await?.ok_or_else(|| NotDone::refused(StatusCode::NOT_FOUND, "unknown signal token"))
}

/// The routing of the signal `token` names, `None` when no signal has it.
async fn find_signal_routing(pool: &weft_task_store::db::Pool, token: &str) -> Result<Option<FireGateInfo>, NotDone> {
    use anyhow::Context as _;
    let row = pool.opt::<weft_task_store::db::Row>(&gate_select("", BY_TOKEN), &[&token]).await.context("signal lookup")?;
    Ok(row.map(|row| gate_info(&row)).transpose()?)
}

/// [`lookup_signal_routing`] for a token the CALLER presented, in the
/// address of a public door: one no signal has counts as a guess
/// (`crate::entry_limits::note_unknown_token`).
async fn presented_signal_routing(state: &DispatcherState, token: &str) -> Result<FireGateInfo, NotDone> {
    find_signal_routing(&state.pg_pool, token).await?.ok_or_else(|| {
        crate::entry_limits::note_unknown_token();
        NotDone::refused(StatusCode::NOT_FOUND, "unknown signal token")
    })
}


/// Hand an entry's event to the worker's door of the program its trigger
/// is armed on (`crate::worker_fire`). A worker that did not take it is
/// no loss: the fire waits in its trigger's queue, and the drain hands it
/// over again. What it waits on is the worker's answer read the way a
/// queued run's is (`weft_platform_traits::event_waits_on`): a worker
/// busy, stopping or still starting is waited on for room and counts no
/// failure; a no, or no answer, is a failed hand-over.
pub(crate) async fn fire_entry(state: &DispatcherState, routing: &FireGateInfo, fire: weft_core::door_fire::DoorFire) -> anyhow::Result<Landed> {
    let project_id = routing.project_id;
    let Some(binary_hash) = &routing.binary_hash else {
        let reason = "its trigger has no armed program; activate it again";
        tracing::warn!(target: "weft_dispatcher::signal", token = %fire.token, %project_id, "fire dropped: {reason}");
        // Counted where `weft status` reads the drops of the workers'
        // doors. The fire is dropped whatever becomes of the count: a
        // count that failed is said, never a reason to hand it over again.
        if let Err(e) =
            weft_task_store::worker_door::count_drop(&state.pg_pool, project_id, &fire.token, &state.replica, reason, crate::lease::now_unix()).await
        {
            tracing::error!(target: "weft_dispatcher::signal", token = %fire.token, %project_id, error = %format!("{e:#}"), "a dropped fire could not be counted");
        }
        return Ok(Landed::Dropped { reason: reason.into() });
    };
    let (reason, on) = match crate::worker_fire::fire(state, &routing.tenant_id, project_id, binary_hash, &fire).await {
        Ok(answer) => return answered(answer, &fire.token, project_id),
        Err(e) => (format!("its worker could not take it: {e:#}"), weft_platform_traits::event_waits_on(&e)),
    };
    let parked = weft_task_wire::parked_fires::waiting(fire.fire_id, fire.payload, fire.caller, fire.sender_instance, fire.attempts, on, &reason);
    match park(&state.pg_pool, &fire.token, &parked, None).await? {
        ParkAppend::Parked | ParkAppend::Refused(ParkRefusal::AlreadyQueued) => {
            tracing::warn!(target: "weft_dispatcher::signal", token = %fire.token, %project_id, "a fire waits in its trigger's queue: {reason}");
            Ok(Landed::Waits { reason, on })
        }
        ParkAppend::Refused(ParkRefusal::QueueFull) => {
            tracing::warn!(target: "weft_dispatcher::signal", token = %fire.token, %project_id, "an event is not taken: {reason}, and its trigger's queue is full");
            Ok(Landed::NoRoom { reason })
        }
        ParkAppend::Refused(refusal) => anyhow::bail!("{reason}, and it could not be queued ({refusal:?})"),
    }
}

/// What a worker's answer to a fire makes of it.
fn answered(answer: Fired, token: &impl std::fmt::Display, project_id: impl std::fmt::Display) -> anyhow::Result<Landed> {
    Ok(match answer {
        Fired::Started { .. } | Fired::AlreadyBorn => Landed::Done,
        // The install hands over no fire under a holder's name, so a worker
        // has nobody to refuse as no longer holding.
        Fired::NotHeld => anyhow::bail!("the worker answered that a fire's holder no longer holds the signal, for a fire handed over in no holder's name"),
        // The worker's door counted it with its reason (`weft status`).
        Fired::Dropped { reason } => {
            tracing::warn!(target: "weft_dispatcher::signal", %token, %project_id, "fire dropped: {reason}");
            Landed::Dropped { reason }
        }
        Fired::Refused { reason, retry_after_secs } => Landed::Refused { reason, retry_after_secs },
        // It had to wait and its queue is full: it is not taken.
        Fired::QueueFull { reason } => Landed::NoRoom { reason },
        // Another hand-over of this event is at the worker's door: a
        // queued event handed over twice, or a provider's push brought
        // again while the offer of its first delivery is still there
        // (a call's id is new each time). That hand-over may make a run
        // of it, queue it, or fail to keep it at all (its queue full, the
        // database away, its dispatcher gone), so this one says only
        // that, and whoever brought the event decides on what it can see
        // ([`Landed::BeingTaken`]).
        Fired::BeingTaken => Landed::BeingTaken,
        // The worker put it in the queue itself.
        Fired::Parked { reason, on } => Landed::Waits { reason, on },
    })
}

// ---------- Signal-deletion helpers ----------
//
// Two helpers, one ordering rule: "delete the durable row first,
// then best-effort unregister from the listener's in-RAM cache."
// The DB is canonical. A crash between the two steps leaves a
// stale listener registry entry that fails-loud (the dispatcher's
// fire-time lookup 404s when no row exists) instead of an orphan
// DB row that the listener would later re-register on rehydrate
// (which would resurrect a signal the caller just deleted).
//
// Every site that needs to delete signals goes through one of
// these helpers so the ordering invariant has a single home.

/// Delete a specific set of signals: DB rows first, then listener
/// unregister. Use when the caller already has the
/// `SignalRegistration` values in hand (lookup or filter). The DB
/// delete is one atomic SQL statement so a mid-loop failure can't
/// leave the system half-deleted.
pub(crate) async fn delete_signals(
    state: &DispatcherState,
    signals: &[crate::store::SignalRegistration],
) -> Result<(), (StatusCode, String)> {
    if signals.is_empty() {
        return Ok(());
    }
    let tokens: Vec<String> = signals.iter().map(|s| s.token.clone()).collect();
    let deleted = state
        .registrations
        .signal_remove_many(&tokens)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("signal_remove_many: {e}")))?;
    if !deleted.is_empty() {
        state.listener.unregister_many(&deleted).await;
    }
    Ok(())
}

/// Drop the entry signals `signals` for a token door. A signal an
/// activation governs goes the one way a trigger goes down
/// (`crate::take_down::take_down`), so its activation moves with it:
/// `weft status` shows the trigger off and `weft activate` turns it on
/// again. The door refuses from then on, what the trigger held is kept
/// for when it is back, and the runs going are left to finish. One no
/// activation governs has nothing to keep in step, and its row is deleted
/// ([`delete_signals`]). Every project is tried, whatever another one
/// answered, and a project that is gone took its triggers with it.
async fn drop_entries(state: &DispatcherState, signals: &[crate::store::SignalRegistration]) -> Dropped {
    const DROPPED: weft_core::take_down::TakeDown = weft_core::take_down::TakeDown {
        door: weft_core::take_down::Door::Refuse,
        door_for_minutes: None,
        held: weft_core::take_down::Held::Keep,
        running: weft_core::take_down::Running::Wait,
    };
    let (governed, ungoverned) = entries_by_project(signals);
    let mut tried = Vec::new();
    for (project, entries) in governed {
        let target = crate::take_down::TakeDownTarget::Activations(entries.keys);
        let taken =
            crate::take_down::take_down(state, project, &target, &DROPPED, crate::take_down::DownCause::Person, crate::take_down::TakeDownAsker::Outside)
                .await
                .map(|taken| match taken {
                    crate::take_down::TakenDown::Done(_) | crate::take_down::TakenDown::ProjectGone => (),
                    crate::take_down::TakenDown::ResyncGone => unreachable!("a token door's drop is no resync's"),
                });
        tried.push((project, entries.signals, taken));
    }
    let mut rows: std::collections::BTreeMap<uuid::Uuid, Vec<crate::store::SignalRegistration>> = Default::default();
    for signal in ungoverned {
        rows.entry(signal.project_id).or_default().push(signal);
    }
    for (project, signals) in rows {
        tried.push((project, signals.len(), delete_signals(state, &signals).await));
    }
    Dropped::of(tried)
}

/// One project a drop tried: how many of its signals, and how it went.
type TriedDrop = (uuid::Uuid, usize, Result<(), (StatusCode, String)>);

/// What a drop of entry signals came to: how many went, and each project
/// whose signals stayed, with why.
#[derive(Debug, Default, PartialEq)]
struct Dropped {
    dropped: usize,
    failures: Vec<(uuid::Uuid, (StatusCode, String))>,
}

impl Dropped {
    /// From each project tried: its signals, and how its drop went.
    fn of(tried: Vec<TriedDrop>) -> Self {
        let mut all = Dropped::default();
        for (project, signals, went) in tried {
            match went {
                Ok(()) => all.dropped += signals,
                Err(why) => all.failures.push((project, why)),
            }
        }
        all
    }

    /// For a door that dropped one signal: its failure, if it stayed.
    fn or_first_failure(self) -> Result<(), (StatusCode, String)> {
        self.failures.into_iter().next().map_or(Ok(()), |(_, why)| Err(why))
    }
}

/// The activations of one project a drop takes down, and how many
/// signals they govern.
#[derive(Debug, Default, PartialEq)]
struct GovernedEntries {
    keys: Vec<weft_core::activation::ActivationKey>,
    signals: usize,
}

/// The activations that govern `signals`, by project, and the signals no
/// activation governs.
fn entries_by_project(
    signals: &[crate::store::SignalRegistration],
) -> (std::collections::BTreeMap<uuid::Uuid, GovernedEntries>, Vec<crate::store::SignalRegistration>) {
    let mut governed: std::collections::BTreeMap<uuid::Uuid, GovernedEntries> = Default::default();
    let mut ungoverned = Vec::new();
    for signal in signals {
        match &signal.activation_trigger {
            Some(trigger) => {
                let owner = weft_core::instance::Owner::from_instance(signal.instance.clone());
                let key = weft_core::activation::ActivationKey::new(trigger.clone(), owner);
                let entries = governed.entry(signal.project_id).or_default();
                entries.signals += 1;
                if !entries.keys.contains(&key) {
                    entries.keys.push(key);
                }
            }
            None => ungoverned.push(signal.clone()),
        }
    }
    (governed, ungoverned)
}

/// The answer of a clear-all: the counts, and each project whose triggers
/// stayed up and each run whose cancel failed, with why. Any failure makes the whole answer a
/// failure (a conflict when every one is the caller's to fix, else the
/// install's), so no reader takes a partial clear for a full one; the
/// counts say what did go.
fn clear_all_answer(runs_cancelled: usize, dropped: usize, failures: Vec<(Stayed, (StatusCode, String))>) -> (StatusCode, Json<Value>) {
    let status = match &failures[..] {
        [] => StatusCode::OK,
        some if some.iter().all(|(_, (status, _))| status.is_client_error()) => StatusCode::CONFLICT,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let failures: Vec<Value> = failures
        .into_iter()
        .map(|(stayed, (_, error))| match stayed {
            Stayed::Project(project) => serde_json::json!({ "project": project, "error": error }),
            Stayed::Run(run) => serde_json::json!({ "run": run, "error": error }),
        })
        .collect();
    (status, Json(serde_json::json!({ "runIdsCancelled": runs_cancelled, "entrySignalsDropped": dropped, "failures": failures })))
}

/// What a clear-all could not clear.
enum Stayed {
    /// A project whose triggers stayed up, by name.
    Project(String),
    /// A run whose cancel failed.
    Run(weft_core::RunId),
}

/// `DELETE /signal/{token}`. Hard-cancel the underlying run
/// for a resume signal: every signal attached to the same run
/// goes down (so canceling one HumanQuery in a 5-parallel set
/// drops the other 4 too), the worker receives Cancel, and
/// each node still going gets `NodeCancelled` and the run ends
/// `RunCancelled` (cause user). The journal
/// preserves everything for log-review.
///
/// For an entry-trigger signal (is_resume=false, e.g. a webhook),
/// there's no run to cancel: its trigger is taken down
/// ([`drop_entries`]). Only a token made with that option does it
/// ([`crate::store::SignalToken::may_switch_triggers_off`]); any other is
/// refused (403, naming the option) and the trigger stays.
///
/// Auth: requires `Authorization: Bearer <signal_token>` AND the
/// token's scope must be ≥ project (no tags, project covered).
/// Tag-scoped tokens cannot cancel (403) because cancellation reaches
/// into sibling signals the token can't see; they can still skip via
/// POST /signal/{token}/skip. A signal the token does not reach is
/// answered like one that does not exist (404).
pub async fn cancel_signal(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Path(signal_token): Path<String>,
) -> Result<StatusCode, (StatusCode, String)> {
    let scoping_token = bearer_token(&headers)?;
    let scope = require_scoped_signal_token(&state, &scoping_token).await?;

    // A tag-scoped token cancels nothing, whatever it names: cancelling
    // reaches the run's other waits, which it cannot see. Said before the
    // row is looked at, so the answer tells nothing about the row.
    if !scope.row.allowed_tags.is_empty() {
        return Err((
            StatusCode::FORBIDDEN,
            "cancel requires a token whose scope is at least the whole project (no tag restrictions)".into(),
        ));
    }
    // One answer, a 404, for a signal that is not there and for one this
    // token does not reach (another tenant's, another project's, another
    // instance's): a caller holding one right token cannot use this door
    // to learn which signal tokens exist outside what it sees.
    // An unknown one is not counted as a guess
    // (`crate::entry_limits::note_unknown_token`): a wait that was just
    // answered, or whose run ended, has no row either, and nothing here
    // tells that right caller from a guesser.
    let unknown = || (StatusCode::NOT_FOUND, "unknown signal token".to_string());
    let row = state
        .registrations
        .signal_get(&signal_token)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the signal", e))?
        .ok_or_else(unknown)?;
    if !scope.reaches_to_cancel(&row) {
        return Err(unknown());
    }

    if let Some(run_id) = row.run_id {
        // The one cancel strips the run's wake signals and ends it, or asks
        // the worker driving it to (`cancel_run_id`).
        crate::api::run::cancel_run_id(&state, run_id, &weft_core::run::CancelCause::User)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("cancel: {e}")))?;
    } else {
        // Entry-trigger signal: no run to cancel, its trigger goes down.
        scope.row.may_switch_triggers_off().map_err(|why| (StatusCode::FORBIDDEN, why))?;
        drop_entries(&state, std::slice::from_ref(&row)).await.or_first_failure()?;
    }
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /signal-token/signals` (signal token in `Authorization: Bearer`).
/// `GET /signal-token/signals/{signal token}/files/{field}`: the link a
/// consumer fetches a form's stored file through, made at the moment it
/// asks. The consumer payload carries a stored file as its facts only
/// (`FormSchema::for_consumer`), so a form answered a month after it
/// parked still shows its image: the link is never stored, it is minted
/// on every read and lives an hour. A file that is gone answers 410 in
/// the consumer's own terms (the store's own message names the storage
/// key, which is exactly what this door keeps in); a store that cannot
/// be reached answers 502, because "your file is gone" is a claim a
/// timeout does not support.
///
/// Scoped exactly like the listing: the bearer is the api token, the
/// signal must be one that token sees (same tenant, allowed projects and
/// tags, project visibility), the field is one the signal's kind names a
/// file for (`Signal::stored_file`, asked through the kind inventory so
/// this door knows no kind). The file itself is the tenant's, which the
/// broker checks as it makes the link (any file of the tenant is the form's
/// to show: a file's scope says how long it lives, never who reads it).
/// A signal or field the token cannot see is 404, so a token learns
/// nothing about signals it cannot see; a key the store refuses (the
/// program put a file of another tenant on its form) is the install's
/// fault, a 500 saying so, which tells nothing about any file either.
pub async fn signal_file_for_token(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Path((signal_token, field)): Path<(String, String)>,
) -> Result<Json<SignalFileLink>, (StatusCode, String)> {
    let api_token = bearer_token(&headers)?;
    let scope = require_scoped_signal_token(&state, &api_token).await?;
    let not_found = || (StatusCode::NOT_FOUND, "no such signal file".to_string());
    let visible = scope
        .visible_signals(&state)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the signals this token sees", e))?;
    // The same row set the listing serves. A row is listed only when
    // its kind rendered a consumer payload (a form does; a socket or a
    // poll returns nothing to show), so a row with none is not a
    // consumer's to read files from either.
    let sig = visible
        .into_iter()
        .find(|s| s.token == signal_token && s.consumer_payload.is_some())
        .ok_or_else(not_found)?;
    let spec = sig.spec().map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("corrupt signal spec: {e:#}")))?;
    // A field that holds no file is a 404; a field whose file cannot be
    // read is the signal being broken, and says so.
    let file = weft_core::signal::stored_file(&spec, &field)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        .ok_or_else(not_found)?;
    // The store's own message names the storage key, and this door
    // exists so a consumer never sees one. Say what happened in the
    // consumer's terms and keep the store's text for the operator log.
    // The consumer holding this token (the browser extension showing a
    // form) reaches the install as the signal's project's callers do, so
    // the link goes the way the project's outside links go.
    let reader = weft_core::storage::LinkReader::Outside { project: sig.project_id.to_string() };
    let link = crate::storage::download_link(&state, &file.key, Some(SIGNAL_FILE_LINK_TTL_SECS), reader)
        .await
        .map_err(|e| {
            tracing::warn!(
                target: "weft_dispatcher::api::signal",
                key = %file.key,
                error = format!("{e:#}"),
                "a signal's file could not be linked"
            );
            // Only a store that says the file is gone means it is gone.
            // A timeout or a refused credential is the store being
            // unreachable, and telling the consumer their file is
            // permanently lost (and to re-run the workflow, which costs
            // real calls) would be a claim this never established.
            if e.downcast_ref::<crate::storage::StorageNotFound>().is_some() {
                (
                    StatusCode::GONE,
                    format!(
                        "the file behind '{field}' is no longer available: it expired or was \
                         deleted. Run the workflow again to make it afresh."
                    ),
                )
            } else if e.downcast_ref::<crate::storage::BrokerRejected>().is_some() {
                // The store refused the key itself (not one it reads, or
                // not this tenant's): asking again cannot help.
                (StatusCode::INTERNAL_SERVER_ERROR, format!("the file behind '{field}' cannot be linked: the signal names a file the store refuses"))
            } else {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("the file behind '{field}' could not be reached just now; try again"),
                )
            }
        })?;
    // The facts come from the signal's own value, not from the link:
    // they describe the file the form is showing, and the mime (which
    // the store's answer does not carry) has to come from there anyway,
    // so taking all four from one source keeps them consistent. Only
    // whether the link opens from the open internet is the link's own.
    Ok(Json(SignalFileLink {
        url: link.url,
        public: link.public,
        mime_type: file.mime_type,
        size_bytes: file.size_bytes,
        filename: file.filename,
    }))
}

/// What the files door answers: a link that lives an hour, whether the
/// open internet opens it (else only a device that reaches the install's
/// own address does), plus the facts a consumer needs to render the file
/// without fetching it.
// SYNC: SignalFileLink <-> extension-browser/src/lib/api.ts TaskFileLink, crates/weft-core/src/signal/form.rs consumer_file_value (the URL-backed arm publishes the same keys)
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalFileLink {
    pub url: String,
    pub public: bool,
    pub mime_type: String,
    pub size_bytes: u64,
    pub filename: String,
}

/// How long a link the files door hands out lives: the same hour a
/// node's own inputs get, long enough to look at, short enough that a
/// leaked link is soon worthless. A consumer asks again when it renders.
const SIGNAL_FILE_LINK_TTL_SECS: u64 = 3600;

/// Scoped enumeration. Filters by
/// the signal token's allowed_projects, allowed_tags AND
/// by project visibility (`fires_visible_to_consumers = TRUE`):
/// triggers on and triggers down with their door taking show up; one
/// whose door hides does not. One taken down with nothing kept has no
/// rows. The dispatcher never asks the
/// listener for the signal token: the SQL pre-filter is the only
/// scope check.
///
/// Returns the cached `consumer_payload` from each row. Computed
/// once at register time by the listener's `/prepare` and
/// stored on the row, so this endpoint is a pure SQL read with
/// no listener round-trip; park-mode projects can serve
/// `/signal-token/.../signals` even with the listener process reaped.
pub async fn list_signals_for_token(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, String)> {
    let signal_token = bearer_token(&headers)?;
    let scope = require_scoped_signal_token(&state, &signal_token).await?;
    let visible = scope
        .visible_signals(&state)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the signals this token sees", e))?;
    Ok(Json(Value::Array(consumer_listing(visible))))
}

/// What the signal-token listing hands a consumer for the signals it may
/// see, `visible`: each one's rendered payload, stamped with whether it
/// answers a waiting run. A signal with nothing rendered is left out.
pub fn consumer_listing(visible: Vec<crate::store::SignalRegistration>) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::with_capacity(visible.len());
    for sig in visible {
        if let Some(mut payload) = sig.consumer_payload {
            // Stamp `isResume` onto the enumerated payload so the consumer can
            // split the list into TRIGGERS (entry signals, always shown while
            // registered, fireable repeatedly to start a run) and RESUME tasks
            // (one-shot replies to a paused run). It's a signal-row
            // property, not part of the listener's render, so it is added here
            // where the row and its rendered payload meet.
            // SYNC: consumer payload keys <->
            //       extension-browser/src/lib/api.ts (PendingTask),
            //       crates/weft-listener/src/kinds/form.rs (FormHandler::render)
            if let Some(obj) = payload.as_object_mut() {
                obj.insert("isResume".into(), Value::Bool(sig.is_resume));
            }
            out.push(payload);
        }
    }
    out
}

/// `GET /signal-token/health` (Bearer-authenticated). Liveness + auth
/// probe, which also says whether the token may switch triggers off, so a
/// client offers only what its token can do.
// SYNC: the health answer <-> extension-browser/src/lib/api.ts tokenSwitchesTriggersOff
pub async fn signal_token_health(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, String)> {
    let signal_token = bearer_token(&headers)?;
    let scope = require_scoped_signal_token(&state, &signal_token).await?;
    Ok(Json(serde_json::json!({ "ok": true, "triggersOff": scope.row.triggers_off })))
}

/// `DELETE /signal-token/signals` (signal token in `Authorization: Bearer`).
/// Bulk clear-all: cancel
/// every run this token has visibility over. Distinct runs
/// cancel once each (cancel_run_id drops every sibling signal of
/// the same run), so a 5-parallel HumanQuery set under one
/// run costs one cancel call. The triggers it sees are switched off with
/// them only when the token was made with that option
/// ([`cleared_by`]); any other token leaves every trigger as it is and
/// answers `entrySignalsDropped: 0`.
///
/// Auth: token's scope must be ≥ project (kinds + tags empty).
/// Tag-scoped or kind-scoped tokens get 403: clear-all reaches
/// into sibling signals they can't see; same rationale as cancel.
///
/// Answers `{ runIdsCancelled, entrySignalsDropped, failures }`
/// ([`clear_all_answer`]): every run and every project is tried, and a
/// run whose cancel failed or a project whose triggers stayed up is named
/// in `failures` under a failure status.
pub async fn clear_all_signals(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<Value>), (StatusCode, String)> {
    let signal_token = bearer_token(&headers)?;
    let scope = require_scoped_signal_token(&state, &signal_token).await?;
    if scope.row.instance.is_some() {
        return Err((
            StatusCode::FORBIDDEN,
            "an instance token answers its instance's waits one by one; clearing everything is the author's".into(),
        ));
    }
    if !scope.row.allowed_tags.is_empty() {
        return Err((
            StatusCode::FORBIDDEN,
            "clear-all requires a token whose scope is at least the whole project (no tag restriction)".into(),
        ));
    }

    let visible = scope
        .visible_signals(&state)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the signals this token sees", e))?;

    let (run_ids, entry_signals) = cleared_by(&scope.row, visible);

    // One run whose cancel fails does not stop the others: it is not
    // counted, and the answer names it.
    let mut named = Vec::new();
    let mut cancelled = 0;
    for run_id in &run_ids {
        match crate::api::run::cancel_run_id(&state, *run_id, &weft_core::run::CancelCause::User).await {
            Ok(()) => cancelled += 1,
            Err(e) => {
                tracing::warn!(target: "weft_dispatcher::signal", %run_id, error = %format!("{e:#}"), "clear-all: a run's cancel failed");
                named.push((Stayed::Run(*run_id), (StatusCode::INTERNAL_SERVER_ERROR, format!("cancel: {e:#}"))));
            }
        }
    }
    // Entry-trigger signals have no run to cancel: their triggers go down.
    let Dropped { dropped, failures } = drop_entries(&state, &entry_signals).await;
    for (project, why) in failures {
        // Only a failure pays for its project's name; one that cannot be
        // read is named by its id.
        let name = match state.projects.get(project).await {
            Ok(Some(summary)) => summary.name,
            Ok(None) | Err(_) => project.to_string(),
        };
        named.push((Stayed::Project(name), why));
    }
    Ok(clear_all_answer(cancelled, dropped, named))
}

/// What a clear-all by `token` takes of the signals it sees: the runs
/// waiting behind them, each once (`cancel_run_id` drops every sibling
/// signal of the same run, so cancelling once per run is both correct and
/// avoids duplicate work on parallel HumanQueries), and the triggers'
/// own signals only when the token may switch triggers off.
fn cleared_by(
    token: &crate::store::SignalToken,
    visible: Vec<crate::store::SignalRegistration>,
) -> (std::collections::BTreeSet<weft_core::RunId>, Vec<crate::store::SignalRegistration>) {
    let mut run_ids: std::collections::BTreeSet<weft_core::RunId> = Default::default();
    let mut entry_signals: Vec<crate::store::SignalRegistration> = Vec::new();
    for s in visible {
        match s.run_id {
            Some(c) => {
                run_ids.insert(c);
            }
            None if token.may_switch_triggers_off().is_ok() => entry_signals.push(s),
            None => {}
        }
    }
    (run_ids, entry_signals)
}

/// Pull the bearer token from `Authorization: Bearer <token>`.
fn bearer_token(headers: &HeaderMap) -> Result<String, (StatusCode, String)> {
    let raw = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .ok_or((
            StatusCode::UNAUTHORIZED,
            "missing 'Authorization: Bearer ...' header".into(),
        ))?;
    Ok(raw.to_string())
}

/// Resolve and load a signal token from its PRESENTED value, returning a
/// typed scope helper. A connections key is refused here (403, naming
/// what it is): it opens the program door alone
/// ([`crate::store::SignalToken::refused_at_caller_doors`]).
async fn require_scoped_signal_token(
    state: &DispatcherState,
    token: &str,
) -> Result<TokenScope, (StatusCode, String)> {
    let row = caller_token(state, token).await?;
    if let Some(why) = row.refused_at_caller_doors() {
        return Err((StatusCode::FORBIDDEN, why));
    }
    Ok(TokenScope { row })
}

/// The live caller token a PRESENTED value names, whatever it grants. The
/// DB stores only the sha256 of the value (show-once), so the lookup
/// hashes first: a fixed-width digest match, never a raw-secret equality.
/// 401 if the token doesn't exist, expired, or is an operator key. The
/// first and the last count as a guess
/// (`crate::entry_limits::note_unknown_token`); an expired token is one
/// weft made for this door, which nobody arrives at by guessing.
async fn caller_token(state: &DispatcherState, token: &str) -> Result<crate::store::SignalToken, (StatusCode, String)> {
    let hash = weft_core::signal_token::token_hash(token);
    let row = state
        .tokens
        .get_signal_token(&hash)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the token", e))?;
    live_caller_token(row, crate::lease::now_unix() as u64)
}

/// The caller token of the row a lookup found, or the refusal: no row
/// (marked as a guess), one that has expired, or an operator key.
fn live_caller_token(row: Option<crate::store::SignalToken>, now: u64) -> Result<crate::store::SignalToken, (StatusCode, String)> {
    let Some(row) = row else {
        crate::entry_limits::note_unknown_token();
        return Err((StatusCode::UNAUTHORIZED, "unknown signal token".into()));
    };
    if row.expired(now) {
        return Err((StatusCode::UNAUTHORIZED, "this token has expired; ask for a new one".into()));
    }
    // An operator key is never taken on the outside doors: it would be
    // an admin key living in a frontend. Answered like an unknown token
    // in every way, the count included, so nothing here (not even when
    // the 429 comes) tells its holder it is a key. No caller of weft's
    // sends one to these doors.
    if row.kind != weft_core::signal_token::TokenKind::Caller {
        crate::entry_limits::note_unknown_token();
        return Err((StatusCode::UNAUTHORIZED, "unknown signal token".into()));
    }
    Ok(row)
}

/// The signal token a request presents, loaded. The doors that are not
/// about signals (a node's display) apply their own scope rules to the
/// row, so they take it from here rather than re-reading the header.
pub(crate) async fn token_from_bearer(
    state: &DispatcherState,
    headers: &HeaderMap,
) -> Result<crate::store::SignalToken, (StatusCode, String)> {
    let presented = bearer_token(headers)?;
    Ok(require_scoped_signal_token(state, &presented).await?.row)
}

/// The connections key a request presents, loaded: the program door's one
/// way in. Any other caller token is refused there (403, naming what the
/// door takes).
pub(crate) async fn connections_key_from_bearer(
    state: &DispatcherState,
    headers: &HeaderMap,
) -> Result<crate::store::SignalToken, (StatusCode, String)> {
    let presented = bearer_token(headers)?;
    caller_token(state, &presented).await
}

struct TokenScope {
    row: crate::store::SignalToken,
}

impl TokenScope {
    /// The tenant wall: is this signal owned by the same tenant as the scoping
    /// token? Kept SEPARATE from the scope check so a cross-tenant signal is
    /// answered as "not found" (indistinguishable from a nonexistent token),
    /// never as a distinct "forbidden" that would leak the token's existence on
    /// another account.
    fn same_tenant(&self, sig: &crate::store::SignalRegistration) -> bool {
        sig.tenant_id == self.row.tenant_id
    }

    /// True if the token may CANCEL this signal, GIVEN it is already known to be
    /// same-tenant (call `same_tenant` first). Cancel reaches into sibling
    /// signals of the same run (different tags), so the token must have full
    /// project-level view, not a sub-project slice.
    ///
    /// Rule (within the tenant): covered project AND no tag restriction. Empty
    /// allowed_tags = "I see everything in the projects I'm allowed in." A
    /// tag-scoped token can only skip its own visible signals, never cancel.
    /// Whether this token reaches `sig` to cancel it: its own tenant's,
    /// and within it a signal it may cancel. The one question
    /// `DELETE /signal/{token}` asks of a row, answered the same way for
    /// every row it does not reach.
    fn reaches_to_cancel(&self, sig: &crate::store::SignalRegistration) -> bool {
        self.same_tenant(sig) && self.can_cancel_within_tenant(sig)
    }

    fn can_cancel_within_tenant(&self, sig: &crate::store::SignalRegistration) -> bool {
        if !self.row.allowed_tags.is_empty() {
            return false;
        }
        // An instance token reaches its own instance's rows alone.
        if let Some(instance) = &self.row.instance {
            if sig.instance.as_ref() != Some(instance) {
                return false;
            }
        }
        self.row.covers_project(&sig.project_id)
    }

    /// Run the SQL filter to enumerate every signal this token sees.
    /// Filters by token scope (tenant / projects / tags) AND by the
    /// visibility of the activation governing each signal: only those
    /// with `fires_visible_to_consumers = TRUE` (or none governing them)
    /// show up. That covers active and parked activations (consumers can
    /// browse + submit; submissions still park at /signal/{token}).
    /// Hibernating ones are hidden during the entire inactive window
    /// because hibernate sets `fires_visible_to_consumers = FALSE`.
    /// Wiped ones have no rows at all.
    async fn visible_signals(
        &self,
        state: &DispatcherState,
    ) -> anyhow::Result<Vec<crate::store::SignalRegistration>> {
        signals_visible_to(
            &state.pg_pool,
            &self.row.tenant_id,
            &self.row.allowed_projects,
            &self.row.allowed_tags,
            self.row.instance.as_ref(),
        )
        .await
    }
}

/// Every signal a consumer token scoped to `tenant`, `projects` (empty:
/// all of the tenant's), `tags` (empty: any) and `instance` (an instance
/// token: that instance's rows only, its runs' waits and its own
/// per-instance triggers) may see: rows of projects showing their fires to
/// consumers, resume rows only while unanswered. Entry rows first, then
/// by age.
pub async fn signals_visible_to(
    pool: &weft_task_store::db::Pool,
    tenant: &str,
    projects: &[uuid::Uuid],
    tags: &[String],
    instance: Option<&weft_core::instance::InstanceId>,
) -> anyhow::Result<Vec<crate::store::SignalRegistration>> {
    // One decoder for a signal row, shared with `PostgresStore`
    // (`row_to_signal`): the SELECT differs (a join and the consumer
    // filters), the columns and the decoding must not.
    let sql = format!(
        concat!("SELECT ", crate::store::postgres::signal_columns!("s."), " \
         FROM signal s {join} \
         WHERE COALESCE(a.fires_visible_to_consumers, TRUE) = TRUE \
           AND s.tenant_id = $1 \
           AND ($2::uuid[] = '{{}}'::uuid[] OR s.project_id = ANY($2)) \
           AND ($3::text[] = '{{}}'::text[] OR s.tags && $3) \
           AND ($4::text IS NULL OR s.instance_id = $4) \
           AND ( \
             s.is_resume = FALSE \
             OR NOT EXISTS (SELECT 1 FROM parked_fire p WHERE p.token = s.token) \
           ) \
         ORDER BY s.is_resume ASC, s.created_at ASC"),
        join = weft_broker_client::protocol::SIGNAL_ACTIVATION_JOIN,
    );
    let rows: Vec<crate::store::postgres::SignalRow> = pool
        .all(&sql, &[&tenant, &projects, &tags, &instance.map(|m| m.as_str())])
        .await
        .context("signals_visible_to (the consumer listing): read a signal row")?;
    rows.into_iter().map(crate::store::postgres::row_to_signal).collect()
}

// ---------- PublicEntry catch-all + inspector display/action -----------

/// `POST /<mount_path>` catch-all: a route's address called without
/// `/connect`. Nothing is served here. Every public entry is a route,
/// and a route is served (and gated, and answered) at the worker's door,
/// `/connect/...`, so a call that matches one is told where to call, as
/// a 404. Anything that matches nothing gets the vague 404.
pub async fn fire_public_entry(State(state): State<DispatcherState>, headers: HeaderMap, Path(mount_path): Path<String>) -> axum::response::Response {
    use axum::response::IntoResponse;
    // Naming an instance here would be dropped on the floor, so it is
    // refused, pointing at the door that honours it.
    for named in [weft_core::instance::INSTANCE_HEADER, weft_core::instance::INSTANCE_TOKEN_HEADER] {
        if headers.contains_key(named) {
            return (
                StatusCode::BAD_REQUEST,
                format!(
                    "a bare fire runs for no instance, so {named} is not taken here; call the route at \
                     /connect/{mount_path} to start a run for an instance"
                ),
            )
                .into_response();
        }
    }
    served_at_connect(&state, &mount_path).await.into_response()
}

/// What a call at a route's address without `/connect` is answered: where
/// the route is served when the address matches one, the same vague words
/// whatever else went wrong, or the error of a read that failed. Every
/// one is a refusal: nothing is served here.
async fn served_at_connect(state: &DispatcherState, mount_path: &str) -> (StatusCode, String) {
    // Normalize: catch-all gives us a path without the leading
    // slash. Convert to `/foo` form (or `/` for empty) to match
    // the row.
    let normalized = if mount_path.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", mount_path)
    };
    // Deliberately vague, and the same words whatever went wrong: this
    // door faces the open internet, so telling a stranger the
    // difference between "no such address" and "that address exists but
    // is not taking fires" tells them what this account runs.
    let refuse = || {
        (
            StatusCode::NOT_FOUND,
            "Project is not accepting requests. Please contact the project administrator."
                .to_string(),
        )
    };
    // The stored address is `/<tenant>/<project>/<pattern>`, and a pattern is not
    // a string to compare: `cards/{id}` has to be MATCHED against
    // `cards/7`.
    let Some((mount, called)) = weft_core::route::SharedMount::split(&normalized) else { return refuse() };
    // Matched against the held routes, and against the rows themselves
    // before refusing: a route activated a moment ago may not have been
    // heard yet.
    let rows = match state.held.routes.held(&mount.tenant.to_string()).map(|held| rows_of(&held, mount.project)) {
        Some(held) if resolve_route(&held, mount, "POST", called).is_ok() => held,
        _ => match fresh_tenant_routes(state, mount.tenant).await {
            Ok(fresh) => rows_of(&fresh, mount.project),
            Err(read_failed) => return read_failed,
        },
    };
    match resolve_route(&rows, mount, "POST", called) {
        Ok(_) => at_connect(&normalized),
        Err(_) => refuse(),
    }
}

/// The answer to a call at the route `address` without `/connect`: a loud
/// 404 naming the address that serves it. A `200` here would tell the
/// caller a run started when none did.
fn at_connect(address: &str) -> (StatusCode, String) {
    served_live(&format!("/connect{address}"))
}

/// The rows of `project` among a tenant's held routes.
fn rows_of(routes: &[HeldRoute], project: uuid::Uuid) -> Vec<RouteRow> {
    routes.iter().filter(|route| route.project_id == project).map(|route| route.row.clone()).collect()
}

/// One public-entry row of a project, as the route matcher sees it.
#[derive(Debug, Clone)]
pub(crate) struct RouteRow {
    pub mount_path: String,
    pub mount_methods: Vec<String>,
    pub token: String,
}

/// The route a call resolved to: its row and the path's captures.
pub(crate) type ResolvedRoute<'r> = (&'r RouteRow, std::collections::BTreeMap<String, String>);

/// Pick the row serving `method` on `path` among one project's public
/// entries (`rows`, all under `mount`), or the HTTP answer when none does:
/// `404` for an unknown path, `405` naming the allowed methods for a known
/// path called with the wrong verb. Pure over the rows; a stored pattern
/// that no longer parses is skipped, loud in the log (its own register
/// validated it, so this is corruption).
pub(crate) fn resolve_route<'r>(
    rows: &'r [RouteRow],
    mount: weft_core::route::SharedMount<'_>,
    method: &str,
    path: &str,
) -> Result<ResolvedRoute<'r>, (StatusCode, String)> {
    let candidates = rows.iter().filter_map(|row| {
        let pattern = mount.pattern_of(&row.mount_path);
        match weft_core::route::RoutePattern::parse(&pattern) {
            Ok(pattern) => Some((
                weft_core::route::RouteKey { pattern, methods: row.mount_methods.clone() },
                row,
            )),
            Err(e) => {
                tracing::error!(
                    target: "weft_dispatcher::signal",
                    token = %row.token, mount_path = %row.mount_path, error = %e,
                    "a stored route pattern no longer parses; the route is unreachable"
                );
                None
            }
        }
    });
    match weft_core::route::find_route(candidates, method, path) {
        weft_core::route::RouteMatch::Found { route, params } => Ok((route, params)),
        weft_core::route::RouteMatch::WrongMethod { allowed } => Err((
            StatusCode::METHOD_NOT_ALLOWED,
            format!("{method} is not served at this path; allowed: {}", allowed.join(", ")),
        )),
        weft_core::route::RouteMatch::NotFound => {
            Err((StatusCode::NOT_FOUND, "no live endpoint at this path".into()))
        }
    }
}

// ----- Live callers at a shared address -----------------------------

/// Set by the install's door on a request that came for one project's API
/// domain, naming that project: the call sits at the domain's root, so the
/// worker is told no prefix. The door drops any copy a caller sent; one
/// that reaches the relay some other way must name the project the path
/// names, or nothing matches.
// SYNC: API_PROJECT_HEADER <-> crates/weft-dispatcher/src/door.rs (route)
pub const API_PROJECT_HEADER: &str = "x-weft-api-project";

/// `ANY /connect/{*path}`: a live call at an address the install shares
/// between its projects, `/connect/<tenant>/<project id>/<path>`. The
/// project's routes (pattern + method) pick the program serving the route,
/// and the call is passed on to that project's workers as the caller sent
/// it (`live_relay`), whose door runs every check. A path no route serves
/// is answered here, so a stray call wakes no worker, and so is a route
/// whose trigger's door refuses (`weft_core::arrival`), with the `503` the
/// worker's door would give (`weft_core::arrival::not_now_answer`).
pub async fn connect_live(
    State(state): State<DispatcherState>,
    address: crate::api::CallerAddress,
    Path(called_path): Path<String>,
    RawQuery(raw_query): RawQuery,
    request: axum::extract::Request,
) -> Result<Response, (StatusCode, String)> {
    let no_endpoint = || (StatusCode::NOT_FOUND, "no live endpoint at this path".to_string());
    let (mount, path) = weft_core::route::SharedMount::split(&called_path).ok_or_else(no_endpoint)?;
    let by_domain = match request.headers().get(API_PROJECT_HEADER) {
        None => false,
        Some(v) => {
            let named = v
                .to_str()
                .ok()
                .and_then(|v| v.parse::<uuid::Uuid>().ok())
                .ok_or((StatusCode::BAD_REQUEST, format!("{API_PROJECT_HEADER} is not a project id")))?;
            if named != mount.project {
                return Err(no_endpoint());
            }
            true
        }
    };
    let binary_hash = match relayed_route(&state, mount, request.method().as_str(), path).await? {
        Relayed::To(binary_hash) => binary_hash,
        Relayed::NotNow => {
            use axum::response::IntoResponse;
            tracing::info!(target: "weft_dispatcher::signal", project = %mount.project, %path, "a live caller turned away: the route's trigger takes no calls now (`weft status` shows it; `weft activate` switches it back on)");
            return Ok(weft_core::arrival::not_now_answer().into_response());
        }
    };
    // The path as the caller sent it, still percent-encoded: the decoded
    // capture would turn an escaped `?`, `/` or `#` into a real one on the
    // way to the worker. A project's API domain serves its routes at its
    // root; everything else sits under its tenant and project.
    let shared = format!("/connect{}", mount.prefix());
    let raw_path = request
        .uri()
        .path()
        .strip_prefix(&shared)
        .ok_or_else(|| (StatusCode::INTERNAL_SERVER_ERROR, format!("a live call reached the relay at {}, outside {shared}", request.uri().path())))?;
    let raw_path = if raw_path.is_empty() { "/".to_string() } else { raw_path.to_string() };
    let prefix = if by_domain { String::new() } else { shared };
    Ok(crate::live_relay::to_project(&state, mount.project, &binary_hash, address.0, &prefix, &raw_path, raw_query.as_deref().unwrap_or(""), request).await)
}

/// One public entry of a tenant as held in memory (`crate::held`): where
/// it is mounted, whose it is, the program it is armed for, and how the
/// activation governing it stands (a change to that is announced on the
/// routes' channel too, so the copy follows it).
#[derive(Debug)]
pub(crate) struct HeldRoute {
    project_id: uuid::Uuid,
    row: RouteRow,
    binary_hash: String,
    standing: weft_core::arrival::Standing,
}

/// Where a live call goes.
#[derive(Debug, PartialEq, Eq)]
enum Relayed {
    /// To the workers of this program, whose door decides.
    To(String),
    /// Nowhere: the route's trigger is not on, and nothing holds a caller
    /// on the line (`weft_core::arrival`), so the relay answers it, and no
    /// worker is woken to say so.
    NotNow,
}

impl HeldRoute {
    /// Where a live call reaching this route at `now_unix` goes.
    fn relayed(&self, now_unix: i64) -> Relayed {
        match self.standing.arrival(now_unix) {
            weft_core::arrival::Arrival::Live => Relayed::To(self.binary_hash.clone()),
            weft_core::arrival::Arrival::Wait | weft_core::arrival::Arrival::Refused => Relayed::NotNow,
        }
    }
}

/// Where the live call `method` on `path` goes among the live routes of
/// the project `mount` names. Matched against the routes this dispatcher
/// holds, and against the rows themselves before refusing or turning it
/// away: a route armed or switched on a moment ago may not have been heard
/// yet.
async fn relayed_route(
    state: &DispatcherState,
    mount: weft_core::route::SharedMount<'_>,
    method: &str,
    path: &str,
) -> Result<Relayed, (StatusCode, String)> {
    let now = crate::lease::now_unix();
    if let Some(held) = state.held.routes.held(&mount.tenant.to_string()) {
        if let Ok(Relayed::To(binary_hash)) = match_relayed(&held, mount, method, path).map(|route| route.relayed(now)) {
            return Ok(Relayed::To(binary_hash));
        }
    }
    Ok(match_relayed(&fresh_tenant_routes(state, mount.tenant).await?, mount, method, path)?.relayed(now))
}

fn match_relayed<'r>(
    routes: &'r [HeldRoute],
    mount: weft_core::route::SharedMount<'_>,
    method: &str,
    path: &str,
) -> Result<&'r HeldRoute, (StatusCode, String)> {
    let candidates: Vec<&HeldRoute> = routes.iter().filter(|route| route.project_id == mount.project).collect();
    let rows: Vec<RouteRow> = candidates.iter().map(|route| route.row.clone()).collect();
    let (matched, _) = resolve_route(&rows, mount, method, path)?;
    Ok(candidates
        .into_iter()
        .find(|route| route.row.token == matched.token)
        .expect("the matched route is one of the rows it was matched among"))
}

/// Every public entry of `tenant` as the rows say now, kept for the next
/// call (`crate::held`).
async fn fresh_tenant_routes(state: &DispatcherState, tenant: &str) -> Result<Arc<Vec<HeldRoute>>, (StatusCode, String)> {
    state.held.routes.load_fresh(tenant.to_string(), || read_tenant_routes(&state.pg_pool, tenant)).await
}

async fn read_tenant_routes(pool: &weft_task_store::db::Pool, tenant: &str) -> Result<Vec<HeldRoute>, (StatusCode, String)> {
    // token, mount path, methods, project, the program's binary (an entry
    // is armed with its program as it is captured), and the governing
    // activation's standing, read as the fire gate reads it
    // (`gate_select`: no governing activation reads as live and accepting)
    type MountRow = (String, String, Vec<String>, uuid::Uuid, String, String, bool, Option<i64>);
    let sql = format!(
        "SELECT s.token, s.mount_path, s.mount_methods, s.project_id, s.binary_hash, \
                COALESCE(a.status, 'active'), COALESCE(a.accepting_fires, TRUE), a.fires_deadline_unix \
         FROM signal s {} \
         WHERE s.tenant_id = $1 AND s.surface_kind = 'public_entry' AND s.mount_path IS NOT NULL",
        weft_broker_client::protocol::SIGNAL_ACTIVATION_JOIN,
    );
    let rows: Vec<MountRow> = pool
        .all(&sql, &[&tenant])
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the program's routes", e.into()))?;
    rows.into_iter()
        .map(|(token, mount_path, mount_methods, project_id, binary_hash, status, accepting_fires, fires_deadline_unix)| {
            let status = crate::activation_store::ProjectStatus::parse(&status)
                .ok_or_else(|| (StatusCode::INTERNAL_SERVER_ERROR, format!("unknown activation status '{status}'")))?;
            Ok(HeldRoute {
                project_id,
                row: RouteRow { token, mount_path, mount_methods },
                binary_hash,
                standing: weft_core::arrival::Standing { status, accepting_fires, fires_deadline_unix },
            })
        })
        .collect()
}

/// Project-token proxy: what a trigger node is showing. `{node}` is
/// the trigger's place, spelled the way a person writes it (`door`,
/// `one.door` for the `door` inside the file the site `one` includes),
/// which is the key its entry row is stored under. Resolves that row
/// → token → the listener's `/live`. Every way of having nothing to
/// show (no signal row, a listener that does not know the token) is
/// one 404: the caller is the graph's trigger panel, which draws 404
/// as "not running, activate it", the way an infra node draws its
/// unprovisioned state. The rest is a failure it shows verbatim.
pub async fn live_signal(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Path((id, node)): Path<(uuid::Uuid, String)>,
) -> Result<Json<weft_core::live::LiveFeed>, (StatusCode, String)> {
    authorize_project(&state, &caller.0, id).await?;
    Ok(Json(read_signal_live(&state, id, &node, None).await?))
}

/// What a trigger node is showing right now, off the listener holding
/// its signal. The caller has already been authorized for the project
/// (the editor by its project token, an outside client by its signal
/// token), so this is the one implementation both doors share, down to
/// the 404 they both give for a trigger nothing is holding.
/// `node` is the trigger's place as the caller spelled it, which is
/// both the row's key and the only name the refusals use: somebody who
/// asked for `test.whatsapp` is never told about `Test.whatsapp`, a
/// name that exists nowhere in their source.
pub(crate) async fn read_signal_live(
    state: &DispatcherState,
    id: uuid::Uuid,
    node: &str,
    instance: Option<&weft_core::instance::InstanceId>,
) -> Result<weft_core::live::LiveFeed, (StatusCode, String)> {
    let at = signal_live_at(state, id, node, instance).await?;
    fetch_signal_live(state, node, &at).await
}

/// Where the display of the trigger at `node` is asked for: the token the
/// listener holds it by, and the address a caller reaches it at. Reads the
/// signal's row.
pub(crate) async fn signal_live_at(
    state: &DispatcherState,
    id: uuid::Uuid,
    node: &str,
    instance: Option<&weft_core::instance::InstanceId>,
) -> Result<SignalLiveAt, (StatusCode, String)> {
    // The entry registered at this place for this copy, read once: it carries the
    // token the listener is asked by, and the address the caller is
    // shown. A resume row of the same node is another registration
    // entirely (a display is what a TRIGGER shows), and
    // `SignalStore::signal_entry_at` never answers with one.
    let entry = state
        .registrations
        .signal_entry_at(id, node, instance)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the signal", e))?
        .ok_or((StatusCode::NOT_FOUND, format!("no signal for node '{node}'")))?;
    // Where a caller reaches this signal. The row is the authority (it
    // holds the tenant-namespaced mount path) and `public_path` is the
    // one place that knows a held-connection kind is served under
    // `/connect/`; the listener holds only the route pattern its kind
    // computed, so the finished address is sent to it rather than
    // assembled there from three things it cannot see.
    //
    // The CONFIGURED base, not the reading request's own host: this
    // address is handed on to a third party (whoever will call the
    // trigger), and the reader's host says nothing about what that
    // party reaches.
    //
    // A signal with no outside address reads no base, so its display
    // answers while the tunnel is down or still connecting.
    let address = match entry.public_path() {
        Some(path) => Some(
            state.external_base().url(&path).await.map_err(|e| (StatusCode::BAD_GATEWAY, format!("{e:#}")))?,
        ),
        None => None,
    };
    Ok(SignalLiveAt { token: entry.token, address })
}

/// Where a trigger's display is asked for ([`signal_live_at`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalLiveAt {
    pub token: String,
    pub address: Option<String>,
}

/// What the trigger at `node` shows, asked of the listener at `at`. Reads
/// no row of its own.
pub(crate) async fn fetch_signal_live(state: &DispatcherState, node: &str, at: &SignalLiveAt) -> Result<weft_core::live::LiveFeed, (StatusCode, String)> {
    // The listener's own text names the route already.
    state
        .listener
        .live(&at.token, at.address.as_deref())
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("the trigger's display: {e}")))?
        .map(|answer| answer.live)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("the listener does not hold the trigger '{node}'; activate the project to register it"),
            )
        })
}

#[cfg(test)]
mod route_lookup_tests {
    use super::*;

    fn row(mount_path: &str, methods: &[&str], token: &str) -> RouteRow {
        RouteRow {
            mount_path: mount_path.into(),
            mount_methods: methods.iter().map(|m| m.to_string()).collect(),
            token: token.into(),
        }
    }

    const P: uuid::Uuid = uuid::Uuid::from_u128(7);

    use crate::activation_store::ProjectStatus;

    fn standing(status: ProjectStatus, accepting_fires: bool, fires_deadline_unix: Option<i64>) -> weft_core::arrival::Standing {
        weft_core::arrival::Standing { status, accepting_fires, fires_deadline_unix }
    }

    /// A route whose trigger is not on (whatever its door: nothing holds a
    /// caller on the line) is answered by the relay, so the call never
    /// reaches `live_relay::to_project`, the one place a live call asks the
    /// platform for a worker; one that is on goes to the workers.
    #[test]
    fn a_down_routes_live_call_is_answered_without_a_worker() {
        let route = |standing| HeldRoute {
            project_id: P,
            row: row(&weft_core::route::SharedMount::new("alice", P).mount_path("chat"), &[], "tok"),
            binary_hash: "bin".into(),
            standing,
        };
        let now = 1_000;
        assert_eq!(route(standing(ProjectStatus::Inactive, false, None)).relayed(now), Relayed::NotNow);
        assert_eq!(route(standing(ProjectStatus::Inactive, true, Some(now - 1))).relayed(now), Relayed::NotNow, "its door's window ended");
        assert_eq!(route(standing(ProjectStatus::Active, true, None)).relayed(now), Relayed::To("bin".into()));
        assert_eq!(route(standing(ProjectStatus::Inactive, true, None)).relayed(now), Relayed::NotNow, "a door that holds holds no caller");
        let (status, headers, body) = weft_core::arrival::not_now_answer();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(headers[0], (axum::http::header::RETRY_AFTER, weft_core::arrival::NOT_NOW_RETRY_SECS.to_string()));
        assert_eq!(body, weft_core::arrival::NOT_NOW_FOR_CALLER);
    }

    fn mount() -> weft_core::route::SharedMount<'static> {
        weft_core::route::SharedMount::new("alice", P)
    }

    /// A row of project `P` of tenant `alice`, at `rest` under it.
    fn at(rest: &str, methods: &[&str], token: &str) -> RouteRow {
        row(&mount().mount_path(rest), methods, token)
    }

    #[test]
    fn a_literal_route_beats_a_capture_and_params_come_back() {
        let rows = vec![at("users/{id}", &[], "by-id"), at("users/me", &[], "me")];
        let (hit, params) = resolve_route(&rows, mount(), "GET", "users/me").unwrap();
        assert_eq!(hit.token, "me");
        assert!(params.is_empty());
        let (hit, params) = resolve_route(&rows, mount(), "GET", "users/42").unwrap();
        assert_eq!(hit.token, "by-id");
        assert_eq!(params.get("id").map(String::as_str), Some("42"));
    }

    #[test]
    fn a_known_path_with_the_wrong_verb_is_405_naming_the_allowed_ones() {
        let rows = vec![at("items", &["POST", "PUT"], "w"), at("items", &["DELETE"], "d")];
        let err = resolve_route(&rows, mount(), "GET", "items").unwrap_err();
        assert_eq!(err.0, StatusCode::METHOD_NOT_ALLOWED);
        assert!(err.1.contains("DELETE, POST, PUT"), "{}", err.1);
    }

    #[test]
    fn an_unknown_path_is_404_and_the_root_route_serves_the_empty_path() {
        let rows = vec![at("", &[], "root")];
        assert_eq!(resolve_route(&rows, mount(), "GET", "nothing").unwrap_err().0, StatusCode::NOT_FOUND);
        assert_eq!(resolve_route(&rows, mount(), "GET", "").unwrap().0.token, "root");
    }

    /// A route's address called without `/connect` is a 404 that names
    /// where it is served, never a success for a run that did not start.
    #[test]
    fn a_route_called_without_connect_is_told_where_it_is_served() {
        let (status, words) = super::at_connect("/acme/p1/hook");
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(words.ends_with("call it at /connect/acme/p1/hook"), "{words}");
    }

    #[test]
    fn a_corrupt_stored_pattern_is_skipped_not_fatal() {
        let rows = vec![at("bad/{", &[], "bad"), at("good", &[], "good")];
        assert_eq!(resolve_route(&rows, mount(), "GET", "good").unwrap().0.token, "good");
    }

    /// Two projects serving the same path each answer at their own
    /// address: the project the path names is the only one matched.
    #[test]
    fn a_call_reaches_only_the_project_its_address_names() {
        let other = uuid::Uuid::from_u128(8);
        let held = |project: uuid::Uuid, token: &str, binary: &str| HeldRoute {
            project_id: project,
            row: row(&weft_core::route::SharedMount::new("alice", project).mount_path("chat"), &[], token),
            binary_hash: binary.into(),
            standing: standing(ProjectStatus::Active, true, None),
        };
        let routes = vec![held(P, "mine", "bin-p"), held(other, "theirs", "bin-o")];
        assert_eq!(match_relayed(&routes, mount(), "GET", "chat").unwrap().binary_hash, "bin-p");
        let theirs = weft_core::route::SharedMount::new("alice", other);
        assert_eq!(match_relayed(&routes, theirs, "GET", "chat").unwrap().binary_hash, "bin-o");
        let nobody = weft_core::route::SharedMount::new("alice", uuid::Uuid::from_u128(9));
        assert_eq!(match_relayed(&routes, nobody, "GET", "chat").unwrap_err().0, StatusCode::NOT_FOUND);
    }
}

#[cfg(test)]
mod public_path_tests {
    use crate::store::SignalRegistration;

    fn fresh(surface: &str, mount: Option<&str>) -> SignalRegistration {
        SignalRegistration {
            instance: None,
            activation_trigger: None,
            source_version: None,
            setup_run_id: None,
            program: None,
            token: "tok-1".into(),
            tenant_id: "t".into(),
            project_id: uuid::Uuid::from_u128(0x100),
            run_id: None,
            node_id: "n".into(),
            is_resume: false,
            // A real row always names its kind, and the address depends
            // on it: a held connection answers under `/connect/`, a
            // plain public fire at the bare path. `form` is the plain
            // one; the live case has its own test below.
            spec_json: r#"{"kind":"form"}"#.into(),
            access_id: None,
            consumer_kind: None,
            tags: vec![],
            port_snapshot: None,
            consumer_payload: None,
            surface_kind: surface.into(),
            mount_path: mount.map(String::from),
            mount_methods: Vec::new(),
            auth_kind: "none".into(),
            auth_config: None,
            kind_state: serde_json::Value::Object(Default::default()),
            kind_state_seq: 0,
            holds: false,
            wakes_for_room: false,
            generation: 0,
        }
    }

    #[test]
    fn public_entry_root_normalizes() {
        let s = fresh("public_entry", Some("/"));
        assert_eq!(s.public_path(), Some("/".into()));
    }

    /// A row whose spec cannot be read gets NO address rather than the
    /// bare-path guess. The two look equally real and only one of them
    /// works, so handing out the wrong one sends somebody to debug a
    /// route that was answering all along somewhere else.
    #[test]
    fn an_unreadable_spec_yields_no_address_rather_than_a_guess() {
        let mut s = fresh("public_entry", Some("/chat"));
        s.spec_json = "{".into();
        assert_eq!(s.public_path(), None);
    }

    #[test]
    fn public_entry_with_path() {
        let s = fresh("public_entry", Some("/webhooks/stripe"));
        assert_eq!(s.public_path(), Some("/webhooks/stripe".into()));
    }

    #[test]
    fn live_connection_url_carries_connect_prefix() {
        // A live-connection kind (route) is reachable ONLY via
        // /connect/...; the displayed URL must carry that prefix, unlike a
        // plain public fire.
        let mut s = fresh("public_entry", Some("/alice/chat"));
        s.spec_json = r#"{"kind":"route","config":{},"consumer_kind":null}"#.into();
        assert_eq!(s.public_path(), Some("/connect/alice/chat".into()));
    }

    #[test]
    fn task_callback_uses_token() {
        let s = fresh("task_callback", None);
        assert_eq!(s.public_path(), Some("/signal/tok-1".into()));
    }

    #[test]
    fn unknown_surface_returns_none() {
        let s = fresh("future_kind", None);
        assert!(s.public_path().is_none());
    }

    /// A token door drops a trigger's signal by taking the trigger down,
    /// so its activation moves with it: each governed signal names its
    /// trigger under its project and owner, once, and only a signal no
    /// activation governs is left to be deleted by its row.
    #[test]
    fn a_dropped_entry_names_the_activation_that_governs_it() {
        use weft_core::instance::{InstanceId, Owner};
        let ada = InstanceId::new("ada").unwrap();
        let entry = |token: &str, trigger: Option<&str>, instance: Option<&InstanceId>| {
            let mut s = fresh("public_entry", Some("/hook"));
            s.token = token.into();
            s.activation_trigger = trigger.map(str::to_string);
            s.instance = instance.cloned();
            s
        };
        let signals = [entry("a", Some("door"), None), entry("b", Some("feed"), None), entry("c", Some("door"), None), entry("d", Some("door"), Some(&ada)), entry("e", None, None)];
        let project = signals[0].project_id;
        let (governed, ungoverned) = super::entries_by_project(&signals);
        let key = |trigger: &str, owner: Owner| weft_core::activation::ActivationKey::new(trigger, owner);
        assert_eq!(
            governed.get(&project),
            Some(&super::GovernedEntries {
                keys: vec![key("door", Owner::Shared), key("feed", Owner::Shared), key("door", Owner::Instance(ada))],
                signals: 4,
            })
        );
        assert_eq!(governed.len(), 1);
        assert_eq!(ungoverned.iter().map(|s| s.token.as_str()).collect::<Vec<_>>(), ["e"]);
    }

    /// A clear-all tries every project: one that refuses keeps the others'
    /// drops counted, and the answer is a failure naming it, with the
    /// counts of what did go.
    #[test]
    fn a_clear_all_counts_what_went_and_names_each_project_that_stayed() {
        use axum::http::StatusCode;
        let (building, broken, fine) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let conflict = (StatusCode::CONFLICT, "cannot take triggers down: project is building; cancel the build first".to_string());
        let dropped = super::Dropped::of(vec![(building, 2, Err(conflict.clone())), (fine, 3, Ok(())), (fine, 1, Ok(()))]);
        assert_eq!(dropped, super::Dropped { dropped: 4, failures: vec![(building, conflict.clone())] });

        let (status, body) = super::clear_all_answer(5, 4, vec![(super::Stayed::Project("shop".into()), conflict.clone())]);
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            body.0,
            serde_json::json!({
                "runIdsCancelled": 5,
                "entrySignalsDropped": 4,
                "failures": [{ "project": "shop", "error": "cannot take triggers down: project is building; cancel the build first" }],
            })
        );
        let read_failed = (StatusCode::INTERNAL_SERVER_ERROR, "activations: the database is busy".to_string());
        let (status, _) =
            super::clear_all_answer(0, 0, vec![(super::Stayed::Project("shop".into()), conflict), (super::Stayed::Project(broken.to_string()), read_failed)]);
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        // A run whose cancel failed is not counted, and is named.
        let run = uuid::Uuid::new_v4();
        let (status, body) = super::clear_all_answer(2, 0, vec![(super::Stayed::Run(run), (StatusCode::INTERNAL_SERVER_ERROR, "cancel: no".into()))]);
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body.0, serde_json::json!({ "runIdsCancelled": 2, "entrySignalsDropped": 0, "failures": [{ "run": run, "error": "cancel: no" }] }));
        let (status, body) = super::clear_all_answer(1, 2, Vec::new());
        assert_eq!((status, &body.0["failures"]), (StatusCode::OK, &serde_json::json!([])));
    }
}



/// Layer-1 tests for the `can_cancel` authorization gate (the C1 cross-tenant
/// fix). The cancel path reaches sibling signals of the same run, so the gate
/// must enforce: SAME TENANT (the outer wall, always) + covered project + no tag
/// restriction. A pure function over `(SignalToken, SignalRegistration)`, so no
/// DB is needed. Without these, the tenant predicate could be reverted and the
/// suite would still pass (the enumeration test only exercises token CRUD).
#[cfg(test)]
mod can_cancel_tests {
    use super::TokenScope;
    use crate::store::{SignalRegistration, SignalToken};

    fn token(tenant: &str, projects: Vec<uuid::Uuid>, tags: Vec<String>) -> TokenScope {
        TokenScope {
            row: SignalToken {
                id: uuid::Uuid::nil(),
                kind: weft_core::signal_token::TokenKind::Caller,
                token_hash: "hash".into(),
                recognizer: "wft-test-…".into(),
                tenant_id: tenant.into(),
                name: None,
                allowed_projects: projects,
                allowed_tags: tags,
                allowed_displays: vec![],
                all_displays: false,
                created_at: 0,
                instance: None,
                connections: false,
                triggers_off: false,
                expires_at: None,
            },
        }
    }

    /// Only a token no outside door takes counts as a guess: one no
    /// lookup knows, and an operator key, which is answered like it in
    /// every way. An expired token is refused with the same 401 and
    /// counted for nothing: weft made it for this door, so a website's
    /// server passing on many people's old tokens never gets its address
    /// blocked for it.
    #[tokio::test]
    async fn only_a_token_no_lookup_knows_is_a_guess() {
        use axum::http::StatusCode;
        let asked = |row: Option<SignalToken>| {
            crate::entry_limits::answer_noting_unknown_token(async move { super::live_caller_token(row, 100).map(|_| ()).map_err(|e| e.0) })
        };
        let live = || token("tenant-a", vec![], vec![]).row;
        assert_eq!(asked(None).await, (Err(StatusCode::UNAUTHORIZED), true));
        assert_eq!(asked(Some(SignalToken { expires_at: Some(50), ..live() })).await, (Err(StatusCode::UNAUTHORIZED), false));
        let operator = SignalToken { kind: weft_core::signal_token::TokenKind::Operator, ..live() };
        assert_eq!(asked(Some(operator)).await, (Err(StatusCode::UNAUTHORIZED), true));
        assert_eq!(asked(Some(live())).await, (Ok(()), false));
    }

    /// A token made without the option never removes a trigger's signal:
    /// one alone is refused with a message naming the option, and a
    /// clear-all cancels the waiting runs and leaves every trigger. A
    /// token made with it takes both.
    #[test]
    fn only_a_token_made_for_it_switches_triggers_off() {
        let pid = uuid::Uuid::from_u128(1);
        let trigger = signal("tenant-a", pid);
        let (first, second) = (uuid::Uuid::from_u128(7), uuid::Uuid::from_u128(8));
        let waiting = |run| SignalRegistration { run_id: Some(run), is_resume: true, ..signal("tenant-a", pid) };
        let seen = || vec![trigger.clone(), waiting(first), waiting(first), waiting(second)];

        let plain = token("tenant-a", vec![pid], vec![]);
        let refused = plain.row.may_switch_triggers_off().unwrap_err();
        assert!(refused.contains("--triggers-off"), "{refused}");
        let (runs, triggers) = super::cleared_by(&plain.row, seen());
        assert_eq!(runs.into_iter().collect::<Vec<_>>(), vec![first, second], "each waiting run once");
        assert!(triggers.is_empty(), "the trigger stays");

        let mut may = token("tenant-a", vec![pid], vec![]);
        may.row.triggers_off = true;
        assert!(may.row.may_switch_triggers_off().is_ok());
        let (runs, triggers) = super::cleared_by(&may.row, seen());
        assert_eq!(runs.len(), 2);
        assert_eq!(triggers.len(), 1);
    }

    fn signal(tenant: &str, project: uuid::Uuid) -> SignalRegistration {
        SignalRegistration {
            instance: None,
            activation_trigger: None,
            source_version: None,
            setup_run_id: None,
            program: None,
            token: "s".into(),
            tenant_id: tenant.into(),
            project_id: project,
            run_id: None,
            node_id: "n".into(),
            is_resume: false,
            spec_json: "{}".into(),
            access_id: None,
            consumer_kind: None,
            tags: vec![],
            port_snapshot: None,
            consumer_payload: None,
            surface_kind: "public_entry".into(),
            mount_path: None,
            mount_methods: Vec::new(),
            auth_kind: "none".into(),
            auth_config: None,
            kind_state: serde_json::Value::Object(Default::default()),
            kind_state_seq: 0,
            holds: false,
            wakes_for_room: false,
            generation: 0,
        }
    }

    #[test]
    fn cross_tenant_is_not_same_tenant_even_with_wildcard_scope() {
        // A tenant-A token is NOT same-tenant with a tenant-B signal, regardless of
        // how wide its project/tag scope is. The handler maps `!same_tenant` to a
        // 404 (identical to a nonexistent token), so a cross-tenant token is not a
        // distinguishable "forbidden" that would leak its existence on another
        // account.
        let a = token("tenant-a", vec![], vec![]);
        assert!(
            !a.same_tenant(&signal("tenant-b", uuid::Uuid::from_u128(1))),
            "cross-tenant signal must not be same-tenant (handler returns 404)"
        );
    }

    #[test]
    fn same_tenant_wildcard_token_can_cancel() {
        let a = token("tenant-a", vec![], vec![]);
        let sig = signal("tenant-a", uuid::Uuid::from_u128(1));
        assert!(a.same_tenant(&sig));
        assert!(a.can_cancel_within_tenant(&sig), "same-tenant wildcard token may cancel");
    }

    #[test]
    fn project_scoped_token_is_not_same_tenant_across_tenants() {
        // A tenant-A token scoped to a project id STILL is not same-tenant with that
        // same id under tenant B: the tenant wall is a 404 checked before project
        // scope, so a matching project id can never let a token reach across.
        let pid = uuid::Uuid::from_u128(1);
        let a = token("tenant-a", vec![pid], vec![]);
        assert!(
            !a.same_tenant(&signal("tenant-b", pid)),
            "tenant wall (404) wins over a matching project id"
        );
        let own = signal("tenant-a", pid);
        assert!(a.same_tenant(&own));
        assert!(a.can_cancel_within_tenant(&own), "same tenant + covered project may cancel");
    }

    #[test]
    fn an_instance_token_cancels_its_own_instances_rows_only() {
        let pid = uuid::Uuid::from_u128(1);
        let ada = weft_core::instance::InstanceId::new("ada").unwrap();
        let mut a = token("tenant-a", vec![pid], vec![]);
        a.row.instance = Some(ada.clone());
        let mut own = signal("tenant-a", pid);
        own.instance = Some(ada);
        assert!(a.can_cancel_within_tenant(&own));
        let mut other = signal("tenant-a", pid);
        other.instance = Some(weft_core::instance::InstanceId::new("bob").unwrap());
        assert!(!a.can_cancel_within_tenant(&other));
        assert!(!a.can_cancel_within_tenant(&signal("tenant-a", pid)), "a shared row is not the instance's");
    }

    #[test]
    fn project_scoped_token_cannot_cancel_uncovered_project() {
        let covered = uuid::Uuid::from_u128(1);
        let other = uuid::Uuid::from_u128(2);
        let a = token("tenant-a", vec![covered], vec![]);
        let sig = signal("tenant-a", other);
        assert!(a.same_tenant(&sig));
        assert!(!a.can_cancel_within_tenant(&sig), "a project-scoped token can't cancel outside its projects");
    }

    /// A signal the token does not reach is one question with one
    /// answer, whichever wall it is behind (another tenant, another
    /// project, another instance), so the cancel door answers each like a
    /// signal that is not there.
    #[test]
    fn a_signal_out_of_reach_is_one_answer_whatever_the_wall() {
        let (covered, other) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2));
        let a = token("tenant-a", vec![covered], vec![]);
        assert!(a.reaches_to_cancel(&signal("tenant-a", covered)));
        assert!(!a.reaches_to_cancel(&signal("tenant-b", covered)), "another tenant's");
        assert!(!a.reaches_to_cancel(&signal("tenant-a", other)), "another project's");
    }

    #[test]
    fn tag_scoped_token_can_never_cancel() {
        // A tag restriction means the token sees a sub-project SLICE, so it must not
        // cancel (cancel reaches sibling signals of other tags in the same run).
        let a = token("tenant-a", vec![], vec!["support".into()]);
        let sig = signal("tenant-a", uuid::Uuid::from_u128(1));
        assert!(a.same_tenant(&sig));
        assert!(
            !a.can_cancel_within_tenant(&sig),
            "a tag-scoped token can never cancel (403)"
        );
    }
}

#[cfg(test)]
mod gated_entry_tests {
    use super::*;

    fn routing(surface_kind: &str, is_resume: bool) -> FireGateInfo {
        FireGateInfo {
            project_id: uuid::Uuid::nil(),
            tenant_id: "t".into(),
            status: crate::activation_store::ProjectStatus::Active,
            accepting_fires: true,
            fires_deadline_unix: None,
            surface_kind: surface_kind.into(),
            is_resume,
            binary_hash: None,
            asked_by: None,
        }
    }

    /// The signal's row alone says where its event goes: a run's wait is
    /// answered whatever its surface, an entry starts a run, and an entry
    /// with an address of its own is served live, so no event starts a
    /// run of it. There is no fourth road: a token is a wait's or an
    /// entry's, never neither.
    #[test]
    fn an_event_goes_where_its_signals_row_says() {
        for surface in ["task_callback", "internal", "public_entry"] {
            assert_eq!(EventRoad::of(&routing(surface, true)), EventRoad::Answer, "{surface}");
        }
        assert_eq!(EventRoad::of(&routing("task_callback", false)), EventRoad::Entry);
        assert_eq!(EventRoad::of(&routing("internal", false)), EventRoad::Entry);
        assert_eq!(EventRoad::of(&routing("public_entry", false)), EventRoad::ServedLive);
    }

    /// A worker that could not queue an event says so, and the event is
    /// not counted as dealt with: whoever sent it is told to send it again.
    #[test]
    fn an_event_its_worker_had_no_room_for_is_not_taken() {
        use weft_core::door_fire::WaitsOn;
        let made = |answer| answered(answer, &"t1", "p1").unwrap();
        assert_eq!(made(Fired::QueueFull { reason: "its runs at once are all going".into() }), Landed::NoRoom { reason: "its runs at once are all going".into() });
        assert_eq!(made(Fired::AlreadyBorn), Landed::Done);
        assert_eq!(made(Fired::Dropped { reason: "the trigger is gone".into() }), Landed::Dropped { reason: "the trigger is gone".into() });
        assert_eq!(made(Fired::Parked { reason: "full".into(), on: WaitsOn::Room }), Landed::Waits { reason: "full".into(), on: WaitsOn::Room });
        // A second hand-over of an event still at the door leaves it in
        // its queue: no run stands behind it yet.
        assert_eq!(made(Fired::BeingTaken), Landed::BeingTaken);
        assert!(answered(Fired::NotHeld, &"t1", "p1").is_err());
    }

    /// A sender is told its event was taken only when it is kept: a run,
    /// or a place in a queue. "Another hand-over is bringing it" is
    /// neither, and that hand-over may still lose it, so the sender is
    /// told to send it again, where it used to be told 200.
    #[test]
    fn an_event_only_being_handed_over_elsewhere_is_not_said_taken() {
        use weft_core::door_fire::WaitsOn;
        assert_eq!(sender_answer(Ok(Landed::Done)).unwrap(), StatusCode::OK);
        assert_eq!(sender_answer(Ok(Landed::Dropped { reason: "gone".into() })).unwrap(), StatusCode::OK);
        assert_eq!(sender_answer(Ok(Landed::Waits { reason: "full".into(), on: WaitsOn::Room })).unwrap(), StatusCode::OK);
        let refused = sender_answer(Ok(Landed::BeingTaken)).unwrap_err();
        assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(refused.message.contains("send it again"), "{}", refused.message);
    }

    /// Only a question a waiting run asked can be skipped at
    /// `POST /signal/{token}/skip`: an entry is refused with a 409 (it
    /// starts runs, there is nothing to decline) and a signal with no
    /// public surface with a 404.
    #[test]
    fn only_a_waiting_runs_question_can_be_skipped() {
        assert_eq!(skippable(&routing("task_callback", true)), Ok(()));
        let (status, why) = skippable(&routing("public_entry", false)).unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(why.contains("this signal starts runs"), "{why}");
        assert_eq!(skippable(&routing("internal", true)).unwrap_err().0, StatusCode::NOT_FOUND);
    }
}

// These tests need a real Postgres. A module named `db_tests` is how
// `.config/nextest.toml` finds database tests inside a library: the
// default profile leaves them out, the `db` profile runs them.
#[cfg(test)]
mod db_tests {
    use weft_core::activation::ActivationKey;
    use weft_core::instance::Owner;
    use weft_core::take_down::TakeDown;
    use weft_task_store::db::Pool;

    use super::{match_relayed, read_tenant_routes, Relayed, StatusCode};
    use crate::activation_store::{ActivationLifecycle, ActivationStoreOps, Claimant, DownCause, Forget, PostgresActivationStore};
    use crate::store::postgres::PostgresStore;
    use crate::store::{SignalRegistration, SignalStore};
    use crate::take_down::{signals_going, TakeDownTarget};

    const TENANT: &str = "tenant-1";

    /// Trigger `door` of a fresh project, activated, its live route at
    /// `users/{id}` on program `bin-A`.
    async fn an_active_route(pool: &Pool) -> (uuid::Uuid, PostgresActivationStore) {
        weft_task_store::db::testing::with_groups(pool, crate::app::DISPATCHER_GROUPS).await;
        let store = PostgresStore::from_pool(pool.clone());
        let projects = crate::PostgresProjectStore::new(pool.clone());
        let id = uuid::Uuid::new_v4();
        let definition = serde_json::from_value(serde_json::json!({ "id": id, "nodes": [], "edges": [] })).unwrap();
        crate::project_store::ProjectStoreOps::register_with_hashes(
            &projects, definition, "db-rig", "", TENANT, Some("bin-A"), Some("def-1"), None, None, None, None, None, None,
        )
        .await
        .unwrap();
        let activations = PostgresActivationStore::new(pool.clone());
        let setup = uuid::Uuid::new_v4();
        let key = ActivationKey::new("door", Owner::Shared);
        assert!(activations.try_begin_activating(id, std::slice::from_ref(&key), setup, None, Claimant::Anyone, uuid::Uuid::new_v4()).await.unwrap().is_ok());
        store
            .signal_insert(&SignalRegistration {
                instance: None,
                activation_trigger: Some("door".into()),
                source_version: None,
                setup_run_id: Some(setup),
                program: Some(weft_core::project::hash::ProgramIdentity {
                    definition_hash: "def-1".into(),
                    binary_hash: "bin-A".into(),
                    implementations: Default::default(),
                }),
                token: "door-token".into(),
                tenant_id: TENANT.into(),
                project_id: id,
                run_id: None,
                node_id: "door".into(),
                is_resume: false,
                spec_json: "{}".into(),
                consumer_kind: None,
                tags: Vec::new(),
                consumer_payload: None,
                surface_kind: "public_entry".into(),
                mount_path: Some(weft_core::route::SharedMount::new(TENANT, id).mount_path("users/{id}")),
                mount_methods: Vec::new(),
                auth_kind: "none".into(),
                auth_config: None,
                kind_state: serde_json::json!({}),
                kind_state_seq: 0,
                access_id: None,
                port_snapshot: None,
                holds: false,
                wakes_for_room: false,
                generation: 0,
            })
            .await
            .unwrap();
        activations.end_activating(id, setup, &ActivationLifecycle::active(), false, None).await.unwrap().expect("owned");
        (id, activations)
    }

    /// Take trigger `door` of project `id` down as `take_down` says, the
    /// way a person's `weft deactivate` writes it.
    async fn take_down(activations: &PostgresActivationStore, id: uuid::Uuid, take_down: &TakeDown) {
        let keys = vec![ActivationKey::new("door", Owner::Shared)];
        let target = TakeDownTarget::Activations(keys.clone());
        let signals = signals_going(&target, take_down, None, &[]);
        let lifecycle = ActivationLifecycle::down(take_down, crate::lease::now_unix());
        activations
            .set_lifecycle_guarded(id, &keys, &lifecycle, signals, Forget::of(take_down, &DownCause::Person), DownCause::Person, None)
            .await
            .unwrap();
    }

    /// Where a live call to `users/42` of project `id` goes, read from the
    /// rows as a dispatcher that never heard of the route reads them.
    async fn called(pool: &Pool, id: uuid::Uuid) -> Result<Relayed, StatusCode> {
        let routes = read_tenant_routes(pool, TENANT).await.unwrap();
        let mount = weft_core::route::SharedMount::new(TENANT, id);
        match_relayed(&routes, mount, "GET", "users/42").map(|route| route.relayed(crate::lease::now_unix())).map_err(|e| e.0)
    }

    /// A route whose trigger is taken down with its door refusing and what
    /// it held dropped (`weft deactivate --door refuse --held drop`) is
    /// gone: its path answers 404, as if it never existed. A plain
    /// deactivate keeps the route and only turns its callers away with the
    /// 503 that says to come back.
    #[weft_db_macros::test]
    async fn a_route_taken_down_refusing_with_nothing_kept_is_404_where_a_plain_one_is_503(pool: Pool) {
        let (id, activations) = an_active_route(&pool).await;
        assert_eq!(called(&pool, id).await, Ok(Relayed::To("bin-A".into())), "on, the call goes to the program");

        take_down(&activations, id, &TakeDown::DEFAULT).await;
        assert_eq!(called(&pool, id).await, Ok(Relayed::NotNow), "a plain deactivate keeps the route, turned away with a 503");

        take_down(&activations, id, &TakeDown { door: weft_core::take_down::Door::Refuse, held: weft_core::take_down::Held::Drop, ..TakeDown::DEFAULT }).await;
        assert_eq!(called(&pool, id).await, Err(StatusCode::NOT_FOUND), "refused with nothing kept, the route is gone");
    }
}
