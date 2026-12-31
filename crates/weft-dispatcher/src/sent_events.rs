//! The events a program sends to its own triggers
//! (`weft_core::program::triggers::TriggerCall::Send`, `SendAt`,
//! `CancelSend`).
//!
//! **Now.** The event is handed to the worker's door the way every event
//! that reaches the install is (`crate::api::signal::fire_entry`), so the
//! door, the queue and the limits are the trigger's own. Its id is the
//! call's own (`weft_core::program::program_call_id`).
//!
//! **Once per call.** What each call did is written down (`sent_call`),
//! and a call made again (its answer lost, its dispatcher gone) is
//! answered from that. Nothing downstream could tell: a queued event
//! leaves its queue once a worker took it, and a worker knows a fast run
//! again only while it is still going.
//!
//! **At a date.** The event waits as a row of `dated_send`, and nothing
//! runs for it: the sweep of queued events (`crate::parked_drain`) looks
//! at the earliest of them when its date comes, the way it looks at a
//! queued event's next turn, and [`queue_due`] moves it to its trigger's
//! queue in one transaction. From there it is an event like any other.
//! What the trigger is on that day decides: one that moved to a new build
//! takes it there, one that holds what arrives holds it, one something
//! else than a person took down (maintenance, infra) has it wait until
//! it is back ([`release_in`]) or no longer coming back
//! ([`look_again_in`]), and one that takes nothing has it dropped, which
//! `weft status` says until a person turns the trigger on or off
//! (`dated_lost`, [`seen`]).
//!
//! **Which one wins.** A later call wins over an earlier one under the
//! same key, by the moment each was first carried out (`sent_ms`, on the
//! database's clock).
//!
//! **Brakes.** A run that sends an event starts a run that may send one,
//! for ever. `sent_call` says how many sends in a row led to each run a
//! send starts, and a send past the program's limit (`[triggers]
//! sends_in_a_row`) is refused. An event dated [`SPACED_SECS`] ahead or
//! more starts the count again: a program that wakes itself every so
//! often is a schedule, and its pace is what keeps it from running away.
//! What a run sending several of those could pile up is held by a limit
//! on the events waiting per trigger (`[triggers] dated_events_waiting`).
//!
//! Only sends read and write these tables: a run that sends nothing pays
//! nothing for them.

use std::collections::BTreeMap;

use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde_json::Value;
use weft_core::activation::{ActivationKey, ActivationScope};
use weft_core::arrival::{Arrival, Standing as DoorStanding};
use weft_core::door_fire::{run_of_fire, DoorFire, WaitsOn};
use weft_core::instance::{InstanceId, Owner};
use weft_core::program::triggers::{SendCancelled, SendTo, SendsForgotten, Sent};
use weft_core::project::places::{named, Named};
use weft_core::projects::{DatedDropped, DatedEvents, ProjectStatus};
use weft_core::{ProjectDefinition, RunId};
use futures::StreamExt as _;
use weft_task_store::db::{Client, JsonText, Param, Pool};
use weft_task_store::parked_fires::{ParkAppend, ParkRefusal};

use crate::actions::Refused;
use crate::api::signal::{entry_fire, entry_of_trigger, fire_entry, EventRoad, Landed, TriggerEntrySignal};
use crate::api::{unavailable_or_internal, unwritten_or_internal};
use crate::state::DispatcherState;
use crate::store::postgres::{drop_sent_arrivals, SentArrivals};
use crate::task_kinds::resync::ResyncPlan;

/// An event dated this far ahead or more starts the count of sends in a
/// row again.
const SPACED_SECS: i64 = 60;

/// How many due events one look of the sweep moves to their queues; with
/// more due, it looks again at once.
const DUE_AT_ONCE: i64 = 100;

/// How long a look keeps the events it took to itself: one that died
/// leaves them to the next look after it.
const TAKEN_SECS: i64 = 60;

/// How many triggers' dated events one look moves side by side.
const TRIGGERS_AT_ONCE: usize = 8;

/// How long one look spends finding out where its events go (a listener
/// may be asked). An event it had no answer for by then failed this try.
const LOOK_LASTS: std::time::Duration = std::time::Duration::from_secs(15);

/// An event that could not be moved is given up on this long after its
/// first try.
const GIVEN_UP_AFTER_SECS: i64 = 24 * 3600;

/// How long the record of a call is kept, whether or not the run that made
/// it still goes: a call is made again within minutes, and a run sending
/// for months must not keep every one. A run the event started that is
/// still going by then counts its own sends in a row from 0.
const RECORD_KEPT_SECS: i64 = 7 * 24 * 3600;

/// How many of the project's records past their time one call deletes: more
/// than the one it writes, so they never pile up.
const RECORDS_DELETED: i64 = 20;

/// The database's clock now, in milliseconds.
const NOW_MS: &str = "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint";

/// How many waiting events a send counts at most to hold a trigger to its
/// limit: a limit up to this is counted exactly, a larger one from a
/// sample of about this many ([`has_room`]).
const COUNTED: u32 = 1000;

/// Whether the run `r` was cancelled, or is being: a cancel its worker has
/// yet to carry out counts.
const CANCELLED: &str = "(r.cancel_requested IS NOT NULL OR COALESCE(r.outcome = 'cancelled', FALSE))";

pub static GROUP: weft_task_store::SchemaGroup = weft_task_store::SchemaGroup {
    name: "sent_events",
    tables: &["sent_call", "dated_send", "dated_lost"],
    ddl: &[
        // One row per call a run made to send an event or take one back:
        // what a call made again is answered from.
        r#"CREATE TABLE IF NOT EXISTS sent_call (
            -- The run the call's event starts, which names the call too
            -- (`weft_core::door_fire::run_of_fire`).
            run_id UUID PRIMARY KEY,
            project_id UUID NOT NULL REFERENCES project(id) ON DELETE CASCADE,
            -- The run that made the call.
            sent_by UUID NOT NULL,
            -- How many sends in a row led to `run_id`. 0: its event starts
            -- the count again, or the call sent none.
            in_a_row BIGINT NOT NULL CHECK (in_a_row >= 0),
            -- When the call was first carried out, in milliseconds: of two
            -- under one key, the later wins.
            sent_ms BIGINT NOT NULL,
            -- Whether what it asked for is done: the event was taken or
            -- waits for its date, or the one to take back was looked for.
            done BOOLEAN NOT NULL,
            -- Whether a call that takes an event back found one.
            took_back BOOLEAN
        )"#,
        r#"CREATE INDEX IF NOT EXISTS idx_sent_call_age ON sent_call(project_id, sent_ms)"#,
        // One row per event waiting for its date.
        r#"CREATE TABLE IF NOT EXISTS dated_send (
            project_id UUID NOT NULL REFERENCES project(id) ON DELETE CASCADE,
            -- The trigger, spelled as its activation is keyed
            -- (`trigger_activation.trigger`), and whose copy of it: ''
            -- for the shared one.
            trigger TEXT NOT NULL,
            instance_id TEXT NOT NULL,
            -- The instance whose run sent it, '' for a run of none: a key
            -- is that instance's own, so one never replaces or takes back
            -- what another sent to a trigger they share.
            sender_instance_id TEXT NOT NULL,
            key TEXT NOT NULL,
            -- The date it was sent for, in milliseconds.
            at_ms BIGINT NOT NULL,
            -- When the call that sent it was first carried out
            -- (`sent_call.sent_ms`).
            sent_ms BIGINT NOT NULL,
            -- When the sweep looks at it next: its date, later once a look
            -- could not move it. NULL: its date came while its trigger was
            -- down for maintenance, infra or a resync, and it waits for the
            -- trigger to be back, or for that to be over.
            look_unix BIGINT,
            -- The first look of the ones in a row that could not move it.
            failing_since BIGINT,
            -- What the trigger wakes with, as its JSON text. NULL: the
            -- trigger's own event for that date, asked of the listener
            -- when it comes.
            payload TEXT,
            -- The event's id, which names the run it starts.
            fire_id UUID NOT NULL UNIQUE,
            PRIMARY KEY (project_id, trigger, instance_id, sender_instance_id, key)
        )"#,
        r#"CREATE INDEX IF NOT EXISTS idx_dated_send_look ON dated_send(look_unix)"#,
        // A trigger's waiting events in the order of their ids, which are
        // as good as random: a stretch of them is a fair sample.
        r#"CREATE INDEX IF NOT EXISTS idx_dated_send_sample ON dated_send(project_id, trigger, instance_id, fire_id)"#,
        // The dated events dropped once their date came, one row per
        // trigger copy, until a person turns it on or off, or what it
        // holds is dropped.
        r#"CREATE TABLE IF NOT EXISTS dated_lost (
            project_id UUID NOT NULL REFERENCES project(id) ON DELETE CASCADE,
            trigger TEXT NOT NULL,
            instance_id TEXT NOT NULL,
            count BIGINT NOT NULL,
            -- When the last one was dropped, and why.
            last_unix BIGINT NOT NULL,
            why TEXT NOT NULL,
            PRIMARY KEY (project_id, trigger, instance_id)
        )"#,
    ],
    seed: &[],
    data_steps: &[],
};

/// The run that sends, as a send needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sender {
    /// Whose run it is.
    pub instance: Option<InstanceId>,
    /// How many sends in a row led to it.
    pub in_a_row: u32,
}

/// What a call did already, for one made again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Before {
    /// What it asked for is done.
    pub done: bool,
    /// Its event was taken: the run it starts was born, or it waits in its
    /// trigger's queue.
    pub taken: bool,
    /// Whether it found an event to take back.
    pub took_back: bool,
}

impl Sender {
    /// Read run `run`, and what its call `call` did already. `None`: there
    /// is no such run.
    pub async fn read(pool: &Pool, run: RunId, call: uuid::Uuid) -> anyhow::Result<Option<(Self, Before)>> {
        let row: Option<(Option<String>, i64, bool, bool, bool)> = pool
            .opt(
                "SELECT r.instance_id, COALESCE(led.in_a_row, 0), COALESCE(c.done, FALSE), COALESCE(c.took_back, FALSE), \
                        EXISTS (SELECT 1 FROM run born WHERE born.run_id = $2) OR EXISTS (SELECT 1 FROM parked_fire p WHERE p.fire_id = $3) \
                 FROM run r LEFT JOIN sent_call led ON led.run_id = r.run_id LEFT JOIN sent_call c ON c.run_id = $2 WHERE r.run_id = $1",
                &[&run, &run_of_fire(call), &call],
            )
            .await?;
        row.map(|(instance, in_a_row, done, took_back, taken)| {
            let sender = Self { instance: instance.map(InstanceId::new).transpose().map_err(anyhow::Error::msg)?, in_a_row: u32::try_from(in_a_row)? };
            Ok((sender, Before { done, taken, took_back }))
        })
        .transpose()
    }

    /// Whose copy of a trigger an event of this run may reach, `named`
    /// being the instance the call names: a run of an instance reaches its
    /// own and no other's.
    fn reaches<'a>(&'a self, named: Option<&'a InstanceId>) -> Result<Option<&'a InstanceId>, Refused> {
        match (&self.instance, named) {
            (Some(own), Some(other)) if own != other => Err((
                StatusCode::FORBIDDEN,
                format!("a run of instance '{own}' sends events to its own copy of a trigger or to a shared one, never to instance '{other}''s"),
            )),
            (own, named) => Ok(named.or(own.as_ref())),
        }
    }
}

/// How many sends in a row the run of the next event is at, or why it is
/// one too many (`limit`: the program's, `None` for none).
fn next_in_a_row(in_a_row: u32, limit: Option<u32>) -> Result<u32, Refused> {
    match limit {
        Some(limit) if in_a_row >= limit => Err((
            StatusCode::CONFLICT,
            format!(
                "this event would be one more than the {limit} a program may send its own triggers in a row: each run started by \
                 the one before sent the next, which is how a program loops for ever. If this one is meant to go on for longer, \
                 raise `sends_in_a_row` under `[triggers]` in `weft.toml` (`0` is no limit) and run `weft resync`; to come back \
                 later instead, send the event at a date {SPACED_SECS} seconds away or more, which starts the count again"
            ),
        )),
        _ => Ok(in_a_row.saturating_add(1)),
    }
}

/// What [`record_call`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recorded {
    /// Written down now: when the call was first carried out.
    At(i64),
    /// Written down before.
    Before,
    /// Not written: the run that makes the call is gone, was cancelled, or
    /// is being.
    Cancelled,
}

/// Write down call `call` of run `by`, whose event starts a run
/// `in_a_row` sends in, and delete a few of the project's records past
/// their time ([`RECORD_KEPT_SECS`]), found by their age alone. The run's
/// row is held until the caller's transaction ends, so a cancel of it
/// comes before the call, which is then refused, or after what the call
/// writes.
pub async fn record_call(db: &impl Client, project: uuid::Uuid, by: RunId, call: uuid::Uuid, in_a_row: u32, done: bool) -> anyhow::Result<Recorded> {
    let (goes, sent_ms): (bool, Option<i64>) = db
        .one(
            &format!(
                "WITH asking AS (SELECT r.run_id FROM run r WHERE r.run_id = $3 AND NOT {CANCELLED} FOR SHARE), \
                 over AS (DELETE FROM sent_call WHERE run_id IN ( \
                     SELECT s.run_id FROM sent_call s \
                     WHERE s.project_id = $2 AND s.sent_ms < (EXTRACT(EPOCH FROM statement_timestamp()) * 1000)::bigint - $6 AND s.run_id <> $1 \
                     ORDER BY s.sent_ms LIMIT $7 FOR UPDATE SKIP LOCKED)), \
                 kept AS (INSERT INTO sent_call (run_id, project_id, sent_by, in_a_row, sent_ms, done) \
                     SELECT $1, $2, asking.run_id, $4, {NOW_MS}, $5 FROM asking \
                     ON CONFLICT (run_id) DO NOTHING RETURNING sent_ms) \
                 SELECT EXISTS (SELECT 1 FROM asking), (SELECT sent_ms FROM kept)"
            ),
            &[&run_of_fire(call), &project, &by, &i64::from(in_a_row), &done, &(RECORD_KEPT_SECS * 1000), &RECORDS_DELETED],
        )
        .await?;
    Ok(match (goes, sent_ms) {
        (false, _) => Recorded::Cancelled,
        (true, Some(sent_ms)) => Recorded::At(sent_ms),
        (true, None) => Recorded::Before,
    })
}

/// The refusal of a call of a run that is being cancelled.
fn being_cancelled(by: RunId) -> Refused {
    (StatusCode::CONFLICT, format!("run {by} is being cancelled, so it sends no more events"))
}

/// An event a trigger was found to take.
struct Ready {
    entry: TriggerEntrySignal,
    program: std::sync::Arc<ProjectDefinition>,
    /// What the call sent, or the trigger's own event when it sent none.
    payload: Value,
}

/// Find the trigger `to` names for `sender`, and hold the event to it:
/// it takes events, it is on (or holds what arrives), and the payload is
/// what it fires with. Nothing is written.
async fn ready(state: &DispatcherState, project: uuid::Uuid, sender: &Sender, to: &SendTo, payload: Option<&Value>, at: Option<DateTime<Utc>>) -> Result<Ready, Refused> {
    let instance = sender.reaches(to.instance.as_ref())?;
    // An instance the call names is asked for that copy alone.
    let entry = entry_of_trigger(&state.pg_pool, project, &to.trigger, instance, to.instance.is_none())
        .await
        .map_err(|e| unavailable_or_internal("read the trigger the event is for", e))?;
    let Some(entry) = entry else { return Err(why_no_entry(state, project, to, instance).await?) };
    match standing(&entry) {
        Standing::Takes => {}
        Standing::AnswersACaller => return Err((StatusCode::CONFLICT, answers_a_caller(&to.trigger))),
        Standing::Off => return Err((StatusCode::CONFLICT, why_off(state, project, to, &entry).await?)),
    }
    let program = armed_program(state, project, &to.trigger, &entry).await.map_err(|e| unavailable_or_internal("read the program the trigger runs", e))?;
    let payload = match event_payload(state, &entry.token, payload, at).await.map_err(|e| unavailable_or_internal("ask the trigger what it wakes with", e))? {
        Some(payload) => payload,
        None => return Err((StatusCode::BAD_REQUEST, needs_a_payload(&program, &to.trigger))),
    };
    fits(&program, &to.trigger, &payload).map_err(|why| (StatusCode::BAD_REQUEST, why))?;
    Ok(Ready { entry, program, payload })
}

/// How a trigger with something registered stands to an event of its
/// program.
enum Standing {
    /// It takes it, now or once it is back.
    Takes,
    /// It answers a caller who waits, which an event has not.
    AnswersACaller,
    /// Its door refuses what arrives.
    Off,
}

fn standing(entry: &TriggerEntrySignal) -> Standing {
    if EventRoad::of(&entry.routing) != EventRoad::Entry {
        return Standing::AnswersACaller;
    }
    match entry.routing.standing().arrival(crate::lease::now_unix()) {
        Arrival::Live | Arrival::Wait => Standing::Takes,
        Arrival::Refused => Standing::Off,
    }
}

fn answers_a_caller(trigger: &str) -> String {
    format!(
        "trigger '{trigger}' answers a caller who waits, and an event sent to it has none: send to a trigger that starts a run and \
         answers nobody, or call the route's address"
    )
}

fn off(trigger: &str) -> String {
    format!("trigger '{trigger}' is off and takes nothing, so the event was not sent: turn it on with `weft activate --trigger {trigger}`")
}

/// Why the trigger `to` names, whose door refuses, takes no event: it is
/// off, or the program no longer has it (never said while a part that does
/// not compile may hide it).
async fn why_off(state: &DispatcherState, project: uuid::Uuid, to: &SendTo, entry: &TriggerEntrySignal) -> Result<String, Refused> {
    let registered = state.registered(project).await.map_err(|e| unavailable_or_internal("read the project's program", e))?;
    let key = ActivationKey::new(to.trigger.clone(), Owner::from_instance(entry.instance.clone()));
    let gone = registered.is_some_and(|registered| !registered.program.hides_nodes() && !crate::api::project::still_has(&registered.program, &key));
    Ok(match gone {
        false => off(&to.trigger),
        true => format!("the program no longer has trigger {key}, and its door takes nothing any more, so the event was not sent"),
    })
}

/// Why `to` has nothing registered, against the program the project runs:
/// it names no trigger, or one of the other kind of owner, or one that is
/// off.
async fn why_no_entry(state: &DispatcherState, project: uuid::Uuid, to: &SendTo, instance: Option<&InstanceId>) -> Result<Refused, Refused> {
    let registered = state
        .registered(project)
        .await
        .map_err(|e| unavailable_or_internal("read the project's program", e))?
        .ok_or((StatusCode::NOT_FOUND, "project not found".to_string()))?;
    Ok((StatusCode::CONFLICT, why_unreachable(&registered.program, to, instance)))
}

/// Where `program` has the trigger an activation keys as `trigger`.
fn place_of(program: &ProjectDefinition, trigger: &str) -> Option<weft_core::frames::Located> {
    weft_core::project::trigger_places(program)
        .into_iter()
        .find(|place| weft_core::project::address_of(program, &place.id, &place.path) == trigger)
}

/// [`why_no_entry`], from the program alone.
fn why_unreachable(program: &ProjectDefinition, to: &SendTo, instance: Option<&InstanceId>) -> String {
    let trigger = &to.trigger;
    let Some(place) = place_of(program, trigger) else { return format!("'{trigger}' is not a trigger of this program") };
    match (weft_core::project::is_per_instance(program, &place), instance) {
        (true, None) => format!(
            "trigger '{trigger}' exists once per instance, and this run is no instance's: name the instance whose copy \
             the event is for where the event is sent"
        ),
        (false, _) if to.instance.is_some() => {
            format!("trigger '{trigger}' is shared by every instance, so there is no copy of it to name: leave the instance out")
        }
        (_, _) => off(trigger),
    }
}

/// The program `entry`'s trigger is armed on.
async fn armed_program(state: &DispatcherState, project: uuid::Uuid, trigger: &str, entry: &TriggerEntrySignal) -> anyhow::Result<std::sync::Arc<ProjectDefinition>> {
    let hash = entry.definition_hash.as_deref().ok_or_else(|| anyhow::anyhow!("trigger '{trigger}' has no armed program; activate it again"))?;
    state.program(project, hash).await?.ok_or_else(|| anyhow::anyhow!("the program trigger '{trigger}' is armed on ({hash}) is not kept any more; activate it again"))
}

/// What the event carries: what was sent, or what the trigger wakes with
/// when it is woken by hand, for the moment `at`. `None`: its kind has no
/// event of its own.
async fn event_payload(state: &DispatcherState, token: &str, sent: Option<&Value>, at: Option<DateTime<Utc>>) -> anyhow::Result<Option<Value>> {
    match sent {
        Some(sent) if !sent.is_null() => Ok(Some(sent.clone())),
        _ => state.listener.wake_by_hand(token, at).await,
    }
}

/// The refusal of an event that carries nothing, for a trigger with no
/// event of its own.
fn needs_a_payload(program: &ProjectDefinition, trigger: &str) -> String {
    let fields: Vec<String> = match trigger_node(program, trigger) {
        Ok(node) => node.fires_with.iter().map(|(name, ty)| format!("{name}: {ty}")).collect(),
        Err(_) => Vec::new(),
    };
    let with = match fields.is_empty() {
        true => String::new(),
        false => format!(" ({})", fields.join(", ")),
    };
    format!("trigger '{trigger}' has no event of its own to run on, so the event must carry what it fires with{with}")
}

fn trigger_node<'a>(program: &'a ProjectDefinition, trigger: &str) -> Result<&'a weft_core::project::NodeDefinition, String> {
    let place = match named(&weft_core::project::graph::ProjectGraph::new(program), trigger)? {
        Named::Node(place) => place,
        Named::Group(_) => return Err(format!("'{trigger}' is not a trigger of this program")),
    };
    program.nodes.iter().find(|node| node.id == place.id).ok_or_else(|| format!("'{trigger}' is not a trigger of this program"))
}

/// Whether `payload` is what `trigger` fires with in `program`.
fn fits(program: &ProjectDefinition, trigger: &str, payload: &Value) -> Result<(), String> {
    weft_core::node::check_event(trigger_node(program, trigger)?, payload).map_err(|why| format!("the event does not fit trigger '{trigger}': {why}"))
}

/// The run `by` that sends with `call`, and what that call did already, or
/// why nothing can be sent for it.
async fn sender(state: &DispatcherState, by: RunId, call: uuid::Uuid) -> Result<(Sender, Before), Refused> {
    Sender::read(&state.pg_pool, by, call)
        .await
        .map_err(|e| unavailable_or_internal("read the run that sends the event", e))?
        .ok_or_else(|| (StatusCode::CONFLICT, format!("run {by} sends an event, and there is no record of it")))
}

/// `ctx.trigger(..).send(..)`: the event `call` goes to its trigger now.
pub(crate) async fn send(state: &DispatcherState, project: uuid::Uuid, by: RunId, call: uuid::Uuid, to: &SendTo, payload: Option<&Value>) -> Result<Sent, Refused> {
    let (sender, before) = sender(state, by, call).await?;
    if before.done {
        return Ok(Sent { run_id: run_of_fire(call) });
    }
    if !before.taken {
        let ready = ready(state, project, &sender, to, payload, None).await?;
        hand_over(state, project, by, &sender, call, to, ready).await?;
    }
    taken(state, project, by, call, None).await
}

/// Write the call down, not done yet, and hand its event to its trigger's
/// door. [`taken`] is what follows.
async fn hand_over(
    state: &DispatcherState,
    project: uuid::Uuid,
    by: RunId,
    sender: &Sender,
    call: uuid::Uuid,
    to: &SendTo,
    ready: Ready,
) -> Result<(), Refused> {
    let in_a_row = next_in_a_row(sender.in_a_row, ready.program.defaults.sends_in_a_row())?;
    match record_call(&state.pg_pool, project, by, call, in_a_row, false).await.map_err(|e| unavailable_or_internal("count the event", e))? {
        Recorded::At(_) | Recorded::Before => {}
        Recorded::Cancelled => return Err(being_cancelled(by)),
    }
    let fire = DoorFire { sender_instance: sender.instance.clone(), ..entry_fire(&ready.entry.token, ready.payload, None, call) };
    let landed = fire_entry(state, &ready.entry.routing, fire).await;
    sent(&to.trigger, landed.map_err(|e| unavailable_or_internal("hand the event to its trigger", e))?)
}

/// The event of `call` was taken: write that down, and drop what an
/// earlier call left waiting under its key (`replaces`). Answered without
/// this written down, a call made again could send the event twice: when it
/// cannot be written, the call is made again now.
///
/// A run cancelled while its event was on its way to the door has it taken
/// off its queue here: a wipe that cancelled the run looked for its events
/// before this one was there ([`forget`]).
async fn taken(state: &DispatcherState, project: uuid::Uuid, by: RunId, call: uuid::Uuid, replaces: Option<&Keyed<'_>>) -> Result<Sent, Refused> {
    let run_id = run_of_fire(call);
    let room = mark_taken(&state.pg_pool, project, call, replaces).await.map_err(|e| unavailable_or_internal("write down that the event was sent", e))?;
    let Some(room) = room else { return Ok(Sent { run_id }) };
    crate::parked_drain::Sources::of(state).ask_again(room).await;
    Err(being_cancelled(by))
}

/// The writes of [`taken`]. `Some` for a run that was cancelled: the room
/// its event left.
async fn mark_taken(pool: &Pool, project: uuid::Uuid, call: uuid::Uuid, replaces: Option<&Keyed<'_>>) -> anyhow::Result<Option<Vec<crate::parked_drain::Room>>> {
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    let marked: Option<(i64, bool)> = tx
        .opt(
            &format!(
                "UPDATE sent_call c SET done = TRUE WHERE c.run_id = $1 \
                 RETURNING c.sent_ms, COALESCE((SELECT {CANCELLED} FROM run r WHERE r.run_id = c.sent_by), TRUE)"
            ),
            &[&run_of_fire(call)],
        )
        .await?;
    // Written down before the event was handed over; gone, it is past its
    // time ([`RECORD_KEPT_SECS`]).
    let Some((sent_ms, cancelled)) = marked else { return Ok(None) };
    let room = match cancelled {
        true => Some(drop_sent_arrivals(&tx, project, SentArrivals::Event(call)).await?.room),
        false => {
            if let Some(keyed) = replaces {
                keyed.drop_older(&tx, sent_ms).await?;
            }
            None
        }
    };
    tx.commit().await?;
    Ok(room)
}

/// Whether a send's event was taken, by what became of it, or its refusal.
fn sent(trigger: &str, landed: Landed) -> Result<(), Refused> {
    match landed {
        Landed::Done | Landed::Waits { .. } => Ok(()),
        // A failure of the node, never a `503`: that one is asked again
        // for as long as the queue is full, with the run waiting on it.
        Landed::NoRoom { reason } => Err((
            StatusCode::CONFLICT,
            format!(
                "the event was not taken: {reason}, and the queue of trigger '{trigger}' is full ({} events at most)",
                weft_task_store::parked_fires::MAX_PARKED_ENTRY_FIRES
            ),
        )),
        // Dropped: the worker's door did not take it (its door shut since it
        // was looked at, say).
        Landed::Refused { reason, .. } | Landed::Dropped { reason } => {
            Err((StatusCode::CONFLICT, format!("trigger '{trigger}' did not take the event: {reason}")))
        }
        // An earlier try of this very call is still at the door: asked
        // again once it said what became of the event.
        Landed::BeingTaken => Err((StatusCode::SERVICE_UNAVAILABLE, "the event is still being handed to its worker".into())),
    }
}

/// One event waiting for its date.
#[derive(Debug, Clone, PartialEq)]
pub struct Dated {
    pub project: uuid::Uuid,
    pub trigger: String,
    pub instance: Option<InstanceId>,
    /// Whose run sent it.
    pub sender: Option<InstanceId>,
    pub key: String,
    pub at: DateTime<Utc>,
    pub payload: Option<Value>,
    pub fire_id: uuid::Uuid,
    /// The first look of the ones in a row that could not move it.
    pub failing_since: Option<i64>,
}

/// An owner as `dated_send` spells it.
fn owner_column(instance: Option<&InstanceId>) -> &str {
    instance.map_or("", |instance| instance.as_str())
}

/// The second `at` is due in: never before it.
fn due_unix(at: DateTime<Utc>) -> i64 {
    at.timestamp() + i64::from(at.timestamp_subsec_nanos() > 0)
}

/// What became of an event to keep ([`keep_dated`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kept {
    /// It waits, or one sent under its key by a later call does.
    Waits,
    /// This call kept it before.
    Before,
    /// Its trigger has as many waiting as it may.
    NoRoom,
    /// The run that sends it is being cancelled.
    Cancelled,
}

/// Whether `event`'s copy of its trigger may have one more event waiting
/// under `limit`.
///
/// Counting them all would cost every send as much as the trigger has
/// waiting, up to its limit. So past [`COUNTED`] a send counts a stretch of
/// them, from its own event's id on, wide enough to hold [`COUNTED`] when
/// the trigger is at its limit: the ids are hashes, spread evenly, so what
/// the stretch holds says how many there are. No count is kept anywhere,
/// which every send would have to write, and a replica reads the same as
/// any other. The stretch may hold a fifth more than its share before a
/// send is refused, which chance alone never makes of a trigger under its
/// limit; one over it is let through up to about a third more.
async fn has_room(db: &impl Client, event: &Dated, limit: u32) -> anyhow::Result<bool> {
    let ((from, to), most) = match limit <= COUNTED {
        true => ((uuid::Uuid::nil(), uuid::Uuid::max()), limit),
        false => (stretch(event.fire_id, limit), COUNTED + COUNTED / 5),
    };
    let waiting: i64 = db
        .scalar(
            "SELECT COUNT(*) FROM (SELECT 1 FROM dated_send \
                WHERE project_id = $1 AND trigger = $2 AND instance_id = $3 AND fire_id BETWEEN $4 AND $5 LIMIT $6) counted",
            &[&event.project, &event.trigger, &owner_column(event.instance.as_ref()), &from, &to, &i64::from(most)],
        )
        .await?;
    Ok(waiting < i64::from(most))
}

/// The stretch of ids from `id` on that holds [`COUNTED`] of `limit` evenly
/// spread ones, moved down when it would run past the last id.
fn stretch(id: uuid::Uuid, limit: u32) -> (uuid::Uuid, uuid::Uuid) {
    let wide = u128::MAX / u128::from(limit) * u128::from(COUNTED);
    let from = id.as_u128().min(u128::MAX - wide);
    (uuid::Uuid::from_u128(from), uuid::Uuid::from_u128(from + wide))
}

/// Keep `event`, sent by run `by`, for its date, in place of the one its
/// sender left waiting for that trigger under the same key by an earlier
/// call, and write the call down with it. At most `limit` wait for one
/// copy of a trigger (`None`: no limit, [`has_room`]); one that replaces
/// another is always kept, being no more. Calls at the same moment do not
/// see each other's, so a trigger may end up with as many over the limit
/// as there are calls under way.
pub async fn keep_dated(pool: &Pool, event: &Dated, by: RunId, in_a_row: u32, limit: Option<u32>) -> anyhow::Result<Kept> {
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    let sent_ms = match record_call(&tx, event.project, by, event.fire_id, in_a_row, true).await? {
        Recorded::At(sent_ms) => sent_ms,
        Recorded::Before => return Ok(Kept::Before),
        Recorded::Cancelled => return Ok(Kept::Cancelled),
    };
    let (instance, sender) = (owner_column(event.instance.as_ref()), owner_column(event.sender.as_ref()));
    if let Some(limit) = limit {
        let replaces: bool = tx
            .scalar(
                "SELECT EXISTS (SELECT 1 FROM dated_send WHERE project_id = $1 AND trigger = $2 AND instance_id = $3 AND sender_instance_id = $4 AND key = $5)",
                &[&event.project, &event.trigger, &instance, &sender, &event.key],
            )
            .await?;
        if !replaces && !has_room(&tx, event, limit).await? {
            return Ok(Kept::NoRoom);
        }
    }
    tx.execute(
        "INSERT INTO dated_send (project_id, trigger, instance_id, sender_instance_id, key, at_ms, sent_ms, look_unix, payload, fire_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
         ON CONFLICT (project_id, trigger, instance_id, sender_instance_id, key) DO UPDATE \
         SET at_ms = EXCLUDED.at_ms, sent_ms = EXCLUDED.sent_ms, look_unix = EXCLUDED.look_unix, payload = EXCLUDED.payload, \
             fire_id = EXCLUDED.fire_id, failing_since = NULL \
         WHERE dated_send.sent_ms <= EXCLUDED.sent_ms",
        &[
            &event.project,
            &event.trigger,
            &instance,
            &sender,
            &event.key,
            &event.at.timestamp_millis(),
            &sent_ms,
            &due_unix(event.at),
            &event.payload.as_ref().map(JsonText),
            &event.fire_id,
        ],
    )
    .await?;
    tx.commit().await?;
    Ok(Kept::Waits)
}

/// The events one key names: what `sender` left waiting for `trigger`
/// under `key`, for `instance`'s copy or, with `or_shared`, the shared
/// one's.
struct Keyed<'a> {
    project: uuid::Uuid,
    trigger: &'a str,
    instance: Option<&'a InstanceId>,
    or_shared: bool,
    sender: Option<&'a InstanceId>,
    key: &'a str,
}

impl<'a> Keyed<'a> {
    fn of(project: uuid::Uuid, sender: &'a Sender, to: &'a SendTo, key: &'a str) -> Result<Self, Refused> {
        let instance = sender.reaches(to.instance.as_ref())?;
        Ok(Self { project, trigger: &to.trigger, instance, or_shared: to.instance.is_none(), sender: sender.instance.as_ref(), key })
    }

    /// Drop them, but for one a call later than `sent_ms` sent. Whether
    /// one was waiting; one already moved to its trigger's queue is not.
    async fn drop_older(&self, db: &impl Client, sent_ms: i64) -> anyhow::Result<bool> {
        let gone = db
            .execute(
                "DELETE FROM dated_send WHERE project_id = $1 AND trigger = $2 AND (instance_id = $3 OR (instance_id = '' AND $4)) \
                   AND sender_instance_id = $5 AND key = $6 AND sent_ms <= $7",
                &[&self.project, &self.trigger, &owner_column(self.instance), &self.or_shared, &owner_column(self.sender), &self.key, &sent_ms],
            )
            .await?;
        Ok(gone > 0)
    }
}

/// `ctx.trigger(..).send_at(..)`: the event `call` waits for `at`. It is
/// held to its trigger now, so a mistake fails the run that made it, and
/// again when its date comes. A date already past sends it now, in place
/// of the one waiting under its key, which goes once this one is taken.
pub(crate) async fn send_at(
    state: &DispatcherState,
    project: uuid::Uuid,
    by: RunId,
    call: uuid::Uuid,
    to: &SendTo,
    at: DateTime<Utc>,
    key: &str,
    payload: Option<&Value>,
) -> Result<Sent, Refused> {
    if key.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "a dated event needs a `key` that is not blank: it is what replaces or cancels it".into()));
    }
    let run_id = run_of_fire(call);
    // Kept with no look booked, it could wait past its date for something
    // else to wake the sweep: the call is made again instead, and books
    // it then.
    let book = || async { crate::parked_drain::book(state, Some(due_unix(at))).await.map_err(|e| unavailable_or_internal("book the event's date", e)) };
    let (sender, before) = sender(state, by, call).await?;
    if before.done {
        book().await?;
        return Ok(Sent { run_id });
    }
    let keyed = Keyed::of(project, &sender, to, key)?;
    if before.taken {
        return taken(state, project, by, call, Some(&keyed)).await;
    }
    let ready = ready(state, project, &sender, to, payload, Some(at)).await?;
    let ahead = due_unix(at) - crate::lease::now_unix();
    if ahead <= 0 {
        hand_over(state, project, by, &sender, call, to, ready).await?;
        return taken(state, project, by, call, Some(&keyed)).await;
    }
    let in_a_row = match ahead < SPACED_SECS {
        true => next_in_a_row(sender.in_a_row, ready.program.defaults.sends_in_a_row())?,
        false => 0,
    };
    let limit = ready.program.defaults.dated_events_waiting();
    let event = Dated {
        project,
        trigger: to.trigger.clone(),
        instance: ready.entry.instance,
        sender: sender.instance.clone(),
        key: key.to_string(),
        at,
        payload: payload.filter(|payload| !payload.is_null()).cloned(),
        fire_id: call,
        failing_since: None,
    };
    match keep_dated(&state.pg_pool, &event, by, in_a_row, limit).await.map_err(|e| unavailable_or_internal("keep the event for its date", e))? {
        Kept::Waits | Kept::Before => book().await?,
        Kept::NoRoom => return Err((StatusCode::CONFLICT, too_many_waiting(&to.trigger, limit.unwrap_or_default()))),
        Kept::Cancelled => return Err(being_cancelled(by)),
    }
    Ok(Sent { run_id })
}

fn too_many_waiting(trigger: &str, limit: u32) -> String {
    format!(
        "trigger '{trigger}' already has the {limit} dated events waiting it may have, so this one was not kept. A program whose \
         dated runs each send more than one more fills up like this; if yours really has that many to send, raise \
         `dated_events_waiting` under `[triggers]` in `weft.toml` (`0` is no limit) and run `weft resync`"
    )
}

/// `ctx.trigger(..).cancel(..)`: take back the event waiting under `key`.
/// The trigger may be off, or gone from the program: what waits for it
/// can be taken back all the same.
pub(crate) async fn cancel(state: &DispatcherState, project: uuid::Uuid, by: RunId, call: uuid::Uuid, to: &SendTo, key: &str) -> Result<SendCancelled, Refused> {
    let (sender, before) = sender(state, by, call).await?;
    if before.done {
        return Ok(SendCancelled { cancelled: before.took_back });
    }
    let keyed = Keyed::of(project, &sender, to, key)?;
    match take_back(&state.pg_pool, &keyed, by, call).await.map_err(|e| unavailable_or_internal("take the event back", e))? {
        Some(cancelled) => Ok(SendCancelled { cancelled }),
        None => Err(being_cancelled(by)),
    }
}

/// Take back what waits under `keyed` for run `by`'s call `call`, and write
/// down what it found. `None`: the run is being cancelled.
async fn take_back(pool: &Pool, keyed: &Keyed<'_>, by: RunId, call: uuid::Uuid) -> anyhow::Result<Option<bool>> {
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    let sent_ms = match record_call(&tx, keyed.project, by, call, 0, true).await? {
        Recorded::At(sent_ms) => sent_ms,
        // The same call, carried out by another dispatcher meanwhile.
        Recorded::Before => return Ok(Some(tx.scalar("SELECT COALESCE(took_back, FALSE) FROM sent_call WHERE run_id = $1", &[&run_of_fire(call)]).await?)),
        Recorded::Cancelled => return Ok(None),
    };
    let took_back = keyed.drop_older(&tx, sent_ms).await?;
    tx.execute("UPDATE sent_call SET took_back = $2 WHERE run_id = $1", &[&run_of_fire(call), &took_back]).await?;
    tx.commit().await?;
    Ok(Some(took_back))
}

/// Drop every event instance `instance` has a part in: the dated ones its
/// runs sent, whatever trigger they are for, the ones for its own copies,
/// and what its runs sent that waits in a trigger's queue.
pub(crate) async fn forget(state: &DispatcherState, project: uuid::Uuid, instance: &InstanceId) -> Result<SendsForgotten, Refused> {
    let (forgotten, room) = forget_in(&state.pg_pool, project, instance).await.map_err(|e| unwritten_or_internal("forget the events the instance sent", e))?;
    crate::parked_drain::Sources::of(state).ask_again(room).await;
    Ok(SendsForgotten { forgotten })
}

/// Delete the rows of `table` that `which` (SQL over `params`) picks, locked
/// by `key` first, so two of these over the same rows wait for each other
/// rather than deadlock. For the same reason every transaction that takes
/// more than one of them takes `dated_send`, then `dated_lost`, then the
/// signals and their queues.
async fn delete_in_order(db: &impl Client, table: &str, key: &str, which: &str, params: &[Param<'_>]) -> anyhow::Result<u64> {
    db.execute(&format!("SELECT 1 FROM {table} WHERE {which} ORDER BY {key} FOR UPDATE"), params).await?;
    Ok(db.execute(&format!("DELETE FROM {table} WHERE {which}"), params).await?)
}

/// [`delete_in_order`] of the dated events `which` picks.
async fn delete_dated(db: &impl Client, which: &str, params: &[Param<'_>]) -> anyhow::Result<u64> {
    delete_in_order(db, "dated_send", "fire_id", which, params).await
}

/// [`delete_in_order`] of the counts of dropped events `which` picks.
async fn delete_lost(db: &impl Client, which: &str, params: &[Param<'_>]) -> anyhow::Result<u64> {
    delete_in_order(db, "dated_lost", "trigger, instance_id", which, params).await
}

/// The writes of [`forget`], in one transaction: how many events went, and
/// the room they left. The dated ones first: one whose date comes meanwhile
/// is waited for, leaves them for its queue, and is found there.
async fn forget_in(pool: &Pool, project: uuid::Uuid, instance: &InstanceId) -> anyhow::Result<(u64, Vec<crate::parked_drain::Room>)> {
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    let dated = delete_dated(&tx, "project_id = $1 AND (sender_instance_id = $2 OR instance_id = $2)", &[&project, &instance.as_str()]).await?;
    delete_lost(&tx, "project_id = $1 AND instance_id = $2", &[&project, &instance.as_str()]).await?;
    let queued = drop_sent_arrivals(&tx, project, SentArrivals::By(instance)).await?;
    tx.commit().await?;
    Ok((dated + queued.events, queued.room))
}

/// How many events waiting for their date each instance of `project` has a
/// part in. One whose date came is in its trigger's queue and counts there
/// ([`forget`] drops it from that queue too).
pub(crate) async fn waiting_by_instance(pool: &Pool, project: uuid::Uuid) -> anyhow::Result<Vec<(InstanceId, u32)>> {
    let rows: Vec<(String, i64)> = pool
        .all(
            "SELECT who.id, COUNT(*) FROM dated_send d \
             CROSS JOIN LATERAL (SELECT d.sender_instance_id AS id UNION SELECT d.instance_id) who \
             WHERE d.project_id = $1 AND who.id <> '' GROUP BY who.id",
            &[&project],
        )
        .await?;
    rows.into_iter().map(|(instance, n)| Ok((InstanceId::new(instance).map_err(anyhow::Error::msg)?, u32::try_from(n)?))).collect()
}

/// Drop the dated events waiting for the activations `keys`, and the count
/// of the ones dropped before, in the transaction that drops what they
/// hold, before it takes their signals ([`delete_in_order`]).
pub async fn drop_dated(db: &impl Client, project: uuid::Uuid, keys: &[ActivationKey]) -> anyhow::Result<u64> {
    let (triggers, instances) = crate::activation_store::key_arrays(keys);
    let theirs = "project_id = $1 AND (trigger, instance_id) IN (SELECT * FROM unnest($2::text[], $3::text[]))";
    let dropped = delete_dated(db, theirs, &[&project, &triggers, &instances]).await?;
    delete_lost(db, theirs, &[&project, &triggers, &instances]).await?;
    Ok(dropped)
}

/// `keys` are on, in the transaction that turns them on: the dated events
/// that waited for that, or that could not be moved, are looked at now
/// ([`look_now_in`]). What was dropped before is still told ([`seen`]).
pub async fn release_in(db: &impl Client, project: uuid::Uuid, keys: &[ActivationKey]) -> anyhow::Result<()> {
    look_now_in(db, project, Some(keys), "(look_unix IS NULL OR failing_since IS NOT NULL)").await
}

/// Something `project`'s dated events may wait on is over without their
/// trigger on (a person took it down, a resync ended or was given up, a
/// build without it was registered), in the transaction that ends it: the
/// ones of `keys` (every one, without) that waited for their trigger to be
/// back are looked at now, and [`when_off`] says whether each still waits
/// or is dropped.
pub async fn look_again_in(db: &impl Client, project: uuid::Uuid, keys: Option<&[ActivationKey]>) -> anyhow::Result<()> {
    look_now_in(db, project, keys, "look_unix IS NULL").await
}

/// Have the dated events of `keys` (every one of `project`, without) that
/// `which` (SQL) picks looked at now. The sweep is told in the same
/// transaction, the way a parked event tells it; the caller commits, then
/// flushes the announcement (`weft_task_store::announce::committed`). The
/// rows are locked in one order, so two of these over the same ones (a
/// resync given up while a trigger of it lands) wait rather than deadlock.
async fn look_now_in(db: &impl Client, project: uuid::Uuid, keys: Option<&[ActivationKey]>, which: &str) -> anyhow::Result<()> {
    let (triggers, instances) = keys.map(crate::activation_store::key_arrays).unzip();
    db.execute(
        &format!(
            "WITH picked AS MATERIALIZED (SELECT fire_id FROM dated_send WHERE project_id = $1 AND {which} \
                 AND ($2::text[] IS NULL OR (trigger, instance_id) IN (SELECT * FROM unnest($2::text[], $3::text[]))) ORDER BY fire_id FOR UPDATE), \
             due AS (UPDATE dated_send SET look_unix = $4, failing_since = NULL WHERE fire_id IN (SELECT fire_id FROM picked) RETURNING 1) \
             SELECT weft_announce($5, $6) WHERE EXISTS (SELECT 1 FROM due)"
        ),
        &[
            &project,
            &triggers,
            &instances,
            &crate::lease::now_unix(),
            &weft_task_wire::parked_fires::PARKED_FIRE_CHANNEL,
            &crate::parked_drain::TURN_STAMPED,
        ],
    )
    .await?;
    Ok(())
}

/// A person turned the triggers `scope` names on or off, asking at `asked`:
/// the dated events dropped before that are no longer told. Nobody else
/// clears them (a maintenance ending, infra back, a resync, a program's own
/// call), since nobody would have read them. What the person asked is done
/// by now, so a failure here is logged and the line stays.
pub(crate) async fn seen(pool: &Pool, project: uuid::Uuid, scope: &ActivationScope, asked: i64) {
    let cleared = async {
        let keys: Vec<ActivationKey> = lost_by_activation(pool, project).await?.into_keys().filter(|key| scope.admits(key)).collect();
        if keys.is_empty() {
            return Ok(());
        }
        let (triggers, instances) = crate::activation_store::key_arrays(&keys);
        let mut conn = pool.get().await?;
        let tx = conn.transaction().await?;
        delete_lost(
            &tx,
            "project_id = $1 AND last_unix < $4 AND (trigger, instance_id) IN (SELECT * FROM unnest($2::text[], $3::text[]))",
            &[&project, &triggers, &instances, &asked],
        )
        .await?;
        tx.commit().await?;
        anyhow::Ok(())
    };
    if let Err(e) = cleared.await {
        tracing::error!(target: "weft_dispatcher::sent_events", project_id = %project, error = %format!("{e:#}"), "the dated events a person was told were dropped could not be cleared; `weft status` still shows them");
    }
}

/// The dated events waiting in `project`, by the activation they are for:
/// how many wait for their date, the earliest one, and how many wait for
/// their trigger to be back.
pub async fn waiting_by_activation(pool: &Pool, project: uuid::Uuid) -> anyhow::Result<BTreeMap<ActivationKey, DatedEvents>> {
    let rows: Vec<(String, String, i64, Option<i64>, i64)> = pool
        .all(
            "SELECT trigger, instance_id, COUNT(look_unix), MIN(at_ms) FILTER (WHERE look_unix IS NOT NULL), COUNT(*) FILTER (WHERE look_unix IS NULL) \
             FROM dated_send WHERE project_id = $1 GROUP BY trigger, instance_id",
            &[&project],
        )
        .await?;
    rows.into_iter()
        .map(|(trigger, instance, count, next_ms, due)| {
            let owner = Owner::from_instance(owner_of(instance)?);
            Ok((ActivationKey::new(trigger, owner), DatedEvents { count: count.unsigned_abs(), next_unix: next_ms.map(|ms| ms.div_euclid(1000)), due: due.unsigned_abs() }))
        })
        .collect()
}

/// How many dated events of `project` wait for a trigger the program no
/// longer has and may still go through, by the activation they are for:
/// its door takes or holds what arrives, or refuses for a resync alone. The
/// ones waiting for any other are dropped as their date comes, whatever is
/// done about it.
pub(crate) async fn held_for_gone(state: &DispatcherState, project: uuid::Uuid) -> anyhow::Result<BTreeMap<ActivationKey, u64>> {
    let waiting = waiting_by_activation(&state.pg_pool, project).await?;
    if waiting.is_empty() {
        return Ok(BTreeMap::new());
    }
    let resync = crate::project_store::resync_under_way(&state.pg_pool, project).await?;
    let now = crate::lease::now_unix();
    let opens: std::collections::BTreeSet<ActivationKey> = state
        .activations
        .list(project)
        .await?
        .into_iter()
        .filter(|a| a.lifecycle.standing().arrival(now) != Arrival::Refused || resync.as_ref().is_some_and(|plan| plan.opens_again(&a.key)))
        .map(|a| a.key)
        .collect();
    Ok(waiting.into_iter().filter(|(key, _)| opens.contains(key)).map(|(key, waiting)| (key, waiting.count + waiting.due)).collect())
}

/// Every activation of `project` with a dated event waiting, or told of as
/// dropped.
pub(crate) async fn keys_of(pool: &Pool, project: uuid::Uuid) -> anyhow::Result<Vec<ActivationKey>> {
    let rows: Vec<(String, String)> = pool
        .all(
            "SELECT trigger, instance_id FROM dated_send WHERE project_id = $1 UNION SELECT trigger, instance_id FROM dated_lost WHERE project_id = $1",
            &[&project],
        )
        .await?;
    rows.into_iter().map(|(trigger, instance)| Ok(ActivationKey::new(trigger, Owner::from_instance(owner_of(instance)?)))).collect()
}

/// The dated events of `project` dropped once their date came, by the
/// activation they were for.
pub async fn lost_by_activation(pool: &Pool, project: uuid::Uuid) -> anyhow::Result<BTreeMap<ActivationKey, DatedDropped>> {
    let rows: Vec<(String, String, i64, i64, String)> =
        pool.all("SELECT trigger, instance_id, count, last_unix, why FROM dated_lost WHERE project_id = $1", &[&project]).await?;
    rows.into_iter()
        .map(|(trigger, instance, count, last_unix, why)| {
            let owner = Owner::from_instance(owner_of(instance)?);
            Ok((ActivationKey::new(trigger, owner), DatedDropped { count: count.unsigned_abs(), last_unix, why }))
        })
        .collect()
}

fn owner_of(column: String) -> anyhow::Result<Option<InstanceId>> {
    match column.is_empty() {
        true => Ok(None),
        false => InstanceId::new(column).map(Some).map_err(anyhow::Error::msg),
    }
}

/// Take the events whose look is due at `now`, for this look alone
/// ([`TAKEN_SECS`]).
pub async fn take_due(pool: &Pool, now: i64) -> anyhow::Result<Vec<Dated>> {
    type Row = (uuid::Uuid, String, String, String, String, i64, Option<JsonText<Value>>, uuid::Uuid, Option<i64>);
    let rows: Vec<Row> = pool
        .all(
            "UPDATE dated_send d SET look_unix = $1 + $2 \
             WHERE d.fire_id IN (SELECT fire_id FROM dated_send WHERE look_unix <= $1 ORDER BY look_unix LIMIT $3 FOR UPDATE SKIP LOCKED) \
             RETURNING d.project_id, d.trigger, d.instance_id, d.sender_instance_id, d.key, d.at_ms, d.payload, d.fire_id, d.failing_since",
            &[&now, &TAKEN_SECS, &DUE_AT_ONCE],
        )
        .await?;
    let mut due = rows
        .into_iter()
        .map(|(project, trigger, instance, sender, key, at_ms, payload, fire_id, failing_since)| {
            Ok(Dated {
                project,
                trigger,
                instance: owner_of(instance)?,
                sender: owner_of(sender)?,
                key,
                at: DateTime::from_timestamp_millis(at_ms).ok_or_else(|| anyhow::anyhow!("dated event {fire_id}: {at_ms} is no date"))?,
                payload: payload.map(|payload| payload.0),
                fire_id,
                failing_since,
            })
        })
        .collect::<anyhow::Result<Vec<Dated>>>()?;
    // Into their queues in the order of their dates.
    due.sort_by_key(|event| event.at);
    Ok(due)
}

/// Where an event whose date came goes, as its trigger stands now.
#[derive(Debug, Clone, PartialEq)]
enum Road {
    /// To the queue of `token`, as `payload`.
    Queue { token: String, payload: Value },
    /// Nowhere: its trigger is off, and why.
    Off(String),
    /// Nowhere: its trigger is on and does not take it, and why.
    Unfit(String),
}

/// The next look at an event a look could not move at `now`, `since` being
/// the first that could not: twice as late each time, a minute at least
/// and six hours at most.
fn look_again(since: i64, now: i64) -> i64 {
    now + (now - since).clamp(60, 6 * 3600)
}

/// The events whose date came, each into its trigger's queue, which is
/// drained at once. Several triggers' go side by side, one trigger's in
/// the order of their dates. An event that cannot go now stays for a later
/// look, or for its trigger to be back; one its trigger does not take is
/// dropped, logged, and told by `weft status` ([`lose`]). `Err` when the
/// database could not be read or written: what was taken is looked at
/// again.
pub(crate) async fn queue_due(state: &DispatcherState) -> anyhow::Result<()> {
    queue_due_by(state, tokio::time::Instant::now() + LOOK_LASTS).await
}

/// [`queue_due`], asking where events go until `deadline`.
async fn queue_due_by(state: &DispatcherState, deadline: tokio::time::Instant) -> anyhow::Result<()> {
    let now = crate::lease::now_unix();
    let mut by_trigger: BTreeMap<(uuid::Uuid, String, Option<InstanceId>), Vec<Dated>> = BTreeMap::new();
    for event in take_due(&state.pg_pool, now).await? {
        by_trigger.entry((event.project, event.trigger.clone(), event.instance.clone())).or_default().push(event);
    }
    let moves = by_trigger.into_values().map(|events| -> futures::future::BoxFuture<'_, anyhow::Result<()>> { Box::pin(queue_triggers(state, events, now, deadline)) });
    let moved: Vec<anyhow::Result<()>> = futures::stream::iter(moves.collect::<Vec<_>>()).buffer_unordered(TRIGGERS_AT_ONCE).collect().await;
    moved.into_iter().collect()
}

/// [`queue_due`] for the due `events` of one copy of a trigger.
async fn queue_triggers(state: &DispatcherState, events: Vec<Dated>, now: i64, deadline: tokio::time::Instant) -> anyhow::Result<()> {
    let mut queued = None;
    for event in events {
        let road = tokio::time::timeout_at(deadline, road_of(state, &event))
            .await
            .unwrap_or_else(|_| Err(anyhow::anyhow!("asking where it goes took too long")));
        let failed = match road {
            Ok(Road::Queue { token, payload }) => match move_to_queue(&state.pg_pool, &event, &token, payload, now).await {
                Ok(Moved::Queued) => {
                    queued = Some(token);
                    None
                }
                Ok(Moved::Gone) => None,
                Ok(Moved::Full) => Some("the trigger's queue is full".to_string()),
                Err(e) => Some(format!("{e:#}")),
            },
            Ok(Road::Unfit(why)) => {
                lose(&state.pg_pool, &event, &why, now).await?;
                None
            }
            Ok(Road::Off(why)) => match when_off(state, &event, &why, now).await? {
                Off::Settled => None,
                Off::ComingOn => {
                    look_at(&state.pg_pool, event.fire_id, now + TAKEN_SECS).await?;
                    None
                }
                Off::Takes => Some("the trigger takes events again and was not ready for this one yet".to_string()),
            },
            Err(e) => Some(format!("{e:#}")),
        };
        if let Some(why) = failed {
            could_not_move(&state.pg_pool, &event, &why, now).await?;
        }
    }
    if let Some(token) = queued {
        crate::parked_drain::drain_token(state, &token, crate::parked_drain::Due::WhenDue).await?;
    }
    Ok(())
}

/// Where `event` goes, as its trigger stands now.
async fn road_of(state: &DispatcherState, event: &Dated) -> anyhow::Result<Road> {
    let entry = entry_of_trigger(&state.pg_pool, event.project, &event.trigger, event.instance.as_ref(), event.instance.is_none()).await?;
    let Some(entry) = entry else { return Ok(Road::Off(format!("trigger '{}' was off, or the program no longer had it", event.trigger))) };
    match standing(&entry) {
        Standing::Takes => {}
        Standing::AnswersACaller => return Ok(Road::Unfit(answers_a_caller(&event.trigger))),
        Standing::Off => return Ok(Road::Off(format!("trigger '{}' was off and took nothing", event.trigger))),
    }
    let program = armed_program(state, event.project, &event.trigger, &entry).await?;
    Ok(match event_payload(state, &entry.token, event.payload.as_ref(), Some(event.at)).await? {
        Some(payload) => match fits(&program, &event.trigger, &payload) {
            Ok(()) => Road::Queue { token: entry.token, payload },
            Err(why) => Road::Unfit(why),
        },
        None => Road::Unfit(needs_a_payload(&program, &event.trigger)),
    })
}

/// How moving an event to its trigger's queue went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moved {
    Queued,
    /// The queue is full.
    Full,
    /// It waits no more: taken back, replaced, or moved by another look.
    Gone,
}

/// Move `event` to the queue of `token` as `payload`: it leaves the ones
/// that wait for a date and joins the queue in one transaction, so it is
/// in one of them, never both.
pub async fn move_to_queue(pool: &Pool, event: &Dated, token: &str, payload: Value, now: i64) -> anyhow::Result<Moved> {
    // Due at once: it waited for its date, not for room.
    let mut waiting = weft_task_wire::parked_fires::waiting(event.fire_id, payload, None, event.sender.clone(), 0, WaitsOn::Room, "its date came");
    waiting.attempts = 0;
    waiting.not_before = now;
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    if tx.execute("DELETE FROM dated_send WHERE fire_id = $1", &[&event.fire_id]).await? == 0 {
        return Ok(Moved::Gone);
    }
    match weft_task_store::parked_fires::park_in(&tx, token, &waiting).await? {
        ParkAppend::Parked | ParkAppend::Refused(ParkRefusal::AlreadyQueued) => {}
        // Dropped uncommitted, the event still waits.
        ParkAppend::Refused(ParkRefusal::QueueFull) => return Ok(Moved::Full),
        ParkAppend::Refused(refusal) => anyhow::bail!("its trigger's queue did not take it ({refusal:?})"),
    }
    tx.commit().await?;
    weft_task_store::announce::committed(pool);
    Ok(Moved::Queued)
}

/// What an event due for a trigger that is off comes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Off {
    /// It waits for the trigger to be back, or it was dropped.
    Settled,
    /// The trigger is being turned on.
    ComingOn,
    /// The trigger takes events after all.
    Takes,
}

/// `event` is due and its trigger was off (`why`): one weft took down and
/// brings back itself has it wait for that; any other has it dropped. weft
/// brings back what maintenance, health or infra took down, as long as the
/// program still has it, and what a resync took down and has yet to turn on
/// again ([`ResyncPlan::brings_back`]). A door opened since the event was
/// looked at (the trigger is on, or a person had it hold what arrives) is
/// no reason to drop it: it is looked at again.
///
/// Decided with the project's and the activation's rows held, so whatever
/// ends the wait at this moment either comes first, or finds the event
/// waiting ([`release_in`], [`look_again_in`]). A build registered while
/// this looked has it look again.
async fn when_off(state: &DispatcherState, event: &Dated, why: &str, now: i64) -> anyhow::Result<Off> {
    let registered = state.registered(event.project).await?;
    let key = ActivationKey::new(event.trigger.clone(), Owner::from_instance(event.instance.clone()));
    // For that owner: a shared trigger that is one per instance now never
    // comes back as it was.
    let in_program = registered.as_ref().is_some_and(|registered| crate::api::project::still_has(&registered.program, &key));
    let mut conn = state.pg_pool.get().await?;
    let tx = conn.transaction().await?;
    // The project's row before the activation's, the order every take-down
    // takes them in.
    /// The hash of the registered build, then the resync under way: its
    /// plan, that plan's version, and what drives it.
    type Held = (Option<String>, Option<String>, weft_core::stored::Version, Option<uuid::Uuid>);
    let held: Option<Held> = tx
        .opt(
            "SELECT running_definition_hash, CASE WHEN transition = 'resyncing' THEN resync::text END, resync_version, resync_driver \
             FROM project WHERE id = $1 FOR SHARE",
            &[&event.project],
        )
        .await?;
    // Removed meanwhile, and its events with it.
    let Some((running, resync, version, driver)) = held else { return Ok(Off::Settled) };
    if running != registered.and_then(|registered| registered.definition_hash) {
        tx.execute("UPDATE dated_send SET look_unix = $2 WHERE fire_id = $1", &[&event.fire_id, &now]).await?;
        tx.commit().await?;
        return Ok(Off::Settled);
    }
    let resynced = match resync {
        Some(json) => ResyncPlan::stored(event.project, json.as_str(), version, driver)?.brings_back(&key),
        None => false,
    };
    let row: Option<(String, bool, Option<i64>, bool)> = tx
        .opt(
            "SELECT status, accepting_fires, fires_deadline_unix, went_down_with IS NOT NULL FROM trigger_activation \
             WHERE project_id = $1 AND trigger = $2 AND COALESCE(instance_id, '') = $3 FOR SHARE",
            &[&event.project, &event.trigger, &owner_column(event.instance.as_ref())],
        )
        .await?;
    let row = match row {
        Some((status, accepting_fires, fires_deadline_unix, marked)) => {
            let status = ProjectStatus::parse(&status).ok_or_else(|| anyhow::anyhow!("unknown trigger_activation.status '{status}'"))?;
            Some((DoorStanding { status, accepting_fires, fires_deadline_unix }, marked))
        }
        None => None,
    };
    let off = match row {
        Some((standing, _)) if standing.status == ProjectStatus::Active => Off::Takes,
        // An activation that failed as the resync turned the trigger on may
        // have taken its row with it: the resync tries again.
        row if resynced || row.as_ref().is_some_and(|(_, marked)| *marked && in_program) => {
            tx.execute("UPDATE dated_send SET look_unix = NULL, failing_since = NULL WHERE fire_id = $1", &[&event.fire_id]).await?;
            Off::Settled
        }
        Some((standing, _)) if standing.status == ProjectStatus::Activating => Off::ComingOn,
        Some((standing, _)) if standing.arrival(now) == Arrival::Wait => Off::Takes,
        _ => {
            lose(&tx, event, why, now).await?;
            Off::Settled
        }
    };
    tx.commit().await?;
    Ok(off)
}

/// `event` could not be moved, for `why`: looked at again later, or, once
/// that has gone on for a day, dropped.
async fn could_not_move(pool: &Pool, event: &Dated, why: &str, now: i64) -> anyhow::Result<()> {
    tracing::warn!(target: "weft_dispatcher::sent_events", project_id = %event.project, trigger = %event.trigger, key = %event.key, "a dated event could not be put in its trigger's queue: {why}");
    let since = event.failing_since.unwrap_or(now);
    if now - since >= GIVEN_UP_AFTER_SECS {
        return lose(pool, event, &format!("it could not be put in the trigger's queue for a day: {why}"), now).await;
    }
    pool.execute("UPDATE dated_send SET look_unix = $2, failing_since = $3 WHERE fire_id = $1", &[&event.fire_id, &look_again(since, now), &since]).await?;
    Ok(())
}

/// Look at the event `fire_id` again at `look_unix`.
async fn look_at(pool: &Pool, fire_id: uuid::Uuid, look_unix: i64) -> anyhow::Result<()> {
    pool.execute("UPDATE dated_send SET look_unix = $2 WHERE fire_id = $1", &[&fire_id, &look_unix]).await?;
    Ok(())
}

/// Drop `event`, for `why`, and count it among its trigger's dropped ones
/// in the same statement. One taken back or replaced meanwhile counts for
/// nothing.
async fn lose(db: &impl Client, event: &Dated, why: &str, now: i64) -> anyhow::Result<()> {
    let lost = db
        .execute(
            "WITH gone AS (DELETE FROM dated_send WHERE fire_id = $1 RETURNING project_id, trigger, instance_id) \
             INSERT INTO dated_lost (project_id, trigger, instance_id, count, last_unix, why) SELECT project_id, trigger, instance_id, 1, $2, $3 FROM gone \
             ON CONFLICT (project_id, trigger, instance_id) DO UPDATE \
             SET count = dated_lost.count + 1, last_unix = EXCLUDED.last_unix, why = EXCLUDED.why",
            &[&event.fire_id, &now, &weft_core::signal::limits::drop_reason(why)],
        )
        .await?;
    if lost > 0 {
        tracing::error!(target: "weft_dispatcher::sent_events", project_id = %event.project, trigger = %event.trigger, key = %event.key, "a dated event was dropped: {why}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instance(id: &str) -> InstanceId {
        InstanceId::new(id).unwrap()
    }

    fn sender_of(id: Option<&str>) -> Sender {
        Sender { instance: id.map(instance), in_a_row: 0 }
    }

    /// A run of an instance reaches its own copy whether it names it or
    /// not, never another's; a run of none reaches the copy it names.
    #[test]
    fn a_run_of_an_instance_never_reaches_anothers_copy() {
        let (ada, bob) = (instance("ada"), instance("bob"));
        assert_eq!(sender_of(Some("ada")).reaches(None).unwrap(), Some(&ada));
        assert_eq!(sender_of(Some("ada")).reaches(Some(&ada)).unwrap(), Some(&ada));
        let (status, why) = sender_of(Some("ada")).reaches(Some(&bob)).unwrap_err();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(why.contains("instance 'ada'") && why.contains("instance 'bob'"), "{why}");
        assert_eq!(sender_of(None).reaches(Some(&bob)).unwrap(), Some(&bob));
        assert_eq!(sender_of(None).reaches(None).unwrap(), None);
    }

    /// The send past the limit is refused naming its lever; no limit
    /// counts on.
    #[test]
    fn a_send_past_the_limit_in_a_row_is_refused_naming_the_lever() {
        assert_eq!(next_in_a_row(0, Some(2)).unwrap(), 1);
        assert_eq!(next_in_a_row(1, Some(2)).unwrap(), 2);
        let (_, why) = next_in_a_row(2, Some(2)).unwrap_err();
        assert!(why.contains("`sends_in_a_row` under `[triggers]` in `weft.toml`"), "{why}");
        assert_eq!(next_in_a_row(5000, None).unwrap(), 5001);
    }

    /// A full queue fails the call, and only an earlier try still at the
    /// door has the call made again.
    #[test]
    fn a_full_queue_fails_the_send_and_a_try_under_way_repeats_it() {
        assert!(sent("t", Landed::Done).is_ok());
        assert!(sent("t", Landed::Waits { reason: "r".into(), on: WaitsOn::Room }).is_ok());
        let (status, why) = sent("t", Landed::NoRoom { reason: "its runs are all going".into() }).unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(why.contains("queue of trigger 't' is full"), "{why}");
        assert_eq!(sent("t", Landed::BeingTaken).unwrap_err().0, StatusCode::SERVICE_UNAVAILABLE);
    }

    /// An event is never due before its date, and one that could not go is
    /// looked at less and less often.
    #[test]
    fn a_date_is_rounded_up_and_looks_spread_out() {
        assert_eq!(due_unix("2026-01-01T00:00:00Z".parse().unwrap()), 1_767_225_600);
        assert_eq!(due_unix("2026-01-01T00:00:00.001Z".parse().unwrap()), 1_767_225_601);
        assert_eq!(look_again(1000, 1000), 1060);
        assert_eq!(look_again(1000, 1600), 2200);
        assert_eq!(look_again(0, 1_000_000), 1_000_000 + 6 * 3600);
    }

    /// The stretch a send counts is its limit's share of all the ids,
    /// wherever its own id is.
    #[test]
    fn a_large_limit_is_held_by_counting_a_stretch_of_the_ids() {
        let share = u128::MAX / 100;
        for id in [0, 42, u128::MAX / 2, u128::MAX] {
            let (from, to) = stretch(uuid::Uuid::from_u128(id), COUNTED * 100);
            let wide = to.as_u128() - from.as_u128();
            assert!(wide.abs_diff(share) < u128::from(COUNTED) * 200, "{wide} for {id}");
            assert!(from.as_u128() <= id, "it starts at the id, or before");
        }
    }
}

// Found by `.config/nextest.toml` by this module's name, and run by
// `scripts/run-db-tests.sh`.
#[cfg(test)]
mod db_tests {
    use super::*;
    use serde_json::json;
    use crate::task_kinds::register_signal::db_tests::dispatcher;

    const TENANT: &str = "local";

    /// A project whose program has two triggers: `followUp`, a program's
    /// own events with one field, and `tick`, which has an event of its
    /// own. It allows `limit` sends in a row.
    async fn project(state: &DispatcherState, limit: u32) -> uuid::Uuid {
        project_with(state, json!({ "sendsInARow": limit })).await
    }

    /// [`project`], with these `defaults`.
    async fn project_with(state: &DispatcherState, defaults: Value) -> uuid::Uuid {
        project_whose(state, defaults, None).await
    }

    /// [`project_with`], whose triggers are `per_instance`.
    async fn project_whose(state: &DispatcherState, defaults: Value, per_instance: Option<weft_core::instance::PerInstance>) -> uuid::Uuid {
        let id = uuid::Uuid::new_v4();
        let node = |name: &str, fires_with: Value| {
            json!({
                "id": name, "nodeType": "Box", "position": { "x": 0.0, "y": 0.0 }, "inputs": [], "outputs": [],
                "features": { "isTrigger": true }, "firesWith": fires_with, "perInstance": per_instance,
            })
        };
        let nodes = [node("followUp", json!({ "chatId": "String" })), node("tick", json!({ "scheduledTime": "String" }))];
        let program = json!({ "id": id, "nodes": nodes, "edges": [], "groups": [], "defaults": defaults });
        let code = crate::project_store::ProgramCode {
            implementations: [("Box".to_string(), "box-1".to_string())].into(),
            left_out: Vec::new(),
            worker_log: None,
            node_needs: Default::default(),
        };
        state
            .projects
            .register_with_hashes(serde_json::from_value(program).unwrap(), "db-rig", "", TENANT, Some("bin-A"), Some("def-1"), None, None, Some(&code), None, None, None)
            .await
            .unwrap();
        id
    }

    /// `trigger`'s entry signal, of `instance`'s copy when it has one.
    async fn signal(state: &DispatcherState, project: uuid::Uuid, token: &str, trigger: &str, instance: Option<&str>) {
        state
            .pg_pool
            .execute(
                "INSERT INTO signal (token, tenant_id, project_id, node_id, is_resume, spec_json, created_at, activation_trigger, instance_id, \
                 surface_kind, spec_json_version, program_json, program_json_version) \
                 VALUES ($1, $2, $3, $4, FALSE, '{}', 1, $4, $5, 'internal', $6, '{\"definition_hash\":\"def-1\",\"binary_hash\":\"bin-A\",\"implementations\":{}}', 1)",
                &[&token, &TENANT, &project, &trigger, &instance, &weft_core::primitive::SignalSpec::STORED.version()],
            )
            .await
            .unwrap();
    }

    /// A run of `project`, for `instance`, still going.
    async fn run(state: &DispatcherState, project: uuid::Uuid, instance: Option<&str>) -> RunId {
        let run_id = weft_core::new_run_id();
        let birth = weft_journal::RunEvent::RunStarted {
            given: Default::default(),
            run_id,
            project_id: project,
            entry_node: "entry".into(),
            phase: weft_core::context::Phase::Fire,
            definition_hash: Some("def-1".into()),
            binary_hash: Some("bin-A".into()),
            source_version: None,
            run_kind: weft_core::run::RunKind::Project,
            cut_from: None,
            seed: None,
            instance: instance.map(|id| InstanceId::new(id).unwrap()),
            stand_in: None,
            fired_trigger: None,
            instance_values: Default::default(),
            picks: Default::default(),
            at_unix: 1,
            settings: Default::default(),
        };
        let queued = weft_journal_store::record::Queued {
            events: &[birth],
            tenant: TENANT,
            keep_for: weft_core::run_settings::KeepFor::WEFT_DEFAULT,
            watch_end: false,
            stale: &[],
            spec: None,
            example: None,
            program: None,
        };
        assert!(state.runs.queue_run(queued, false).await.unwrap());
        run_id
    }

    fn to(trigger: &str) -> SendTo {
        SendTo { trigger: trigger.into(), instance: None }
    }

    /// The events queued on `token`: their ids and payloads.
    async fn queued(state: &DispatcherState, token: &str) -> Vec<(uuid::Uuid, Value)> {
        let rows: Vec<(uuid::Uuid, JsonText<Value>)> =
            state.pg_pool.all("SELECT fire_id, payload FROM parked_fire WHERE token = $1 ORDER BY seq", &[&token]).await.unwrap();
        rows.into_iter().map(|(id, payload)| (id, payload.0)).collect()
    }

    /// Have every dated event's date be past.
    async fn dates_come(state: &DispatcherState) {
        state.pg_pool.execute("UPDATE dated_send SET look_unix = 0", &[]).await.unwrap();
    }

    fn ahead(secs: i64) -> DateTime<Utc> {
        Utc::now() + chrono::Duration::seconds(secs)
    }

    /// An event that does not fit its trigger, or that goes to one that
    /// takes nothing, is refused before anything is written; one sent
    /// twice under its call's number is one event, in the trigger's queue
    /// when its worker is out of reach.
    #[weft_db_macros::test]
    async fn a_send_is_held_to_its_trigger_and_is_one_event_however_often_it_is_made(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let call = uuid::Uuid::new_v4();
        let refused = |to: SendTo, payload: Option<Value>| {
            let state = &state;
            async move { send(state, project, by, uuid::Uuid::new_v4(), &to, payload.as_ref()).await.unwrap_err().1 }
        };
        let why = refused(to("followUp"), Some(json!({ "chat": "c" }))).await;
        assert!(why.contains("does not fit trigger 'followUp'") && why.contains("chatId"), "{why}");
        let why = refused(to("followUp"), None).await;
        assert!(why.contains("must carry what it fires with (chatId: String)"), "{why}");
        assert!(refused(to("tick"), None).await.contains("trigger 'tick' is off"), "nothing is registered for it");
        assert!(refused(to("nobody"), None).await.contains("'nobody' is not a trigger of this program"));
        assert!(queued(&state, "t-follow").await.is_empty());

        let event = json!({ "chatId": "c1" });
        for _ in 0..2 {
            assert_eq!(send(&state, project, by, call, &to("followUp"), Some(&event)).await.unwrap().run_id, run_of_fire(call));
        }
        assert_eq!(queued(&state, "t-follow").await, [(call, event)]);

        pool.execute("UPDATE signal SET surface_kind = 'public_entry'", &[]).await.unwrap();
        assert!(refused(to("followUp"), Some(json!({ "chatId": "c" }))).await.contains("answers a caller who waits"));
    }

    /// Each send is one more in a row than the run it comes from, and the
    /// one past the program's limit is refused; an event dated a minute
    /// ahead or more starts the count again.
    #[weft_db_macros::test]
    async fn sends_in_a_row_are_counted_along_the_runs_they_start(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 2).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let event = json!({ "chatId": "c1" });
        let by = run(&state, project, None).await;
        // Give `by` the count of a run the last of `n` sends started.
        let led_by = |n: i64| {
            let pool = &pool;
            async move {
                pool.execute(
                    "INSERT INTO sent_call (run_id, project_id, sent_by, in_a_row, sent_ms, done) VALUES ($1, $2, $1, $3, 1, TRUE) \
                     ON CONFLICT (run_id) DO UPDATE SET in_a_row = $3",
                    &[&by, &project, &n],
                )
                .await
                .unwrap();
            }
        };
        led_by(1).await;
        let sent = send(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), Some(&event)).await.unwrap();
        let count: i64 = pool.scalar("SELECT in_a_row FROM sent_call WHERE run_id = $1", &[&sent.run_id]).await.unwrap();
        assert_eq!(count, 2);

        led_by(2).await;
        let why = send(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), Some(&event)).await.unwrap_err().1;
        assert!(why.contains("the 2 a program may send") && why.contains("sends_in_a_row"), "{why}");
        let soon = send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(20), "k", Some(&event)).await;
        assert!(soon.unwrap_err().1.contains("sends_in_a_row"), "seconds away is no pause");
        let later = send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&event)).await.unwrap();
        let counted: i64 = pool.scalar("SELECT in_a_row FROM sent_call WHERE run_id = $1", &[&later.run_id]).await.unwrap();
        assert_eq!(counted, 0, "its run starts from 0");
    }

    /// A dated event waits, the sweep's next look is its date, a second
    /// send under its key replaces it, and once its date came the event is
    /// in its trigger's queue, once.
    #[weft_db_macros::test]
    async fn a_dated_event_waits_is_replaced_by_its_key_and_is_queued_when_its_date_comes(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        signal(&state, project, "t-tick", "tick", None).await;
        let by = run(&state, project, None).await;
        let (first, second, tick) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let date = ahead(7200);
        send_at(&state, project, by, first, &to("followUp"), ahead(3600), "chat-1", Some(&json!({ "chatId": "old" }))).await.unwrap();
        send_at(&state, project, by, second, &to("followUp"), date, "chat-1", Some(&json!({ "chatId": "new" }))).await.unwrap();
        send_at(&state, project, by, tick, &to("tick"), date, "t", None).await.unwrap();
        assert_eq!(crate::parked_drain::next_look(&pool, 0).await.unwrap().0, Some(due_unix(date)), "the first went with its date");
        let waiting = waiting_by_activation(&pool, project).await.unwrap();
        assert_eq!(waiting[&ActivationKey::new("followUp", Owner::Shared)], DatedEvents { count: 1, next_unix: Some(date.timestamp()), due: 0 });

        queue_due(&state).await.unwrap();
        assert!(queued(&state, "t-follow").await.is_empty(), "its date is ahead");
        dates_come(&state).await;
        queue_due(&state).await.unwrap();
        queue_due(&state).await.unwrap();
        assert_eq!(queued(&state, "t-follow").await, [(second, json!({ "chatId": "new" }))]);
        let ticks = queued(&state, "t-tick").await;
        assert_eq!(ticks[0].0, tick);
        let scheduled: DateTime<Utc> = ticks[0].1["scheduledTime"].as_str().unwrap().parse().unwrap();
        assert_eq!(scheduled.timestamp(), date.timestamp(), "the trigger's own event is for the date, whenever it is asked");
        assert!(waiting_by_activation(&pool, project).await.unwrap().is_empty());
    }

    /// An event taken back never goes, even once a look took it to move it.
    /// An instance neither takes back nor replaces what
    /// another sent to a trigger they share.
    #[weft_db_macros::test]
    async fn a_dated_event_is_taken_back_by_whoever_sent_it_and_nobody_else(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let (ada, bob) = (run(&state, project, Some("ada")).await, run(&state, project, Some("bob")).await);
        let event = json!({ "chatId": "c1" });
        for by in [ada, bob] {
            send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&event)).await.unwrap();
        }
        let count = || async { pool.scalar::<i64>("SELECT COUNT(*) FROM dated_send", &[]).await.unwrap() };
        assert_eq!(count().await, 2, "one key, two instances, two events");
        assert!(cancel(&state, project, ada, uuid::Uuid::new_v4(), &to("followUp"), "k").await.unwrap().cancelled);
        assert!(!cancel(&state, project, ada, uuid::Uuid::new_v4(), &to("followUp"), "k").await.unwrap().cancelled);
        assert_eq!(count().await, 1);

        let now = crate::lease::now_unix();
        assert!(!crate::parked_drain::due_now(&pool, now).await.unwrap().dated, "its date is ahead, so the sweep takes nothing");
        dates_come(&state).await;
        assert!(crate::parked_drain::due_now(&pool, now).await.unwrap().dated);
        let taken = take_due(&pool, now).await.unwrap();
        assert_eq!(taken.len(), 1);
        assert!(take_due(&pool, now).await.unwrap().is_empty(), "another look leaves it alone");
        assert_eq!(take_due(&pool, now + TAKEN_SECS).await.unwrap().len(), 1, "a look that died leaves it to the next");
        assert!(cancel(&state, project, bob, uuid::Uuid::new_v4(), &to("followUp"), "k").await.unwrap().cancelled);
        assert_eq!(move_to_queue(&pool, &taken[0], "t-follow", event.clone(), now).await.unwrap(), Moved::Gone);
        assert!(queued(&state, "t-follow").await.is_empty(), "taken back is taken back");
    }

    /// An event leaves the ones that wait for a date as it joins its
    /// trigger's queue, in one write: moved again it goes nowhere, and one
    /// a full queue refuses still waits.
    #[weft_db_macros::test]
    async fn an_event_is_waiting_or_queued_and_never_both(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let event = json!({ "chatId": "c1" });
        send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&event)).await.unwrap();
        dates_come(&state).await;
        let now = crate::lease::now_unix();
        let taken = take_due(&pool, now).await.unwrap().remove(0);
        fill_queue(&state, "t-follow").await;
        assert_eq!(move_to_queue(&pool, &taken, "t-follow", event.clone(), now).await.unwrap(), Moved::Full);
        assert_eq!(dated(&state).await, [taken.fire_id]);
        pool.execute("DELETE FROM parked_fire", &[]).await.unwrap();
        assert_eq!(move_to_queue(&pool, &taken, "t-follow", event.clone(), now).await.unwrap(), Moved::Queued);
        assert!(dated(&state).await.is_empty());
        // Its worker took it off its queue: another look at it starts nothing.
        pool.execute("DELETE FROM parked_fire", &[]).await.unwrap();
        assert_eq!(move_to_queue(&pool, &taken, "t-follow", event.clone(), now).await.unwrap(), Moved::Gone);
        assert!(queued(&state, "t-follow").await.is_empty());
    }

    /// Queue as many events on `token` as it may hold.
    async fn fill_queue(state: &DispatcherState, token: &str) {
        state
            .pg_pool
            .execute(
                "INSERT INTO parked_fire (token, fire_id, payload, not_before, is_resume) \
                 SELECT $1, gen_random_uuid(), '{}', 9999999999, FALSE FROM generate_series(1, $2::bigint)",
                &[&token, &weft_task_store::parked_fires::MAX_PARKED_ENTRY_FIRES],
            )
            .await
            .unwrap();
    }

    /// The events waiting for a date.
    async fn dated(state: &DispatcherState) -> Vec<uuid::Uuid> {
        state.pg_pool.scalars("SELECT fire_id FROM dated_send ORDER BY at_ms", &[]).await.unwrap()
    }

    /// What `weft status` tells of the dated events of `followUp`, shared.
    async fn lost(state: &DispatcherState, project: uuid::Uuid) -> Option<DatedDropped> {
        lost_by_activation(&state.pg_pool, project).await.unwrap().remove(&ActivationKey::new("followUp", Owner::Shared))
    }

    /// Turn `key` on, as an activation that lands does.
    async fn turn_on(state: &DispatcherState, project: uuid::Uuid, key: ActivationKey) {
        use crate::activation_store::{ActivationLifecycle, Claimant};
        let setup = uuid::Uuid::new_v4();
        let begun = state.activations.try_begin_activating(project, &[key], setup, None, Claimant::Anyone, uuid::Uuid::new_v4()).await.unwrap();
        assert!(begun.is_ok());
        state.activations.end_activating(project, setup, &ActivationLifecycle::active(), false, None).await.unwrap().expect("owned");
    }

    /// Have every activation be down, refusing, `with` what took it down.
    async fn turn_off(state: &DispatcherState, with: Option<&str>) {
        state
            .pg_pool
            .execute("UPDATE trigger_activation SET status = 'inactive', accepting_fires = FALSE, went_down_with = $1", &[&with])
            .await
            .unwrap();
    }

    /// A call made again is answered from what it did the first time, once
    /// its event is long gone from the queue and its trigger is off: a fast
    /// run it started has no record anywhere else.
    #[weft_db_macros::test]
    async fn a_call_made_again_sends_nothing_more(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let call = uuid::Uuid::new_v4();
        let event = json!({ "chatId": "c1" });
        let first = send(&state, project, by, call, &to("followUp"), Some(&event)).await.unwrap();
        assert_eq!(queued(&state, "t-follow").await.len(), 1);
        pool.execute("DELETE FROM parked_fire", &[]).await.unwrap();
        assert_eq!(send(&state, project, by, call, &to("followUp"), Some(&event)).await.unwrap(), first);
        assert!(queued(&state, "t-follow").await.is_empty(), "the same call is the same event");
        pool.execute("DELETE FROM signal", &[]).await.unwrap();
        assert_eq!(send(&state, project, by, call, &to("followUp"), Some(&event)).await.unwrap(), first);
    }

    /// Of the calls under one key the last one made wins: an earlier one
    /// made again neither replaces its event nor brings back one that was
    /// taken back, and a cancel made again takes nothing newer.
    #[weft_db_macros::test]
    async fn a_call_made_again_never_wins_over_a_later_one(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let (a, b, c, d) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let event = json!({ "chatId": "c1" });
        let date = ahead(3600);
        let keep = |call: uuid::Uuid| {
            let (state, event) = (&state, &event);
            async move { send_at(state, project, by, call, &to("followUp"), date, "k", Some(event)).await.unwrap() }
        };
        keep(a).await;
        keep(b).await;
        keep(a).await;
        assert_eq!(dated(&state).await, [b]);
        assert!(cancel(&state, project, by, c, &to("followUp"), "k").await.unwrap().cancelled);
        keep(b).await;
        assert!(dated(&state).await.is_empty(), "taken back, it does not come back");
        keep(d).await;
        assert!(cancel(&state, project, by, c, &to("followUp"), "k").await.unwrap().cancelled, "what it found the first time");
        assert_eq!(dated(&state).await, [d]);
        // Two calls at once: the one carried out first writes last.
        pool.execute("UPDATE dated_send SET sent_ms = sent_ms + 3600000", &[]).await.unwrap();
        keep(uuid::Uuid::new_v4()).await;
        assert_eq!(dated(&state).await, [d]);
    }

    /// A date already past replaces the event waiting under its key only
    /// once the new one is taken, and never one a later call sent.
    #[weft_db_macros::test]
    async fn a_past_date_drops_the_waiting_event_once_the_new_one_is_in(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let event = json!({ "chatId": "c1" });
        let (waiting, past, later) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let send_for = |call: uuid::Uuid, secs: i64| {
            let (state, event) = (&state, &event);
            async move { send_at(state, project, by, call, &to("followUp"), ahead(secs), "k", Some(event)).await }
        };
        send_for(waiting, 3600).await.unwrap();
        fill_queue(&state, "t-follow").await;
        let why = send_for(past, -5).await.unwrap_err().1;
        assert!(why.contains("queue of trigger 'followUp' is full"), "{why}");
        assert_eq!(dated(&state).await, [waiting], "nothing took its place");
        pool.execute("DELETE FROM parked_fire", &[]).await.unwrap();
        send_for(past, -5).await.unwrap();
        assert!(dated(&state).await.is_empty());
        send_for(later, 3600).await.unwrap();
        send_for(past, -5).await.unwrap();
        assert_eq!(dated(&state).await, [later]);
        assert_eq!(queued(&state, "t-follow").await.len(), 1);
    }

    /// An event due while weft has its trigger down waits with nothing
    /// booked for it, and goes once the trigger is on. One due while a
    /// person has it off is dropped, which is told until a person turns the
    /// trigger on or off: one that came on by itself had nobody read it.
    #[weft_db_macros::test]
    async fn an_event_due_during_maintenance_waits_for_its_trigger(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let shared = || ActivationKey::new("followUp", Owner::Shared);
        turn_on(&state, project, shared()).await;
        let by = run(&state, project, None).await;
        let event = json!({ "chatId": "c1" });
        let remind = || async {
            let call = uuid::Uuid::new_v4();
            send_at(&state, project, by, call, &to("followUp"), ahead(3600), "k", Some(&event)).await.unwrap();
            dates_come(&state).await;
            call
        };
        let call = remind().await;
        turn_off(&state, Some("maintenance")).await;
        queue_due(&state).await.unwrap();
        assert_eq!(dated(&state).await, [call]);
        assert_eq!(crate::parked_drain::next_look(&pool, 0).await.unwrap().0, None, "nothing wakes the install for it");
        assert_eq!(waiting_by_activation(&pool, project).await.unwrap()[&shared()].describe(), "1 dated event waiting for the trigger to be back");
        // The activation that lands tells the sweep in its own transaction.
        let mut conn = pool.get().await.unwrap();
        let tx = conn.transaction().await.unwrap();
        tx.execute("DELETE FROM weft_announcement", &[]).await.unwrap();
        release_in(&tx, project, &[shared()]).await.unwrap();
        let told: Vec<String> = tx.scalars("SELECT payload FROM weft_announcement", &[]).await.unwrap();
        assert_eq!(told, [crate::parked_drain::TURN_STAMPED]);
        drop(tx);
        drop(conn);
        turn_on(&state, project, shared()).await;
        let now = crate::lease::now_unix();
        assert!(crate::parked_drain::due_now(&pool, now).await.unwrap().dated);
        queue_due(&state).await.unwrap();
        assert_eq!(queued(&state, "t-follow").await, [(call, event.clone())]);
        assert_eq!(lost(&state, project).await, None);

        for n in 1..=2 {
            remind().await;
            turn_off(&state, None).await;
            queue_due(&state).await.unwrap();
            assert!(dated(&state).await.is_empty());
            let told = lost(&state, project).await.expect("told");
            assert_eq!(told.count, n);
            assert!(told.why.contains("trigger 'followUp' was off"), "{told:?}");
            // On again without landing, for the next send.
            pool.execute("UPDATE trigger_activation SET status = 'active', accepting_fires = TRUE", &[]).await.unwrap();
        }
        // Off the way maintenance has it, then back.
        turn_off(&state, Some("maintenance")).await;
        turn_on(&state, project, shared()).await;
        assert_eq!(lost(&state, project).await.expect("still told").count, 2);

        let scope = weft_core::activation::ActivationScope::shared();
        let dropped_at = lost(&state, project).await.unwrap().last_unix;
        seen(&pool, project, &scope, dropped_at).await;
        assert!(lost(&state, project).await.is_some(), "what may have been dropped since the person asked stays");
        pool.execute("UPDATE dated_lost SET last_unix = 1", &[]).await.unwrap();
        let asks = weft_core::deactivation::DeactivateRequest { scope, choice: PERSONS_DOWN.choice() };
        // The rig's listener has no place to give for it.
        pool.execute("DELETE FROM signal", &[]).await.unwrap();
        let person = crate::actions::Actor::Operator { tenant: crate::tenant::TenantId(TENANT.into()) };
        crate::actions::triggers::deactivate(&state, &person, project, &asks, weft_core::StopSelf::Keep).await.map_err(|_| "refused").unwrap();
        assert_eq!(lost(&state, project).await, None, "a person's own deactivate clears it");
    }

    /// A deactivate whose door refuses, with what is held kept.
    const PERSONS_DOWN: weft_core::take_down::TakeDown = weft_core::take_down::TakeDown {
        door: weft_core::take_down::Door::Refuse,
        door_for_minutes: None,
        held: weft_core::take_down::Held::Keep,
        running: weft_core::take_down::Running::Wait,
    };

    /// `followUp` with one event, whose date came while it was down `with`
    /// what took it down, and which a look has settled.
    async fn due_while_down(pool: &Pool, with: Option<&str>) -> (DispatcherState, uuid::Uuid, uuid::Uuid) {
        let state = dispatcher(pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        turn_on(&state, project, ActivationKey::new("followUp", Owner::Shared)).await;
        let by = run(&state, project, None).await;
        let call = uuid::Uuid::new_v4();
        send_at(&state, project, by, call, &to("followUp"), ahead(3600), "k", Some(&json!({ "chatId": "c1" }))).await.unwrap();
        dates_come(&state).await;
        turn_off(&state, with).await;
        (state, project, call)
    }

    /// A person has the trigger hold what arrives between the moment its
    /// door was read as refusing and the moment the event would be dropped:
    /// the event stays, and its next look queues it.
    #[weft_db_macros::test]
    async fn a_door_that_holds_since_the_look_drops_nothing(pool: Pool) {
        let (state, project, call) = due_while_down(&pool, None).await;
        let now = crate::lease::now_unix();
        let event = take_due(&pool, now).await.unwrap().pop().expect("due");
        let Road::Off(why) = road_of(&state, &event).await.unwrap() else { panic!("its door refuses") };
        pool.execute("UPDATE trigger_activation SET accepting_fires = TRUE", &[]).await.unwrap();
        assert_eq!(when_off(&state, &event, &why, now).await.unwrap(), Off::Takes);
        assert_eq!(lost(&state, project).await, None);
        assert_eq!(dated(&state).await.len(), 1);
        pool.execute("UPDATE dated_send SET look_unix = 0", &[]).await.unwrap();
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty());
        let queued: i64 = pool.scalar("SELECT COUNT(*) FROM parked_fire WHERE fire_id = $1", &[&call]).await.unwrap();
        assert_eq!(queued, 1);
    }

    /// Whether the event `call` waits with no look booked.
    async fn waits_for_its_trigger(state: &DispatcherState, call: uuid::Uuid) -> bool {
        let look: Option<Option<i64>> = state.pg_pool.scalar_opt("SELECT look_unix FROM dated_send WHERE fire_id = $1", &[&call]).await.unwrap();
        look == Some(None)
    }

    /// An event waiting for its trigger to be back, which a person then
    /// turns off themself, is dropped and told: nothing brings it back.
    #[weft_db_macros::test]
    async fn a_person_turning_off_what_maintenance_took_down_drops_what_waited(pool: Pool) {
        let (state, project, call) = due_while_down(&pool, Some("maintenance")).await;
        queue_due(&state).await.unwrap();
        assert!(waits_for_its_trigger(&state, call).await);
        let scope = ActivationScope::shared();
        // The rig's listener has no place to give for it.
        pool.execute("DELETE FROM signal", &[]).await.unwrap();
        crate::api::project::deactivate_scope(&state, project, &scope, &PERSONS_DOWN, crate::take_down::TakeDownAsker::Outside).await.unwrap();
        assert!(crate::parked_drain::due_now(&pool, crate::lease::now_unix()).await.unwrap().dated, "looked at now");
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty());
        assert_eq!(lost(&state, project).await.expect("told").count, 1);
    }

    /// The lift forgetting a trigger, and an instance's activation ending
    /// with its row gone, each have what waited looked at again.
    #[weft_db_macros::test]
    async fn an_event_never_waits_on_a_mark_that_is_gone(pool: Pool) {
        use crate::activation_store::Claimant;
        let (state, project, call) = due_while_down(&pool, Some("maintenance")).await;
        queue_due(&state).await.unwrap();
        assert!(waits_for_its_trigger(&state, call).await);
        crate::maintenance::forget_marks(&pool, project, None, &["followUp".into()]).await.unwrap();
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty(), "the lift has nothing to bring back");

        let project = project_whose(&state, json!({}), Some(weft_core::instance::PerInstance::Marked)).await;
        let ada = InstanceId::new("ada").unwrap();
        let adas = ActivationKey::new("followUp", Owner::from_instance(Some(ada)));
        signal(&state, project, "t-ada", "followUp", Some("ada")).await;
        turn_on(&state, project, adas.clone()).await;
        let by = run(&state, project, Some("ada")).await;
        let hers = uuid::Uuid::new_v4();
        send_at(&state, project, by, hers, &to("followUp"), ahead(3600), "k", Some(&json!({ "chatId": "c1" }))).await.unwrap();
        dates_come(&state).await;
        turn_off(&state, Some("maintenance")).await;
        queue_due(&state).await.unwrap();
        assert!(waits_for_its_trigger(&state, hers).await);
        let setup = uuid::Uuid::new_v4();
        assert!(state.activations.try_begin_activating(project, &[adas], setup, None, Claimant::Anyone, uuid::Uuid::new_v4()).await.unwrap().is_ok());
        state.activations.end_unfinished(project, setup).await.unwrap().expect("owned");
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty(), "her row went, and its mark with it");
    }

    /// A mark on a trigger the program no longer has brings nothing back.
    #[weft_db_macros::test]
    async fn an_event_for_a_trigger_the_program_lost_is_dropped(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        let gone = ActivationKey::new("old", Owner::Shared);
        turn_on(&state, project, gone.clone()).await;
        turn_off(&state, Some("infra")).await;
        let by = run(&state, project, None).await;
        let event = Dated {
            project,
            trigger: "old".into(),
            instance: None,
            sender: None,
            key: "k".into(),
            at: Utc::now(),
            payload: Some(json!({})),
            fire_id: uuid::Uuid::new_v4(),
            failing_since: None,
        };
        assert_eq!(keep_dated(&pool, &event, by, 0, None).await.unwrap(), Kept::Waits);
        dates_come(&state).await;
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty());
        assert!(lost_by_activation(&pool, project).await.unwrap().contains_key(&gone));
    }

    /// An event waiting for its trigger to be back waits no more once a
    /// build without that trigger is registered.
    #[weft_db_macros::test]
    async fn a_build_without_the_trigger_drops_what_waited_for_it(pool: Pool) {
        let (state, project, call) = due_while_down(&pool, Some("infra")).await;
        queue_due(&state).await.unwrap();
        assert!(waits_for_its_trigger(&state, call).await);
        let program = json!({ "id": project, "nodes": [], "edges": [], "groups": [] });
        state
            .projects
            .register_with_hashes(serde_json::from_value(program).unwrap(), "db-rig", "", TENANT, Some("bin-B"), Some("def-2"), None, None, None, None, None, None)
            .await
            .unwrap();
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty());
        assert_eq!(lost(&state, project).await.expect("told").count, 1);
    }

    /// A person's activate has the events dropped before told no more, for
    /// a trigger that is on already too.
    #[weft_db_macros::test]
    async fn a_persons_activate_clears_what_was_dropped(pool: Pool) {
        let (state, project, _) = due_while_down(&pool, None).await;
        queue_due(&state).await.unwrap();
        assert_eq!(lost(&state, project).await.expect("told").count, 1);
        pool.execute("UPDATE dated_lost SET last_unix = 1", &[]).await.unwrap();
        pool.execute("UPDATE trigger_activation SET status = 'active', accepting_fires = TRUE", &[]).await.unwrap();
        let person = crate::actions::Actor::Operator { tenant: crate::tenant::TenantId(TENANT.into()) };
        let scope = ActivationScope { triggers: vec!["followUp".into()], ..ActivationScope::shared() };
        let asks = weft_core::activation::ActivateRequest { scope, ..Default::default() };
        let task = crate::actions::triggers::begin_activate(&state, &person, project, asks).await.unwrap().task;
        let store = std::sync::Arc::new(weft_task_store::PostgresTaskStoreClient::new(pool.clone(), state.signals.clone()).unwrap());
        let picker = weft_task_store::dispatcher_picker_loop(store, state.clone(), crate::app::task_registry(), "disp".into(), state.stopping.clone());
        (picker.drain)().await.unwrap();
        let ended = weft_task_store::terminal::wait_for_terminal_in_project(&pool, &state.signals, task, project, std::time::Duration::from_secs(20)).await.unwrap();
        assert_eq!(lost(&state, project).await, None, "{:?}", ended.map(|ended| ended.result));
    }

    /// An event waits for a resync only when that resync took its trigger
    /// down and has yet to bring it back, and no longer than the resync:
    /// one given up, or ended without the trigger, has it dropped.
    #[weft_db_macros::test]
    async fn an_event_waits_for_a_resync_only_while_it_brings_its_trigger_back(pool: Pool) {
        use crate::task_kinds::resync::ResyncOwner;
        let (state, project, call) = due_while_down(&pool, None).await;
        let resyncing = |down: &[&str]| {
            let pool = &pool;
            let down: Vec<String> = down.iter().map(|t| t.to_string()).collect();
            async move {
                let unreadable = crate::task_kinds::resync::UnreadablePlan { error: String::new(), document: Value::Null, version: ResyncPlan::STORED.version() };
                let plan = ResyncPlan {
                    owners: vec![ResyncOwner { owner: Owner::Shared, on: down.clone(), down, tried: None }],
                    given_up: None,
                    ..ResyncPlan::given_up_unreadable(unreadable, 0)
                };
                let sql = format!("UPDATE project SET transition = 'resyncing', {} WHERE id = $1", ResyncPlan::ROW);
                assert_eq!(plan.row_write(pool, project, &sql, &[]).await.unwrap(), 1);
                plan
            }
        };
        resyncing(&["followUp"]).await;
        queue_due(&state).await.unwrap();
        assert!(waits_for_its_trigger(&state, call).await);
        state.projects.give_up_resync(project).await.unwrap().expect("under way");
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty(), "given up, it brings nothing back");

        let by = run(&state, project, None).await;
        let remind = || async {
            let call = uuid::Uuid::new_v4();
            send_on_an_open_door(&state, project, by, call).await;
            call
        };
        let second = remind().await;
        let plan = resyncing(&["followUp"]).await;
        queue_due(&state).await.unwrap();
        assert!(waits_for_its_trigger(&state, second).await);
        assert!(state.projects.end_resync(project, plan.driver).await.unwrap());
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty(), "it ended with the trigger still off");

        remind().await;
        resyncing(&["tick"]).await;
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty(), "this resync never had it");
        assert_eq!(lost(&state, project).await.expect("told").count, 3);

        // An activation that failed as the resync turned it on took its row
        // with it: the resync tries again.
        let last = remind().await;
        resyncing(&["followUp"]).await;
        pool.execute("DELETE FROM trigger_activation", &[]).await.unwrap();
        pool.execute("DELETE FROM signal", &[]).await.unwrap();
        queue_due(&state).await.unwrap();
        assert!(waits_for_its_trigger(&state, last).await);
    }

    /// A resync that shut the door of `followUp`, which the program no
    /// longer has, to look at what it holds: the event waiting for it is
    /// held work and stays for the door to open again, and one sent
    /// meanwhile fails, saying why. An event for a trigger whose door
    /// refused before the resync holds nothing up.
    #[weft_db_macros::test]
    async fn a_resync_that_shuts_a_door_keeps_what_waits_behind_it(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let shared = ActivationKey::new("followUp", Owner::Shared);
        turn_on(&state, project, shared.clone()).await;
        let by = run(&state, project, None).await;
        let call = uuid::Uuid::new_v4();
        send_at(&state, project, by, call, &to("followUp"), ahead(3600), "k", Some(&json!({ "chatId": "c1" }))).await.unwrap();
        let held = || async { held_for_gone(&state, project).await.unwrap().get(&shared).copied() };
        let looks = || async {
            let unreadable = crate::task_kinds::resync::UnreadablePlan { error: String::new(), document: Value::Null, version: ResyncPlan::STORED.version() };
            let plan = ResyncPlan { given_up: None, nothing_down: true, ..ResyncPlan::given_up_unreadable(unreadable, 0) };
            let sql = format!("UPDATE project SET transition = 'resyncing', {} WHERE id = $1", ResyncPlan::ROW);
            assert_eq!(plan.row_write(&pool, project, &sql, &[]).await.unwrap(), 1);
            state.activations.shut_doors(project, std::slice::from_ref(&shared), plan.driver).await.unwrap().expect("its own to shut");
        };
        looks().await;
        assert_eq!(held().await, Some(1));
        dates_come(&state).await;
        queue_due(&state).await.unwrap();
        assert!(waits_for_its_trigger(&state, call).await);
        let (status, _) = send(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), Some(&json!({ "chatId": "c1" }))).await.unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);
        state.projects.give_up_resync(project).await.unwrap().expect("under way");

        turn_off(&state, None).await;
        assert_eq!(held().await, None, "it is dropped on its date whatever is done");
        looks().await;
        assert_eq!(held().await, None, "its door refused before the resync shut it");
    }

    /// Send `followUp` an event under `call` whose date then comes, with
    /// the trigger on for the send alone.
    async fn send_on_an_open_door(state: &DispatcherState, project: uuid::Uuid, by: RunId, call: uuid::Uuid) {
        state.pg_pool.execute("UPDATE trigger_activation SET status = 'active', accepting_fires = TRUE", &[]).await.unwrap();
        send_at(state, project, by, call, &to("followUp"), ahead(3600), "k", Some(&json!({ "chatId": "c1" }))).await.unwrap();
        dates_come(state).await;
        turn_off(state, None).await;
    }

    /// A run that never ends keeps the records of its last days alone: each
    /// send deletes a few past their time, and none before it.
    #[weft_db_macros::test]
    async fn a_long_runs_old_records_go_while_it_still_sends(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        let by = run(&state, project, None).await;
        let record = |call: uuid::Uuid| {
            let pool = &pool;
            async move { record_call(pool, project, by, call, 1, true).await.unwrap() }
        };
        for _ in 0..30 {
            record(uuid::Uuid::new_v4()).await;
        }
        pool.execute("UPDATE sent_call SET sent_ms = sent_ms - $1", &[&(RECORD_KEPT_SECS * 1000 + 1000)]).await.unwrap();
        let recent = uuid::Uuid::new_v4();
        record(recent).await;
        pool.execute("UPDATE sent_call SET sent_ms = sent_ms - $2 WHERE run_id = $1", &[&run_of_fire(recent), &(RECORD_KEPT_SECS * 1000 - 60_000)]).await.unwrap();
        let count = || async { pool.scalar::<i64>("SELECT COUNT(*) FROM sent_call", &[]).await.unwrap() };
        assert_eq!(count().await, 30 - RECORDS_DELETED + 1);
        record(uuid::Uuid::new_v4()).await;
        assert_eq!(count().await, 2, "only the two of the last days are left");
        assert_eq!(record(recent).await, Recorded::Before, "a call made again still finds its record");
    }

    /// A send whose answer was lost before it was written down is answered
    /// from its event still in the trigger's queue, and written down then.
    #[weft_db_macros::test]
    async fn a_send_made_again_finds_its_event_in_the_queue(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let call = uuid::Uuid::new_v4();
        let event = json!({ "chatId": "c1" });
        send(&state, project, by, call, &to("followUp"), Some(&event)).await.unwrap();
        pool.execute("UPDATE sent_call SET done = FALSE", &[]).await.unwrap();
        // Handed over again, it would be refused.
        pool.execute("UPDATE signal SET surface_kind = 'public_entry'", &[]).await.unwrap();
        assert_eq!(send(&state, project, by, call, &to("followUp"), Some(&event)).await.unwrap().run_id, run_of_fire(call));
        assert!(pool.scalar::<bool>("SELECT done FROM sent_call", &[]).await.unwrap());
        assert_eq!(queued(&state, "t-follow").await.len(), 1);
    }

    /// A run being cancelled sends nothing more, and one cancelled while
    /// its event was on its way has it taken off the queue.
    #[weft_db_macros::test]
    async fn a_run_being_cancelled_sends_nothing_more(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let event = json!({ "chatId": "c1" });
        let under_way = uuid::Uuid::new_v4();
        send(&state, project, by, under_way, &to("followUp"), Some(&event)).await.unwrap();
        pool.execute("UPDATE sent_call SET done = FALSE", &[]).await.unwrap();
        pool.execute("UPDATE run SET cancel_requested = '\"user\"' WHERE run_id = $1", &[&by]).await.unwrap();
        let why = taken(&state, project, by, under_way, None).await.unwrap_err().1;
        assert!(why.contains("is being cancelled, so it sends no more events"), "{why}");
        assert!(queued(&state, "t-follow").await.is_empty());

        let refused = send(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), Some(&event)).await.unwrap_err().1;
        assert!(refused.contains("is being cancelled"), "{refused}");
        let refused = send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&event)).await.unwrap_err().1;
        assert!(refused.contains("is being cancelled"), "{refused}");
        assert!(queued(&state, "t-follow").await.is_empty() && dated(&state).await.is_empty());
    }

    /// Wiping an instance finds what its runs sent in the queue of a
    /// trigger it shares with others too, dated once or not.
    #[weft_db_macros::test]
    async fn forgetting_an_instances_sends_empties_the_shared_queues_of_them(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let event = json!({ "chatId": "c1" });
        let bobs = uuid::Uuid::new_v4();
        let (ada, bob) = (run(&state, project, Some("ada")).await, run(&state, project, Some("bob")).await);
        send(&state, project, ada, uuid::Uuid::new_v4(), &to("followUp"), Some(&event)).await.unwrap();
        send(&state, project, bob, bobs, &to("followUp"), Some(&event)).await.unwrap();
        send_at(&state, project, ada, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&event)).await.unwrap();
        dates_come(&state).await;
        let moved = take_due(&pool, crate::lease::now_unix()).await.unwrap().remove(0);
        assert_eq!(move_to_queue(&pool, &moved, "t-follow", event.clone(), 0).await.unwrap(), Moved::Queued);
        let ada = InstanceId::new("ada").unwrap();
        let head = weft_task_store::parked_fires::take_head_now(&pool, "t-follow").await.unwrap().expect("a head");
        assert_eq!(head.waiting.sender_instance.as_ref(), Some(&ada), "a hand-over from the queue says whose it is");
        assert_eq!(queued(&state, "t-follow").await.len(), 3);
        assert_eq!(forget(&state, project, &ada).await.unwrap().forgotten, 2);
        assert_eq!(queued(&state, "t-follow").await, [(bobs, event)]);
    }

    /// An event that cannot be moved is tried for a day from the first try
    /// that failed, whatever the reason, then dropped, naming the last.
    #[weft_db_macros::test]
    async fn an_event_that_cannot_be_moved_is_given_up_on_after_a_day(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        signal(&state, project, "t-tick", "tick", None).await;
        let by = run(&state, project, None).await;
        let call = uuid::Uuid::new_v4();
        send_at(&state, project, by, call, &to("followUp"), ahead(3600), "k", Some(&json!({ "chatId": "c1" }))).await.unwrap();
        // Its trigger's program cannot be read.
        pool.execute("UPDATE signal SET program_json = replace(program_json::text, 'def-1', 'def-gone')::jsonb WHERE token = 't-follow'", &[]).await.unwrap();
        dates_come(&state).await;
        queue_due(&state).await.unwrap();
        assert_eq!(dated(&state).await, [call]);
        let since: Option<i64> = pool.scalar("SELECT failing_since FROM dated_send", &[]).await.unwrap();
        assert!(since.is_some());
        pool.execute("UPDATE dated_send SET failing_since = failing_since - 86400, look_unix = 0", &[]).await.unwrap();
        queue_due(&state).await.unwrap();
        assert!(dated(&state).await.is_empty());
        let told = lost(&state, project).await.expect("told");
        assert!(told.why.contains("for a day: ") && told.why.contains("def-gone"), "{told:?}");

        // No answer in the time a look has is a try that failed.
        let tick = uuid::Uuid::new_v4();
        send_at(&state, project, by, tick, &to("tick"), ahead(3600), "k", None).await.unwrap();
        dates_come(&state).await;
        queue_due_by(&state, tokio::time::Instant::now()).await.unwrap();
        assert_eq!(dated(&state).await, [tick]);
        queue_due(&state).await.unwrap();
        assert_eq!(dated(&state).await, [tick], "looked at again later, not at once");
    }

    /// A trigger keeps as many dated events waiting as the program allows,
    /// one that replaces another aside, and the refusal names the lever.
    #[weft_db_macros::test]
    async fn dated_events_past_the_programs_limit_are_refused(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project_with(&state, json!({ "datedEventsWaiting": 2 })).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let event = json!({ "chatId": "c1" });
        let remind = |key: &'static str| {
            let (state, event) = (&state, &event);
            async move { send_at(state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), key, Some(event)).await }
        };
        remind("a").await.unwrap();
        remind("b").await.unwrap();
        remind("b").await.expect("it replaces one");
        let (status, why) = remind("c").await.unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(why.contains("already has the 2 dated events waiting it may have") && why.contains("`dated_events_waiting` under `[triggers]`"), "{why}");
        assert_eq!(dated(&state).await.len(), 2);

        // Over the limit (it was lowered), one that replaces another is
        // still taken.
        wait_too(&state, project, 5).await;
        remind("b").await.expect("it replaces one");
        remind("c").await.unwrap_err();
    }

    /// Have `n` more events wait for `followUp`.
    async fn wait_too(state: &DispatcherState, project: uuid::Uuid, n: i64) {
        state
            .pg_pool
            .execute(
                "INSERT INTO dated_send (project_id, trigger, instance_id, sender_instance_id, key, at_ms, sent_ms, look_unix, fire_id) \
                 SELECT $1, 'followUp', '', '', gen_random_uuid()::text, 9999999999999, 1, 9999999999, gen_random_uuid() FROM generate_series(1, $2::bigint)",
                &[&project, &n],
            )
            .await
            .unwrap();
    }

    /// A large limit is held from a sample: nothing is refused up to it,
    /// and everything is well past it.
    #[weft_db_macros::test]
    async fn a_large_limit_is_held_without_counting_every_event(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project_with(&state, json!({ "datedEventsWaiting": 10_000 })).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        let event = json!({ "chatId": "c1" });
        let remind = |key: String| {
            let (state, event) = (&state, &event);
            async move { send_at(state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), &key, Some(event)).await }
        };
        wait_too(&state, project, 9_900).await;
        for n in 0..20 {
            remind(format!("under-{n}")).await.expect("under the limit");
        }
        wait_too(&state, project, 6_000).await;
        for n in 0..20 {
            let (_, why) = remind(format!("over-{n}")).await.unwrap_err();
            assert!(why.contains("already has the 10000 dated events waiting it may have"), "{why}");
        }
    }

    /// Wiping an instance drops the events its runs sent a trigger it
    /// shares with others, and theirs stay.
    #[weft_db_macros::test]
    async fn forgetting_an_instances_sends_drops_what_it_sent_to_a_shared_trigger(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        for who in ["ada", "bob"] {
            let by = run(&state, project, Some(who)).await;
            send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&json!({ "chatId": who }))).await.unwrap();
        }
        let (ada, bob) = (InstanceId::new("ada").unwrap(), InstanceId::new("bob").unwrap());
        let mut held = waiting_by_instance(&pool, project).await.unwrap();
        held.sort();
        assert_eq!(held, [(ada.clone(), 1), (bob.clone(), 1)]);
        assert_eq!(forget(&state, project, &ada).await.unwrap().forgotten, 1);
        assert_eq!(waiting_by_instance(&pool, project).await.unwrap(), [(bob, 1)]);
    }

    /// Turning a trigger on with what it holds dropped drops its dated
    /// events, as turning it off that way does.
    #[weft_db_macros::test]
    async fn activating_with_held_drop_drops_the_dated_events(pool: Pool) {
        use crate::activation_store::Claimant;
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let by = run(&state, project, None).await;
        send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&json!({ "chatId": "c" }))).await.unwrap();
        let (keys, setup) = ([ActivationKey::new("followUp", Owner::Shared)], uuid::Uuid::new_v4());
        assert!(state.activations.try_begin_activating(project, &keys, setup, None, Claimant::Anyone, uuid::Uuid::new_v4()).await.unwrap().is_ok());
        crate::api::project::drop_held(&state, project, &keys, setup, false).await.unwrap();
        assert_eq!(dated(&state).await.len(), 1, "kept unless it was asked for");
        crate::api::project::drop_held(&state, project, &keys, setup, true).await.unwrap();
        assert!(dated(&state).await.is_empty());
    }

    /// A trigger with no activation still has what was dropped for it
    /// cleared by a take-down that drops what it holds.
    #[weft_db_macros::test]
    async fn a_take_down_clears_what_a_trigger_never_on_lost(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        pool.execute("INSERT INTO dated_lost (project_id, trigger, instance_id, count, last_unix, why) VALUES ($1, 'followUp', '', 1, 1, 'w')", &[&project])
            .await
            .unwrap();
        let scope = weft_core::activation::ActivationScope { triggers: vec!["followUp".into()], instances: weft_core::instance::InstanceTarget::Shared };
        let down = weft_core::take_down::TakeDown::REMOVE;
        crate::api::project::deactivate_scope(&state, project, &scope, &down, crate::take_down::TakeDownAsker::Outside).await.unwrap();
        assert_eq!(lost(&state, project).await, None);
    }

    /// An instance's events forgotten while a take-down drops what the same
    /// triggers hold: one waits for the other, and both go through.
    #[weft_db_macros::test]
    async fn forgetting_an_instances_sends_waits_for_a_take_down_rather_than_deadlock(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-follow", "followUp", None).await;
        let event = json!({ "chatId": "c1" });
        let by = run(&state, project, Some("ada")).await;
        send(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), Some(&event)).await.unwrap();
        send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&event)).await.unwrap();
        pool.execute("INSERT INTO dated_lost (project_id, trigger, instance_id, count, last_unix, why) VALUES ($1, 'followUp', 'ada', 1, 1, 'w')", &[&project])
            .await
            .unwrap();
        let waiting = |sessions: i64| {
            let pool = pool.clone();
            async move {
                let all_wait = async {
                    while pool
                        .scalar::<i64>("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'", &[])
                        .await
                        .unwrap()
                        < sessions
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                };
                tokio::time::timeout(std::time::Duration::from_secs(20), all_wait).await.expect("it waits on a lock");
            }
        };

        // The signal held here stops the forgetting half way.
        let mut conn = pool.get().await.unwrap();
        let held = conn.transaction().await.unwrap();
        held.execute("SELECT 1 FROM signal WHERE token = 't-follow' FOR UPDATE", &[]).await.unwrap();
        let ada = InstanceId::new("ada").unwrap();
        let forgetting = tokio::spawn({
            let (pool, ada) = (pool.clone(), ada.clone());
            async move { forget_in(&pool, project, &ada).await }
        });
        waiting(1).await;
        let dropping = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut conn = pool.get().await?;
                let tx = conn.transaction().await?;
                drop_dated(&tx, project, &[ActivationKey::new("followUp", Owner::Shared), ActivationKey::new("followUp", Owner::Instance(ada))]).await?;
                tx.commit().await?;
                anyhow::Ok(())
            }
        });
        waiting(2).await;
        held.rollback().await.unwrap();
        assert_eq!(forgetting.await.unwrap().unwrap().0, 2, "the queued event and the dated one");
        dropping.await.unwrap().unwrap();
        assert!(dated(&state).await.is_empty() && queued(&state, "t-follow").await.is_empty());
        assert_eq!(pool.scalar::<i64>("SELECT count(*) FROM dated_lost", &[]).await.unwrap(), 0);
    }

    /// A run of an instance reaches its own copy; a run of none has to
    /// say whose. A trigger off when the date comes takes nothing, and
    /// the event goes.
    #[weft_db_macros::test]
    async fn an_instances_run_sends_to_its_own_copy(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-ada", "followUp", Some("ada")).await;
        signal(&state, project, "t-bob", "followUp", Some("bob")).await;
        let event = json!({ "chatId": "c1" });
        let ada = run(&state, project, Some("ada")).await;
        send(&state, project, ada, uuid::Uuid::new_v4(), &to("followUp"), Some(&event)).await.unwrap();
        assert_eq!((queued(&state, "t-ada").await.len(), queued(&state, "t-bob").await.len()), (1, 0));
        let bobs = SendTo { instance: Some(InstanceId::new("bob").unwrap()), ..to("followUp") };
        assert_eq!(send(&state, project, ada, uuid::Uuid::new_v4(), &bobs, Some(&event)).await.unwrap_err().0, StatusCode::FORBIDDEN);
        let nobodys = run(&state, project, None).await;
        send_at(&state, project, nobodys, uuid::Uuid::new_v4(), &bobs, ahead(3600), "k", Some(&event)).await.unwrap();
        pool.execute("DELETE FROM signal WHERE token = 't-bob'", &[]).await.unwrap();
        dates_come(&state).await;
        queue_due(&state).await.unwrap();
        assert_eq!(pool.scalar::<i64>("SELECT COUNT(*) FROM dated_send", &[]).await.unwrap(), 0);
        let lost = lost_by_activation(&pool, project).await.unwrap();
        assert_eq!(lost.keys().next(), Some(&ActivationKey::new("followUp", Owner::from_instance(bobs.instance.clone()))), "told, with no signal left to count it on");
    }

    /// What a take-down that drops the held work drops: the dated events
    /// of its triggers, and no other's.
    #[weft_db_macros::test]
    async fn dropping_what_a_trigger_holds_drops_its_dated_events(pool: Pool) {
        let state = dispatcher(&pool).await;
        let project = project(&state, 5).await;
        signal(&state, project, "t-ada", "followUp", Some("ada")).await;
        signal(&state, project, "t-bob", "followUp", Some("bob")).await;
        let key = |who: &str| ActivationKey::new("followUp", Owner::from_instance(Some(InstanceId::new(who).unwrap())));
        for who in ["ada", "bob"] {
            turn_on(&state, project, key(who)).await;
            let by = run(&state, project, Some(who)).await;
            send_at(&state, project, by, uuid::Uuid::new_v4(), &to("followUp"), ahead(3600), "k", Some(&json!({ "chatId": who }))).await.unwrap();
        }
        let target = crate::take_down::TakeDownTarget::Activations(vec![key("ada")]);
        crate::take_down::take_down(
            &state,
            project,
            &target,
            &weft_core::take_down::TakeDown::REMOVE,
            crate::take_down::DownCause::Person,
            crate::take_down::TakeDownAsker::Outside,
        )
        .await
        .unwrap();
        let left: Vec<String> = pool.scalars("SELECT instance_id FROM dated_send", &[]).await.unwrap();
        assert_eq!(left, ["bob"]);
    }
}
