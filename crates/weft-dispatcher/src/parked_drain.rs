//! Handing a trigger's queued events over once it can take them.
//!
//! An event waits in its trigger's queue (`parked_fire`,
//! `weft_task_store::parked_fires`) while the trigger is parked, while it
//! could not become a run yet (no room, what it reads was not ready, its
//! worker was out of reach), or, for an answer, while the run's trigger is
//! parked. A drain hands each token's queue over head by head, first in
//! first out: it takes the head by writing a short hold on its row
//! (`parked_fire.held_until`, one small write per queued event), hands it
//! over with no transaction open (an entry's event to the worker's door,
//! an answer to its run), and removes it, or stamps it with what it waits
//! on next (`weft_task_wire::parked_fires::Turn`) and stops: one
//! trigger's events never overtake each other. Several queues are drained
//! side by side ([`QUEUES_AT_ONCE`]), by any number of dispatchers: two
//! drains never hold one head at once. A drain that dies mid-way leaves
//! its hold to run out, and the sweep hands that event over again, under
//! the same fire id, so a run it had already started is recognized.
//!
//! A head waits on a clock (room to run, a caller's limit, a failed
//! hand-over tried again shortly) or on something no clock brings
//! (`parked_fire.waits_for`). What drains:
//!
//! - the sweep, for heads whose clock came due or whose drain's hold ran
//!   out ([`drain_due`]), booked at the earliest of them: a wake that
//!   exists only while something is queued. The same look brings the
//!   events the program sent its triggers for a date
//!   (`crate::sent_events`) into their queues once it came;
//! - an activation, once its triggers are Active again, whatever each
//!   head waits on ([`drain_activations`]);
//! - a change of an instance's values, for the events waiting on them
//!   (`crate::instance_values`), and infra coming back, for those waiting
//!   on it ([`drain_waiting_on_infra`]);
//! - a new version registered or the project's worker settings changing,
//!   for a queue a failing hand-over stopped ([`retry_stopped`]);
//! - a worker of the project coming alive after the stop, for the same
//!   queues ([`worker_back_tokens`], on the sweep): a worker that was out
//!   of reach and came back takes them again, the way it takes queued
//!   runs whose tries stopped (`crate::delivery::take`), a few times in a
//!   row at most.
//!
//! Taking events off a queue that had been full makes room its source is
//! owed an ask for ([`Room`], [`Sources`]). The signal's row says so
//! until the source was really told, and the sweep reads it on every
//! look, so an ask that failed, or that died with its dispatcher, is made
//! by the sweep's next look ([`owed_with_room`]).
//!
//! Nothing announces a stamp, so a head stamped outside the sweep has the
//! sweep look at its time ([`book`]): booked where the dispatcher scales
//! to zero, and on a machine the sweep is woken to read the turns again.

use std::time::Duration;

use axum::http::StatusCode;
use futures::future::BoxFuture;
use futures::StreamExt as _;
use weft_core::door_fire::{UnclockedWait, WaitsOn};
use weft_task_store::db::{self, Client as _};
use weft_task_store::drain::DrainStep;
use weft_task_store::parked_fires::{head_hold_secs, take_head, take_head_now, Head};
use weft_task_wire::parked_fires::Turn;

use crate::api::signal::{FireGateInfo, Landed, NotDone};
use crate::state::DispatcherState;

/// The sweep's loop, by name (`crate::reaper`).
pub(crate) const PARKED_FIRES: &str = "parked_fires";

/// How many triggers' queues one drain hands over side by side. Each is
/// a call to a worker at a time, so a slow worker holds up its own
/// trigger's queue and this many others at most.
const QUEUES_AT_ONCE: usize = 8;

/// Which heads a drain takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Due {
    /// Only one whose clock came due, and that waits on nothing else.
    WhenDue,
    /// Whatever it waits on: something that happened hands it over again.
    Now,
}

/// SQL true for a row `alias` of `parked_fire` that waits on `on`
/// (`parked_fire.waits_for`).
pub(crate) fn waits_on_sql(alias: &str, on: UnclockedWait) -> String {
    // SYNC: the spelling <-> weft_task_wire::parked_fires::WaitsFor (`<kind>: <reason>`)
    format!("{alias}.waits_for LIKE '{}: %'", on.as_str())
}

/// Drain the queues of the activations `keys`, which just came back
/// Active: every token of theirs with an event waiting, whatever its head
/// waits on (the activation is what may have fixed it). An event parked
/// after this looked is the sweep's, which its parking wakes; so are the
/// dated events that waited for these triggers, due and announced as they
/// landed (`crate::sent_events::release_in`).
pub(crate) async fn drain_activations(
    state: &DispatcherState,
    project_id: uuid::Uuid,
    keys: &[weft_core::activation::ActivationKey],
) -> anyhow::Result<()> {
    let tokens: Vec<String> = crate::store::postgres::activation_signals(&state.pg_pool, project_id, keys)
        .await?
        .into_iter()
        .map(|signal| signal.token)
        .collect();
    // Every queued event of theirs is due now, whoever holds the head of
    // its queue at this moment.
    let queued = weft_task_store::parked_fires::release(&state.pg_pool, &tokens, "TRUE").await?;
    drain_tokens(state, &queued).await
}

/// Drain, whatever their clock, the queues of an Active trigger holding an
/// event that waits on `on`: of `project`, or of every project (`None`).
/// For what just happened that it waits on.
pub(crate) async fn drain_waiting_on(state: &DispatcherState, on: UnclockedWait, project: Option<uuid::Uuid>) -> anyhow::Result<()> {
    drain_waiting_on_of(state, on, project, None).await
}

/// [`drain_waiting_on`] for the triggers of one instance of `project`
/// alone (`instance`), or of every owner (`None`).
pub(crate) async fn drain_waiting_on_of(
    state: &DispatcherState,
    on: UnclockedWait,
    project: Option<uuid::Uuid>,
    instance: Option<&weft_core::instance::InstanceId>,
) -> anyhow::Result<()> {
    let tokens = release_waiting_on(&state.pg_pool, on, project, instance).await?;
    drain_tokens(state, &tokens).await
}

/// Hand over again the events that waited on infra, now that a copy
/// changed somewhere in the install: only in a project where a copy runs.
/// An event waits on a copy its run reads, so in a project with no copy
/// running none of them came back, and its worker is not called (on a
/// cloud that call would start it only to hear "still waiting"). Read
/// from the copies this process holds (`crate::held`); a project that
/// reads as having none running is confirmed on the rows first, since a
/// copy that came up a moment ago may not have been heard yet.
pub(crate) async fn drain_waiting_on_infra(state: &DispatcherState) -> anyhow::Result<()> {
    let mut tokens = Vec::new();
    for project in projects_waiting_on(&state.pg_pool, UnclockedWait::Infra).await? {
        let statuses = || crate::infra_node::statuses(&state.pg_pool, project);
        let runs = match state.held.infra_status.held(&project) {
            Some(held) if a_copy_runs(&held) => true,
            _ => a_copy_runs(&state.held.infra_status.load_fresh(project, statuses).await?),
        };
        if runs {
            tokens.extend(release_waiting_on(&state.pg_pool, UnclockedWait::Infra, Some(project), None).await?);
        }
    }
    drain_tokens(state, &tokens).await
}

/// Whether one of a project's infra `copies` runs.
fn a_copy_runs(copies: &[crate::infra_node::CopyStatus]) -> bool {
    copies.iter().any(|copy| copy.status == weft_core::infra::InfraNodeStatus::Running)
}

/// The projects with an event [`release_waiting_on`] would reach for `on`.
pub async fn projects_waiting_on(pool: &db::Pool, on: UnclockedWait) -> anyhow::Result<Vec<uuid::Uuid>> {
    Ok(pool
        .scalars(
            &format!(
                "SELECT DISTINCT s.project_id FROM signal s {} WHERE COALESCE(a.status, 'active') = 'active' AND {}",
                weft_broker_client::protocol::SIGNAL_ACTIVATION_JOIN,
                may_wait_sql(&waits_on_sql("p", on)),
            ),
            &[],
        )
        .await?)
}

/// SQL true for a signal `s` with a queued event the wait `waits` (SQL
/// over the row `p`) holds, or a held one, whose hand-over may still come
/// back with that wait.
fn may_wait_sql(waits: &str) -> String {
    format!("EXISTS (SELECT 1 FROM parked_fire p WHERE p.token = s.token AND p.run_id IS NULL AND ({waits} OR p.held_until IS NOT NULL))")
}

/// What the queued events of Active triggers (of `project`, or of every
/// project; of `instance` alone, or of every owner) wait on with `on`
/// happened: they wait on it no more, wherever they are in their queue
/// and whoever holds its head (`parked_fires::release`). Answers the
/// signals that had one, or a held event whose hand-over may still come
/// back waiting on it: what [`drain_waiting_on`] drains.
///
/// THE one way something that happened reaches the events waiting on it:
/// a reader that only listed the queues to drain would miss the event a
/// drain is handing over at that moment, whose wait is written after.
pub async fn release_waiting_on(
    pool: &db::Pool,
    on: UnclockedWait,
    project: Option<uuid::Uuid>,
    instance: Option<&weft_core::instance::InstanceId>,
) -> anyhow::Result<Vec<String>> {
    let waits = waits_on_sql("p", on);
    let queued: Vec<String> = pool
        .scalars(
            &format!(
                "SELECT s.token FROM signal s {} \
                 WHERE ($1::uuid IS NULL OR s.project_id = $1) AND ($2::text IS NULL OR s.instance_id = $2) \
                   AND COALESCE(a.status, 'active') = 'active' \
                   AND {}",
                weft_broker_client::protocol::SIGNAL_ACTIVATION_JOIN,
                may_wait_sql(&waits),
            ),
            &[&project, &instance.map(|i| i.as_str())],
        )
        .await?;
    weft_task_store::parked_fires::release(pool, &queued, &waits).await
}

/// Hand over again the queues of `project` that a failing hand-over
/// stopped, now that something that may have fixed it happened (a new
/// version registered, its worker settings changed). What happened stands
/// whatever this does: a failure is logged, and the queue stays stopped,
/// shown by `weft status`.
pub(crate) async fn retry_stopped(state: &DispatcherState, project: uuid::Uuid) {
    if let Err(e) = drain_waiting_on(state, UnclockedWait::Failure, Some(project)).await {
        tracing::error!(
            target: "weft_dispatcher::parked_drain",
            project_id = %project, error = %format!("{e:#}"),
            "the trigger queues a failing hand-over stopped could not be handed over again; `weft activate` tries again"
        );
    }
}

/// Drain `tokens`' queues whatever their heads wait on, then book the
/// sweep at the earliest head one of them left waiting on a clock. Every
/// token is tried; the ones that failed are named together after.
pub(crate) async fn drain_tokens(state: &DispatcherState, tokens: &[String]) -> anyhow::Result<()> {
    if tokens.is_empty() {
        return Ok(());
    }
    // The sweep looks once a hold taken here would have run out: if this
    // dispatcher dies handing a head over, that look hands it over again.
    // Booked as a length of time from here; whether a hold ran out by
    // then is read on the database's clock (`head_due_in_sql`). A
    // machine's sweep looks on its own interval, and at once when the
    // process starts again.
    book_look(state, crate::lease::now_unix().saturating_add(head_hold_secs())).await?;
    let mut next: Option<i64> = None;
    let mut failed = Vec::new();
    for (token, drained) in drain_side_by_side(state, tokens, Due::Now).await {
        match drained {
            Ok(due) => next = next.into_iter().chain(due).min(),
            Err(e) => failed.push(format!("{token}: {e:#}")),
        }
    }
    if let Err(e) = book(state, next).await {
        failed.push(format!("the sweep's next look: {e:#}"));
    }
    anyhow::ensure!(failed.is_empty(), "these trigger queues could not be drained: {}", failed.join("; "));
    Ok(())
}

/// A token, and how the drain of its queue went ([`drain_token`]).
type Drained<'a> = (&'a str, anyhow::Result<Option<i64>>);

/// Drain each of `tokens`' queues, [`QUEUES_AT_ONCE`] of them side by
/// side, and answer how each one went ([`drain_token`]).
async fn drain_side_by_side<'a>(state: &'a DispatcherState, tokens: &'a [String], due: Due) -> Vec<Drained<'a>> {
    let drains: Vec<BoxFuture<'a, Drained<'a>>> = tokens
        .iter()
        .map(|token| -> BoxFuture<'a, _> { Box::pin(async move { (token.as_str(), drain_token(state, token, due).await) }) })
        .collect();
    futures::stream::iter(drains).buffer_unordered(QUEUES_AT_ONCE).collect().await
}

/// Have the sweep look at `at` (unix seconds), for a head stamped outside
/// the sweep (`None`: none was). Where the dispatcher scales to zero the
/// look is booked ([`book_look`]). A machine's sweep sleeps until the
/// earliest head it last read comes due, and nothing tells it of a stamp
/// made since, so it is woken ([`wake_sweep`]): it reads the turns again
/// and sleeps until this one. A booking or a wake that cannot be written
/// fails, for the caller to fail with.
pub(crate) async fn book(state: &DispatcherState, at: Option<i64>) -> anyhow::Result<()> {
    let Some(at) = at else { return Ok(()) };
    match state.booking {
        Some(_) => book_look(state, at).await,
        None => wake_sweep(&state.pg_pool).await,
    }
}

/// Book the sweep's look at `at` (unix seconds) unless one is booked by
/// then. Only where the dispatcher scales to zero: a machine books
/// nothing.
async fn book_look(state: &DispatcherState, at: i64) -> anyhow::Result<()> {
    let Some(booking) = &state.booking else { return Ok(()) };
    booking.book_sooner(PARKED_FIRES, at.saturating_mul(1000)).await.map_err(|e| e.context("book the look at queued trigger events"))
}

/// What [`wake_sweep`], and a write that has a dated event looked at now
/// (`crate::sent_events`), announces on the queue's channel. One word: an
/// announcement with a space in it names a run, for the line of the run's
/// worker (`weft_broker::line`), and this one is for the sweep alone.
pub(crate) const TURN_STAMPED: &str = "stamped";

/// Wake the sweep of every dispatcher of the install, the way a parked
/// event does (`parked_fires::PARKED_FIRE_CHANNEL`): one row in the
/// outbox, sent with the next flush.
pub async fn wake_sweep(pool: &db::Pool) -> anyhow::Result<()> {
    pool.execute("SELECT weft_announce($1, $2)", &[&weft_task_wire::parked_fires::PARKED_FIRE_CHANNEL, &TURN_STAMPED])
        .await
        .map_err(|e| anyhow::Error::from(e).context("wake the sweep of queued trigger events"))?;
    weft_task_store::announce::committed(pool);
    Ok(())
}

/// The sweep: every queue of an Active trigger whose head came due gets
/// drained, and every queue a failing hand-over stopped whose project's
/// worker came alive since ([`worker_back_tokens`]), [`QUEUES_AT_ONCE`]
/// side by side; then it looks again when the next head comes due, however
/// far away. The dated events whose date came are moved to their queues,
/// and handed over, beside that (`crate::sent_events::queue_due`), so
/// neither waits for the other. A queue that could not be drained (the
/// database) fails the pass, after the others went.
pub(crate) async fn drain_due(state: &DispatcherState) -> anyhow::Result<DrainStep> {
    let due = due_now(&state.pg_pool, crate::lease::now_unix()).await?;
    let back = worker_back_tokens(&state.pg_pool).await?;
    let queues = async {
        let mut drained = drain_side_by_side(state, &due.tokens, Due::WhenDue).await;
        drained.extend(drain_side_by_side(state, &back, Due::Now).await);
        drained
    };
    let dated = async {
        match due.dated {
            true => crate::sent_events::queue_due(state).await,
            false => Ok(()),
        }
    };
    let (drained, dated) = tokio::join!(queues, dated);
    let failed: Vec<String> = drained
        .into_iter()
        .filter_map(|(token, drained)| drained.err().map(|e| format!("{token}: {e:#}")))
        .collect();
    anyhow::ensure!(failed.is_empty(), "these trigger queues could not be drained: {}", failed.join("; "));
    dated.map_err(|e| e.context("put the dated events whose date came in their triggers' queues"))?;
    let (next, owed) = next_look(&state.pg_pool, crate::lease::now_unix()).await?;
    let asked = match owed {
        true => ask_owed(&state.pg_pool, &Sources::of(state)).await,
        false => Ok(()),
    };
    sweep_step(next, asked)
}

/// What the sweep's pass answers: the head that comes due next, in
/// `next` seconds, and how asking the sources that were owed went.
///
/// An ask that failed fails the pass only when no head waits on a clock:
/// the loop then tries again a few times and is written down for `weft
/// status` (`weft_task_store::drain`), which is all the trying an install
/// with nothing else going on gets. With a head waiting on a clock the
/// pass keeps that look, which a failed pass would not book, and the ask
/// is made again then.
fn sweep_step(next: Option<i64>, asked: anyhow::Result<()>) -> anyhow::Result<DrainStep> {
    match (next, asked) {
        // Nothing waits on a clock and no drain holds a head: the next
        // park, or what the rest wait on, wakes it.
        (None, Ok(())) => Ok(DrainStep::Done),
        (None, Err(e)) => Err(e),
        (Some(secs), asked) => {
            if let Err(e) = asked {
                tracing::warn!(target: "weft_dispatcher::parked_drain", error = %format!("{e:#}"), "a trigger's source could not be asked for the events it kept; the sweep asks again at its next look");
            }
            Ok(DrainStep::RetryIn(Duration::from_secs(secs.max(1).unsigned_abs())))
        }
    }
}

/// SQL true for a signal `s` whose source somebody can ask right now: a
/// holder has it, or its kind is woken by the listener.
const ASKABLE_SQL: &str = "((s.holds AND s.held_by IS NOT NULL) OR (NOT s.holds AND s.wakes_for_room))";

/// The sources still owed an ask their queue has room for
/// (`parked_fires::owed_with_room_sql`), as the room to ask them about:
/// an ask that failed, one whose dispatcher died after its removal was
/// committed, or one a holder was told of and has not made yet. A held
/// signal no holder has is left out: the holder that takes it is told by
/// its look. Read only when the sweep's look says there is one
/// ([`next_look`]), off the rows `idx_signal_room_owed` keeps.
pub async fn owed_with_room(pool: &db::Pool) -> anyhow::Result<Vec<Room>> {
    let owed: Vec<(String, bool, bool, i64)> = pool
        .all(
            &format!(
                "SELECT s.token, s.holds, s.wakes_for_room, s.kept_back FROM signal s \
                 WHERE s.kept_back > s.asked_upto AND {ASKABLE_SQL} AND {}",
                weft_task_store::parked_fires::owed_with_room_sql("s"),
            ),
            &[],
        )
        .await?;
    Ok(owed
        .into_iter()
        .filter_map(|(token, holds, wakes_for_room, kept_back)| Room::made(&token, AskedBy::of(holds, wakes_for_room), kept_back))
        .collect())
}

/// Ask the sources still owed an ask ([`owed_with_room`]). `Err` when one
/// could not be told.
pub async fn ask_owed(pool: &db::Pool, sources: &Sources<'_>) -> anyhow::Result<()> {
    sources.ask(owed_with_room(pool).await?).await
}

/// SQL for the moment the head `p` of an Active trigger's queue comes due
/// for the sweep, null when no clock brings it: when the hold of the drain
/// handing it over runs out, whatever it waited on (that drain died if the
/// head is still there by then), else its own clock when it waits on
/// nothing else.
///
/// As the seconds left until then, each on the clock its stamp was made
/// on: a hold on the database's (`parked_fires::DB_NOW`), read in this
/// statement, and the head's own turn on the dispatcher's, `$1`. Zero or
/// less is due.
fn head_due_in_sql() -> String {
    format!(
        "CASE WHEN p.held_until IS NOT NULL THEN p.held_until - {} WHEN p.waits_for IS NULL THEN p.not_before - $1 END",
        weft_task_store::parked_fires::DB_NOW
    )
}

/// What is due when the sweep looks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueNow {
    /// The queues it drains.
    pub tokens: Vec<String>,
    /// Whether an event the program sent a trigger for a date is due
    /// (`crate::sent_events`).
    pub dated: bool,
}

/// The heads the sweep would drain at `now`: of a trigger that is Active
/// (or that no activation governs), due ([`head_due_in_sql`]); and whether
/// a dated event is, read in the same statement.
pub async fn due_now(pool: &db::Pool, now: i64) -> anyhow::Result<DueNow> {
    let (tokens, dated) = pool
        .one(
            &format!(
                "SELECT ARRAY(SELECT p.token FROM parked_fire p JOIN signal s ON s.token = p.token {} \
                 WHERE COALESCE(a.status, 'active') = 'active' \
                   AND p.seq = (SELECT min(q.seq) FROM parked_fire q WHERE q.token = p.token) \
                   AND {} <= 0), \
                 EXISTS (SELECT 1 FROM dated_send d WHERE d.look_unix <= $1)",
                weft_broker_client::protocol::SIGNAL_ACTIVATION_JOIN,
                head_due_in_sql(),
            ),
            &[&now],
        )
        .await?;
    Ok(DueNow { tokens, dated })
}

/// The queues of an Active trigger that a failing hand-over stopped, and
/// whose project has a worker that came alive after the stop
/// (`worker_lease.alive_since`, against the moment the head was stamped):
/// the rule `crate::delivery::take` has for queued runs whose tries
/// stopped. A head that fails again is stamped again, after that worker
/// came alive, so it waits for the next one. Strictly after: both moments
/// are whole seconds, and a worker the failing hand-over started itself
/// can come alive in the very second the head is stamped. A head that
/// failed through this road
/// [`weft_task_wire::parked_fires::WORKER_BACK_RESTARTS`] times in a row
/// is no longer taken by it: a worker that comes alive after the stamp
/// and cannot serve (one slower to start than the hand-over waits, which
/// dies before it takes anything) would otherwise start the queue, and
/// with it the program, again and again on an install nobody uses.
pub async fn worker_back_tokens(pool: &db::Pool) -> anyhow::Result<Vec<String>> {
    Ok(pool
        .scalars(
            &format!(
                "SELECT p.token FROM parked_fire p JOIN signal s ON s.token = p.token {} \
                 WHERE COALESCE(a.status, 'active') = 'active' \
                   AND p.seq = (SELECT min(q.seq) FROM parked_fire q WHERE q.token = p.token) \
                   AND {} \
                   AND p.failures < $1 \
                   AND EXISTS (SELECT 1 FROM worker_lease l WHERE l.project_id = s.project_id AND l.alive_since > p.not_before)",
                weft_broker_client::protocol::SIGNAL_ACTIVATION_JOIN,
                waits_on_sql("p", UnclockedWait::Failure),
            ),
            &[&i32::try_from(weft_task_wire::parked_fires::STOPPED_FOR_GOOD_AT).unwrap_or(i32::MAX)],
        )
        .await?)
}

/// What the sweep reads as its pass ends, in one statement: in how many
/// seconds from `now` the earliest head [`due_now`] would drain comes
/// due, or the earliest dated event is looked at (`crate::sent_events`)
/// (zero or less: it is due; `None` when no head waits on a clock or
/// is held by a drain, and no event waits for a date), and whether a
/// source is still owed an ask ([`owed_with_room`]).
pub async fn next_look(pool: &db::Pool, now: i64) -> anyhow::Result<(Option<i64>, bool)> {
    Ok(pool
        .one(
            &format!(
                "SELECT LEAST((SELECT MIN(d.look_unix) - $1 FROM dated_send d), \
                        (SELECT MIN({}) FROM parked_fire p JOIN signal s ON s.token = p.token {} \
                         WHERE COALESCE(a.status, 'active') = 'active' \
                           AND p.seq = (SELECT min(q.seq) FROM parked_fire q WHERE q.token = p.token))), \
                        EXISTS (SELECT 1 FROM signal s WHERE s.kept_back > s.asked_upto AND {ASKABLE_SQL} AND {})",
                head_due_in_sql(),
                weft_broker_client::protocol::SIGNAL_ACTIVATION_JOIN,
                weft_task_store::parked_fires::owed_with_room_sql("s"),
            ),
            &[&now],
        )
        .await?)
}

/// Drain `token`'s queue head by head (see the module doc), until it is
/// empty, its head is not due (as `due` says) or held by another drain, or
/// its head waits. Answers when the head it left waiting on a clock comes
/// due (`None`: it left none). `Err` only when the queue could not be read
/// or written; a head that could not be handed over is stamped with its
/// next turn. A head taken and left on an `Err` stays held until its hold
/// runs out, when the sweep takes it again.
pub(crate) async fn drain_token(state: &DispatcherState, token: &str, due: Due) -> anyhow::Result<Option<i64>> {
    drain_queue(&state.pg_pool, state, &Sources::of(state), token, due, None).await
}

/// [`drain_token`], by what it works with: `hands` hands each event on,
/// and `sources` is told of the room the drain made, once, after its last
/// event, however many it took off. `made` is room the caller made in
/// this queue just before (an offer whose own held event left it,
/// [`after_offer`]), asked for here too, so the events behind are handed
/// over before anybody is called about room.
pub async fn drain_queue(
    pool: &db::Pool,
    hands: &dyn Hands,
    sources: &Sources<'_>,
    token: &str,
    due: Due,
    made: Option<Room>,
) -> anyhow::Result<Option<i64>> {
    let mut room = made;
    let left = drain_heads(pool, hands, token, due, &mut room).await;
    sources.ask_again(room.into_iter().collect()).await;
    left
}

/// How a drain hands a queued event on. The dispatcher's state is the
/// one that does: an entry's event to its worker's door, an answer to
/// its run.
#[async_trait::async_trait]
pub trait Hands: Send + Sync {
    /// Hand an entry's event to its worker.
    async fn entry(&self, routing: &FireGateInfo, fire: weft_core::door_fire::DoorFire) -> anyhow::Result<Landed>;
    /// Hand the queued answer `head` to its run, and take it off its
    /// queue. Whether the drain goes on to the next head.
    async fn answer(&self, head: &Head, routing: &FireGateInfo) -> anyhow::Result<bool>;
}

#[async_trait::async_trait]
impl Hands for DispatcherState {
    async fn entry(&self, routing: &FireGateInfo, fire: weft_core::door_fire::DoorFire) -> anyhow::Result<Landed> {
        crate::api::signal::fire_entry(self, routing, fire).await
    }

    async fn answer(&self, head: &Head, routing: &FireGateInfo) -> anyhow::Result<bool> {
        hand_answer(self, head, routing).await
    }
}

/// Who has a trigger's source asked again once its queue that had been
/// full has room, as the signal's row says (`signal.holds`,
/// `signal.wakes_for_room`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskedBy {
    /// The holder that keeps its source connected: told through the
    /// holders' news, it asks on its open connection.
    Holder,
    /// The listener, which wakes the signal now (`/room`): a polled feed
    /// polls without waiting for its next moment.
    Listener,
}

impl AskedBy {
    /// From the signal's row. `None`: nobody, its kind keeps nothing it
    /// could offer again, so no one is called when room is made.
    pub fn of(holds: bool, wakes_for_room: bool) -> Option<Self> {
        match (holds, wakes_for_room) {
            (true, _) => Some(Self::Holder),
            (false, true) => Some(Self::Listener),
            (false, false) => None,
        }
    }
}

/// Room in `token`'s queue, when its source is owed an ask: `kept_back`
/// events had found the queue full, more than its source was last asked
/// again for, as whoever read the signal's row read it
/// (`parked_fires::OWED_SQL`). What every removal from an entry's queue
/// answers, what the sweep reads of the sources still owed
/// ([`owed_with_room`]), and what [`Sources::ask_again`] takes: the one
/// path room becomes an ask by.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "room was made in a queue whose source kept events back: have it asked once the removal is committed (`Sources::ask_again`)"]
pub struct Room {
    pub token: String,
    pub asked_by: AskedBy,
    pub kept_back: i64,
}

impl Room {
    /// The room a removal from `token`'s queue made, which read
    /// `kept_back` as owed. `None` when nothing is owed (the path of
    /// every trigger that never met a full queue) or nobody asks.
    pub fn made(token: &str, asked_by: Option<AskedBy>, kept_back: i64) -> Option<Self> {
        Some(Self { token: token.to_string(), asked_by: asked_by?, kept_back }).filter(|room| room.kept_back > 0)
    }
}

/// The listener, as what wakes a signal whose queue has room again.
#[async_trait::async_trait]
pub trait RoomListener: Send + Sync {
    async fn room_made(&self, token: &str) -> anyhow::Result<()>;
}

#[async_trait::async_trait]
impl RoomListener for crate::listener::ListenerClient {
    async fn room_made(&self, token: &str) -> anyhow::Result<()> {
        crate::listener::ListenerClient::room_made(self, token).await
    }
}

/// The sweep, as what looks again at the sources an ask did not reach.
#[async_trait::async_trait]
pub trait Sweep: Send + Sync {
    /// Have the sweep look now ([`book`]).
    async fn look_now(&self) -> anyhow::Result<()>;
}

#[async_trait::async_trait]
impl Sweep for DispatcherState {
    async fn look_now(&self) -> anyhow::Result<()> {
        book(self, Some(crate::lease::now_unix())).await
    }
}

/// What has sources asked again: the database, the holders' news, the
/// listener, and the sweep for an ask that failed.
pub struct Sources<'a> {
    pub pool: &'a db::Pool,
    pub holders: &'a dyn weft_platform_traits::HolderNews,
    pub listener: &'a dyn RoomListener,
    pub sweep: &'a dyn Sweep,
}

impl<'a> Sources<'a> {
    pub(crate) fn of(state: &'a DispatcherState) -> Self {
        Self { pool: &state.pg_pool, holders: state.holder_news.as_ref(), listener: &state.listener, sweep: state }
    }

    /// Have the source of each of `rooms` asked for what it kept, for a
    /// caller that just made that room. Nothing here fails the caller,
    /// and with no room nothing is read or called. A source that could
    /// not be told stays owed on its signal's row, and the sweep is had
    /// to look now: its look reads the row and asks again
    /// ([`owed_with_room`]).
    pub async fn ask_again(&self, rooms: Vec<Room>) {
        if rooms.is_empty() {
            return;
        }
        let Err(e) = self.ask(rooms).await else { return };
        tracing::warn!(
            target: "weft_dispatcher::parked_drain", error = %format!("{e:#}"),
            "a trigger's queue has room again and its source could not be asked for what it kept; the sweep asks it again"
        );
        if let Err(e) = self.sweep.look_now().await {
            tracing::error!(
                target: "weft_dispatcher::parked_drain", error = %format!("{e:#}"),
                "the sweep could not be had to ask a trigger's source again; its next look, or the next event to leave that queue, asks it"
            );
        }
    }

    /// Tell the source of each of `rooms`. A source a holder keeps
    /// connected is told through the holders' news (once for all of
    /// them): the holder that has it asks which of its queues have room,
    /// and that question is what writes the source as asked
    /// (`parked_fires::with_room`), so a note that reaches no holder, or a
    /// holder that cannot ask, leaves it owed. Any other is the
    /// listener's to wake, and is written as asked here once the listener
    /// took the call (`parked_fires::asked_again`), never before: a
    /// dispatcher that dies in between leaves it owed. A source is asked
    /// twice rather than never. `Err` names every source that could not
    /// be told; the others were.
    pub async fn ask(&self, rooms: Vec<Room>) -> anyhow::Result<()> {
        if rooms.is_empty() {
            return Ok(());
        }
        let holders = match rooms.iter().any(|room| room.asked_by == AskedBy::Holder) {
            true => self.tell_holders().await.map_err(|e| format!("{e:#}")),
            false => Ok(()),
        };
        let asking = rooms.into_iter().map(|Room { token, asked_by, kept_back }| {
            let holders = &holders;
            async move {
                let asked = async {
                    match asked_by {
                        AskedBy::Holder => holders.clone().map_err(anyhow::Error::msg),
                        AskedBy::Listener => {
                            self.listener.room_made(&token).await?;
                            weft_task_store::parked_fires::asked_again(self.pool, &token, kept_back).await
                        }
                    }
                };
                asked.await.err().map(|e| format!("{token}: {e:#}"))
            }
        });
        let failed: Vec<String> = futures::future::join_all(asking).await.into_iter().flatten().collect();
        anyhow::ensure!(failed.is_empty(), "these triggers' sources could not be asked for the events they kept: {}", failed.join("; "));
        Ok(())
    }

    async fn tell_holders(&self) -> anyhow::Result<()> {
        self.pool.execute("SELECT pg_notify($1, '')", &[&crate::holders::ROOM_MADE_CHANNEL]).await?;
        self.holders.tell(weft_platform_traits::HolderNote::RoomMade).await
    }
}

async fn drain_heads(pool: &db::Pool, hands: &dyn Hands, token: &str, due: Due, room: &mut Option<Room>) -> anyhow::Result<Option<i64>> {
    loop {
        let head = match due {
            Due::WhenDue => take_head(pool, token, crate::lease::now_unix()).await?,
            Due::Now => take_head_now(pool, token).await?,
        };
        let Some(mut head) = head else { return Ok(None) };
        let routing = match crate::api::signal::lookup_routing(pool, token).await {
            Ok(routing) => routing,
            // The signal went with its queue (`parked_fire_drop_with_signal`),
            // between the take and here.
            Err(NotDone::Refused(StatusCode::NOT_FOUND, _)) => return Ok(None),
            Err(NotDone::Refused(code, msg)) => anyhow::bail!("signal {token} {code}: {msg}"),
            Err(NotDone::Failed(e)) => return Err(e.context(format!("signal {token}"))),
        };
        if head.is_resume {
            if !hands.answer(&head, &routing).await? {
                return Ok(None);
            }
            continue;
        }
        let fire = weft_core::door_fire::DoorFire {
            token: token.to_string(),
            fire_id: head.waiting.fire_id,
            payload: head.waiting.payload.clone(),
            caller: head.waiting.caller.clone(),
            sender_instance: head.waiting.sender_instance.clone(),
            held_by: None,
            attempts: head.waiting.attempts,
            released: true,
        };
        let handing = hands.entry(&routing, fire);
        match hand_over_held(pool, &mut head, handing).await? {
            // The last removal's reading is the freshest: one that reads
            // nothing owed says another drain had the source asked.
            Settled::Gone { kept_back } => *room = Room::made(token, routing.asked_by, kept_back),
            Settled::LostHold => return Ok(None),
            Settled::Waits(due) => return Ok(due),
        }
    }
}

/// What became of a held event once its hand-over ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settled {
    /// It is dealt with and off its queue, whose source is owed an ask
    /// for `kept_back` events that had found no room, 0 when it is owed
    /// none (`parked_fires::remove_in`).
    Gone { kept_back: i64 },
    /// The hold ran out meanwhile and another drain took the event: that
    /// drain says what becomes of it.
    LostHold,
    /// It stays in its queue, let go of, and comes due on a clock at this
    /// moment (`None`: on what it waits on).
    Waits(Option<i64>),
}

/// Run `handing`, the hand-over of the held event `head` to its worker,
/// and settle the event by what the worker made of it. THE one way a held
/// event leaves its hold, whoever took it: a drain that took the head of
/// a queue, or the offer of an event that had to answer its sender before
/// its worker did (`crate::api::signal::fire_named_signal_by`). The hold is
/// taken again while the hand-over runs, so nobody else hands the event
/// over in the middle of it; then the event is removed, or stamped with
/// what it waits on next ([`Turn`]).
pub async fn hand_over_held(
    pool: &db::Pool,
    head: &mut Head,
    handing: impl std::future::Future<Output = anyhow::Result<Landed>>,
) -> anyhow::Result<Settled> {
    let every = weft_task_store::parked_fires::hold_renewal_every();
    let Some(landed) = weft_task_store::parked_fires::hold_while(pool, head, every, handing).await? else {
        lost_hold(head);
        return Ok(Settled::LostHold);
    };
    let now = crate::lease::now_unix();
    let (token, waiting) = (&head.token, &head.waiting);
    let turn = match landed {
        Ok(Landed::Done | Landed::Dropped { .. }) => {
            return Ok(match weft_task_store::parked_fires::remove_in(pool, head).await? {
                Some(kept_back) => Settled::Gone { kept_back },
                None => {
                    lost_hold(head);
                    Settled::LostHold
                }
            });
        }
        // A queued event is in its queue already, so its queue is
        // never too full for it (`parked_fires::park` finds it there
        // first): it waits for room like any other.
        Ok(Landed::NoRoom { reason }) => Turn::next(waiting.attempts, waiting.failures, WaitsOn::Room, &reason, now),
        // Another hand-over of this event is at its worker's door and has
        // not said what became of it. The event stays here, where it is
        // kept, and is offered again shortly: a run that hand-over started
        // is recognized then.
        Ok(Landed::BeingTaken) => {
            Turn::next(waiting.attempts, waiting.failures, WaitsOn::Room, "another hand-over of it to its worker has not ended yet", now)
        }
        // It waits its turn again, and the rest of the queue behind it.
        Ok(Landed::Waits { reason, on }) => {
            tracing::info!(target: "weft_dispatcher::parked_drain", %token, fire_id = %waiting.fire_id, on = on.as_str(), %reason, "a queued event still waits");
            Turn::next(waiting.attempts, waiting.failures, on, &reason, now)
        }
        // A caller past their own limit: tried again once the worker
        // says the limit has room.
        Ok(Landed::Refused { reason, retry_after_secs }) => {
            tracing::info!(target: "weft_dispatcher::parked_drain", %token, fire_id = %waiting.fire_id, %reason, "a queued event waits for its caller's limit");
            let not_before = now.saturating_add(i64::try_from(retry_after_secs).unwrap_or(i64::MAX));
            Turn { attempts: waiting.attempts, not_before, waits_for: None, failures: 0 }
        }
        Err(e) => Turn::next(waiting.attempts, waiting.failures, WaitsOn::Failure, &format!("{e:#}"), now),
    };
    match weft_task_store::parked_fires::restamp_in(pool, head, &turn).await? {
        weft_task_store::parked_fires::Restamped::AsGiven => {}
        // What it would wait on may have happened while it was handed
        // over, or before it had a row (`parked_fires::restamp_in`): it
        // is due again at once.
        weft_task_store::parked_fires::Restamped::DueAtOnce => return Ok(Settled::Waits(Some(now))),
        weft_task_store::parked_fires::Restamped::LostHold => {
            lost_hold(head);
            return Ok(Settled::LostHold);
        }
    }
    if let Some(stopped) = turn.waits_for.as_ref().filter(|waits| waits.on == UnclockedWait::Failure) {
        tracing::error!(
            target: "weft_dispatcher::parked_drain",
            %token, fire_id = %waiting.fire_id, failures = turn.failures, error = %stopped.reason,
            "a queued event failed to become a run again and again; its trigger's queue stops here until a worker of \
             the project comes back, the trigger is activated again, a new version registers or the project's worker \
             settings change (`weft status` shows it)"
        );
    }
    Ok(Settled::Waits(turn.waits_for.is_none().then_some(turn.not_before)))
}

/// Offer an entry's event to its worker (`handing`, the hand-over under
/// way) when whoever sent it must be told what became of it by `by`,
/// which `told` carries. Answers whether the offer held the event in its
/// queue, and what became of it then ([`after_offer`]).
///
/// Settled by `by`, the sender is told what the worker made of it and
/// nothing is written: the event never touches the queue.
///
/// When the worker answers that another hand-over of the same event is at
/// its door (the event was brought before, and that offer is not over),
/// this offer knows nothing of what becomes of the event, and the other
/// one may still fail to keep it. So the sender is told the event waits
/// only once it is seen kept: at `by`, one read says whether it is in a
/// queue or its run is recorded ([`kept`]). If neither, the sender is told
/// it was not taken, and sends it again.
///
/// Not settled by `by` (its worker is starting, busy, or slow), the event
/// goes in its trigger's queue already held by this offer
/// (`parked_fires::park_held`), and the sender is told it waits there:
/// that is true, it is in the database. This offer then IS the hand-over
/// of that held event ([`hand_over_held`]): nobody else hands it over
/// while the hold stands, so the worker's late answer and the queued
/// event make one run, whichever way the run is kept. If this dispatcher
/// dies meanwhile, the hold runs out and the sweep hands the event over
/// again, as for any head a drain held (the look at the hold's end is
/// booked by the sweep, which the parking wakes).
///
/// Where the event stands in the queue changes nothing: a hold is on its
/// own row. The events before it are taken by the drains as ever, and
/// once they are gone, a drain takes this one only when its hold is.
/// What its worker then makes of it (no room, a trigger parked meanwhile,
/// a limit) stamps it as it would a drained event.
///
/// An event already in its queue (brought again, and queued the first
/// time) is the queue's: the sender is told it waits, and this offer runs
/// to its end without owning it. A queue that is full takes nothing: the
/// sender is told so, to send it again, and what the worker then makes of
/// this offer is the offer's alone (nothing promised the sender rests on
/// it).
pub async fn offer_by(
    pool: &db::Pool,
    token: &str,
    waiting: weft_task_wire::parked_fires::Waiting,
    handing: impl std::future::Future<Output = anyhow::Result<Landed>>,
    by: tokio::time::Instant,
    told: tokio::sync::oneshot::Sender<anyhow::Result<Landed>>,
) -> anyhow::Result<Offered> {
    use weft_task_store::parked_fires::ParkRefusal;
    let fire_id = waiting.fire_id;
    tokio::pin!(handing);
    tokio::select! {
        biased;
        landed = &mut handing => {
            let _ = told.send(match landed {
                Ok(Landed::BeingTaken) => {
                    tokio::time::sleep_until(by).await;
                    kept(pool, fire_id).await.map(|kept| match kept {
                        Some(Kept::Queued) => Landed::Waits { reason: "it is in its trigger's queue".into(), on: WaitsOn::Room },
                        Some(Kept::Born) => Landed::Done,
                        None => Landed::BeingTaken,
                    })
                }
                landed => landed,
            });
            return Ok(Offered::NotHeld);
        }
        () = tokio::time::sleep_until(by) => {}
    }
    let reason = "its worker had not said what became of it when its sender had to be answered".to_string();
    let waits = |reason: String| Ok(Landed::Waits { reason, on: WaitsOn::Room });
    let mut held = match weft_task_store::parked_fires::park_held(pool, token, &waiting).await {
        Ok(Ok(head)) => {
            tracing::info!(target: "weft_dispatcher::parked_drain", %token, %fire_id, "an event waits in its trigger's queue, held by its offer: {reason}");
            let _ = told.send(waits(reason));
            head
        }
        Ok(Err(refusal)) => {
            let _ = told.send(match refusal {
                ParkRefusal::AlreadyQueued => waits(reason),
                ParkRefusal::QueueFull => Ok(Landed::NoRoom { reason }),
                ParkRefusal::RowGone | ParkRefusal::NotHeld | ParkRefusal::ResumeAlreadyAnswered => {
                    tracing::warn!(target: "weft_dispatcher::parked_drain", %token, %fire_id, ?refusal, "an event whose worker was slow has no trigger to wait for any more; it is dropped");
                    Ok(Landed::Dropped { reason: "its trigger takes no work any more".into() })
                }
            });
            // The offer is with the worker and cannot be taken back: it
            // runs to its end. This offer keeps the event nowhere, so
            // when the worker does not make a run of it, the event is
            // only where its sender, or the queue, has it.
            let _ = handing.await;
            return Ok(Offered::NotHeld);
        }
        Err(e) => {
            let _ = told.send(Err(e.context(format!("{reason}, and it could not be put in its trigger's queue"))));
            let _ = handing.await;
            return Ok(Offered::NotHeld);
        }
    };
    Ok(Offered::Held(hand_over_held(pool, &mut held, handing).await?))
}

/// How an offer ([`offer_by`]) ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offered {
    /// It never held the event in its queue: its worker settled it in
    /// time, or the queue had it already or would not take it.
    NotHeld,
    /// It put the event in its queue, held, and this became of it.
    Held(Settled),
}

/// What is left to do once the offer of an event of `token` ended, and
/// when the sweep must look (for [`book`]). An offer that held its event
/// until it left the queue held up the events behind it meanwhile: a
/// drain that reached the held event stopped there, and nothing tells one
/// of the hold ending. So the offer hands the rest of the queue over
/// itself (the events that are due), and the room its own event left is
/// that drain's to have the source asked about (`asked_by`: who asks, off
/// the signal's row), after the events behind are handed over. An offer
/// that never held the event stood in nobody's way, and drains nothing.
pub async fn after_offer(
    pool: &db::Pool,
    hands: &dyn Hands,
    sources: &Sources<'_>,
    token: &str,
    asked_by: Option<AskedBy>,
    offered: Offered,
) -> anyhow::Result<Option<i64>> {
    match offered {
        Offered::Held(Settled::Gone { kept_back }) => {
            drain_queue(pool, hands, sources, token, Due::WhenDue, Room::made(token, asked_by, kept_back)).await
        }
        Offered::Held(Settled::Waits(due)) => Ok(due),
        Offered::NotHeld | Offered::Held(Settled::LostHold) => Ok(None),
    }
}

/// Where an event is kept, for whoever must tell its sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kept {
    /// In a trigger's queue.
    Queued,
    /// The run it makes is recorded (`weft_core::door_fire::run_of_fire`).
    Born,
}

/// Where the event `fire_id` is kept by now, in one read: in a trigger's
/// queue, or as the recorded run it made. `None`: nowhere the database
/// knows (it may still be at its worker's door, or be a run that keeps no
/// record).
pub async fn kept(pool: &db::Pool, fire_id: uuid::Uuid) -> anyhow::Result<Option<Kept>> {
    let (queued, born): (bool, bool) = pool
        .one(
            "SELECT EXISTS (SELECT 1 FROM parked_fire WHERE fire_id = $1), EXISTS (SELECT 1 FROM run WHERE run_id = $2)",
            &[&fire_id, &weft_core::door_fire::run_of_fire(fire_id)],
        )
        .await?;
    Ok(match (queued, born) {
        (true, _) => Some(Kept::Queued),
        (false, true) => Some(Kept::Born),
        (false, false) => None,
    })
}

/// A drain whose hold on `head` ran out before it was done with it:
/// another drain took the head and says what becomes of it. This one
/// stops at this queue and leaves no clock of its own.
fn lost_hold(head: &Head) {
    tracing::warn!(
        target: "weft_dispatcher::parked_drain",
        token = %head.token, fire_id = %head.waiting.fire_id,
        "this drain's hold on a queued event ran out while it handed it over; the drain that took it over goes on with it"
    );
}

/// Hand the queued answer `head` to its run when its run's trigger is
/// back: written into the run and taken off the queue in one transaction,
/// which calls no worker. Whether the drain goes on to the next head. A
/// removal that finds the hold gone removes nothing: the drain that took
/// the head over does the same work in its own transaction.
async fn hand_answer(state: &DispatcherState, head: &Head, routing: &crate::api::signal::FireGateInfo) -> anyhow::Result<bool> {
    let arrival = routing.standing().arrival(crate::lease::now_unix());
    // Still parked: it waits on, and nothing behind it can go first.
    if arrival == weft_core::arrival::Arrival::Wait {
        weft_task_store::parked_fires::let_go(&state.pg_pool, head).await?;
        return Ok(false);
    }
    let mut conn = state.pg_pool.get().await?;
    let tx = conn.transaction().await?;
    // The wait's signal gone, and whether the answer reached its run (and
    // may have left news for the worker driving it).
    let (consumed, reached) = match arrival {
        weft_core::arrival::Arrival::Wait => unreachable!("answered above"),
        weft_core::arrival::Arrival::Refused => {
            tracing::info!(target: "weft_dispatcher::parked_drain", token = %head.token, "a queued answer dropped: its trigger takes no work any more");
            weft_task_store::parked_fires::remove_in(&tx, head).await?;
            (None, false)
        }
        weft_core::arrival::Arrival::Live => match crate::store::postgres::answer_in(&tx, &head.token, &head.waiting.answer(), crate::store::postgres::AnswerFrom::Queue).await? {
            // The wait's signal went, and its queue with it.
            crate::store::Answered::Reached { consumed } => (Some(consumed), true),
            crate::store::Answered::RunEnded { consumed } => (Some(consumed), false),
            crate::store::Answered::Gone => {
                weft_task_store::parked_fires::remove_in(&tx, head).await?;
                (None, false)
            }
        },
    };
    tx.commit().await?;
    weft_task_store::announce::committed(&state.pg_pool);
    if reached {
        weft_task_store::announce::news_written(&state.pg_pool);
    }
    if let Some(consumed) = consumed {
        state.listener.unregister_many(&consumed).await;
    }
    Ok(true)
}

#[cfg(test)]
mod sweep_tests {
    use super::*;

    /// An ask that failed fails the sweep's pass only when no head waits
    /// on a clock, so the loop's own tries make it again. With a head
    /// waiting, the pass keeps that look (a failed pass would book none
    /// for it) and the ask is made again then.
    #[test]
    fn an_ask_that_failed_never_costs_a_queued_event_its_look() {
        let failed = || Err(anyhow::anyhow!("the listener is restarting"));
        assert_eq!(sweep_step(None, Ok(())).unwrap(), DrainStep::Done);
        assert_eq!(sweep_step(Some(40), Ok(())).unwrap(), DrainStep::RetryIn(Duration::from_secs(40)));
        assert!(sweep_step(None, failed()).is_err(), "nothing else brings the sweep back: the loop tries again");
        assert_eq!(sweep_step(Some(40), failed()).unwrap(), DrainStep::RetryIn(Duration::from_secs(40)));
    }
}

#[cfg(test)]
mod infra_back_tests {
    use super::a_copy_runs;
    use weft_core::infra::InfraNodeStatus;

    /// Events waiting on infra are handed to their worker again only in a
    /// project where a copy runs: with none running, none came back.
    #[test]
    fn a_project_with_no_copy_running_has_no_infra_back() {
        let copy = |status| crate::infra_node::CopyStatus { node_id: "db".into(), instance: None, status, applied_at_unix: None, baked: Default::default() };
        assert!(!a_copy_runs(&[]));
        assert!(!a_copy_runs(&[copy(InfraNodeStatus::Stopped), copy(InfraNodeStatus::Failed)]));
        assert!(a_copy_runs(&[copy(InfraNodeStatus::Stopped), copy(InfraNodeStatus::Running)]));
    }
}
