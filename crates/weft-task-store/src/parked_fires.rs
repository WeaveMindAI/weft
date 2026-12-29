//! A trigger's queue of events waiting to become runs (`parked_fire`): the
//! events a parked trigger keeps, the ones that could not become a run yet
//! (what they read was not ready, the worker was full or out of reach),
//! and the answers waiting for a run that cannot take them now. The
//! install's door and a worker's door both park through [`park`]; the
//! dispatcher drains each trigger's queue head by head once it can take
//! them ([`take_head`]), and a run's owner takes the answers handed to it
//! ([`hand_answer_in`], [`answers_for`]).

use serde_json::Value;
use weft_core::door_fire::UnclockedWait;
use weft_task_wire::parked_fires::{answer_row, stored_answer, Turn, Waiting, WaitsFor};

use crate::db::{Client, FromRow, JsonText, Pool, Row};

/// The events waiting for their trigger, one row each, first in first out
/// per trigger (`seq`): the events a parked trigger keeps, the ones that
/// could not become a run yet, and the answers waiting for a run that
/// cannot take them now (it is parked behind a parked trigger, or another
/// worker drives it). A drain takes only each token's head row, under
/// `FOR UPDATE SKIP LOCKED`, so two drains never hand one event over twice.
pub static GROUP: crate::SchemaGroup = crate::SchemaGroup {
    name: "parked_fire",
    tables: &["parked_fire"],
    ddl: &[
        r#"CREATE TABLE IF NOT EXISTS parked_fire (
            -- The trigger's signal token, or the token a waiting run's
            -- answer resolves.
            token TEXT NOT NULL,
            seq BIGINT GENERATED ALWAYS AS IDENTITY,
            -- The event's identity: the run it starts is
            -- `weft_core::door_fire::run_of_fire(fire_id)`, so an event
            -- handed over twice is born once.
            fire_id UUID NOT NULL UNIQUE,
            -- What the trigger wakes with: every event waits here already
            -- processed by its kind (`/process`), as its JSON text
            -- (`db::JsonText`): it must come back exactly.
            payload TEXT NOT NULL,
            -- Who sent it, for a trigger somebody outside calls.
            caller TEXT,
            -- How many times it waited for room to run, and the moment
            -- it may be tried again (`park_backoff_secs`).
            attempts INTEGER NOT NULL DEFAULT 0,
            not_before BIGINT NOT NULL,
            -- Set while it waits on something no clock brings
            -- (`WaitsFor`, `<kind>: <reason>`): a value its instance has
            -- not given, infra the run reads, connections the install has
            -- not picked, or a hand-over that kept failing. Not retried on
            -- a timer: what it waits on hands it over.
            waits_for TEXT,
            -- How many hand-overs in a row failed (`Turn::next`).
            failures INTEGER NOT NULL DEFAULT 0,
            -- An answer to a waiting run, rather than an event of an entry.
            is_resume BOOLEAN NOT NULL,
            -- An answer that is a person skipping the wait (its `/skip`
            -- door), not a value: `payload` is then null and unread.
            skipped BOOLEAN NOT NULL DEFAULT FALSE,
            -- Set on an answer already taken off its wait (the wait's
            -- signal is gone) for a run a worker drives: the run it is
            -- for. Its worker takes it; if the worker lets go of the run
            -- first, the letting go writes it into the run's record
            -- (`weft_journal::record::resolve_handed_in`).
            run_id UUID,
            PRIMARY KEY (token, seq)
        )"#,
        r#"CREATE INDEX IF NOT EXISTS parked_fire_handed ON parked_fire (run_id) WHERE run_id IS NOT NULL"#,
        // Wake the drain when an event is parked, so a trigger that is
        // already back takes it at once instead of on the drain's next look,
        // and a run's worker when an answer is handed to it. Through the
        // outbox (`crate::announce`): these are writes on a run's path, and
        // their writers poke the flusher once they commit.
        // An event names its trigger's project; an answer handed to a run
        // names the run, the way every announcement does
        // (`crate::runs::run_payload`), so whoever holds the run hears it is
        // for them, and it is the install's news too (`crate::announce`), for
        // the copy holding the line of the run's worker.
        // SYNC: 'weft_parked_fire' <-> PARKED_FIRE_CHANNEL
        // SYNC: the handed answer's payload <-> crate::runs::run_payload
        // SYNC: 'answer' <-> crate::announce::kind_named
        r#"CREATE OR REPLACE FUNCTION parked_fire_notify() RETURNS trigger AS $$
            DECLARE
                v_project UUID;
            BEGIN
                IF NEW.run_id IS NULL THEN
                    PERFORM weft_announce('weft_parked_fire', (SELECT s.project_id FROM signal s WHERE s.token = NEW.token)::text);
                ELSE
                    SELECT r.project_id INTO v_project FROM run r WHERE r.run_id = NEW.run_id;
                    PERFORM weft_announce('weft_parked_fire', v_project::text || ' ' || NEW.run_id::text);
                    PERFORM weft_tell(v_project, NEW.run_id, 'answer');
                END IF;
                RETURN NULL;
            END;
            $$ LANGUAGE plpgsql"#,
        r#"DROP TRIGGER IF EXISTS parked_fire_notify_on_insert ON parked_fire"#,
        r#"CREATE TRIGGER parked_fire_notify_on_insert
            AFTER INSERT ON parked_fire
            FOR EACH ROW
            EXECUTE FUNCTION parked_fire_notify()"#,
        // A signal going takes the events waiting for it along, whoever
        // removes it (a wipe, an answer, a project going): nothing could
        // hand them over any more. An answer already handed to its run
        // stays: its run's worker takes it.
        r#"CREATE OR REPLACE FUNCTION parked_fire_drop_with_signal() RETURNS trigger AS $$
            BEGIN
                DELETE FROM parked_fire WHERE token = OLD.token AND run_id IS NULL;
                RETURN NULL;
            END;
            $$ LANGUAGE plpgsql"#,
        r#"DROP TRIGGER IF EXISTS parked_fire_drop_on_signal_delete ON signal"#,
        r#"CREATE TRIGGER parked_fire_drop_on_signal_delete
            AFTER DELETE ON signal
            FOR EACH ROW
            EXECUTE FUNCTION parked_fire_drop_with_signal()"#,
    ],
    seed: &[],
    data_steps: &[],
};

/// How many events one entry's queue holds at most. Entry events
/// accumulate while a trigger is parked; an unbounded queue lets an
/// external caller who knows a public path grow it without limit, so a
/// flood is refused loudly (`QueueFull`). A run's wait holds one answer.
pub const MAX_PARKED_ENTRY_FIRES: i64 = 1000;

/// THE one park. Every park site (an answer whose run cannot take it now, a
/// worker's door, the install's fire path when the worker is out of reach)
/// goes through here, under the trigger's signal row lock, so the guards
/// hold together:
///   - a waiting run's answer is kept only while none waits for it already
///     (one answer resolves one wait); an entry's events while its queue is
///     under [`MAX_PARKED_ENTRY_FIRES`];
///   - an event a held connection picked up (`held_by`) is kept only while
///     its holder still holds the signal; once kept it is the trigger's;
///   - an event already waiting (its `fire_id`) is not kept twice.
pub async fn park(pool: &Pool, token: &str, waiting: &Waiting, held_by: Option<&str>) -> anyhow::Result<ParkAppend> {
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    let signal: Option<(bool, bool)> = tx
        .opt(
            "SELECT is_resume, ($2::text IS NULL OR (holds AND held_by = $2)) FROM signal WHERE token = $1 FOR UPDATE",
            &[&token, &held_by],
        )
        .await?;
    let Some((is_resume, held)) = signal else { return Ok(ParkAppend::Refused(ParkRefusal::RowGone)) };
    if !held {
        return Ok(ParkAppend::Refused(ParkRefusal::NotHeld));
    }
    let (queued, already): (i64, bool) = tx
        .one(
            "SELECT count(*), COALESCE(bool_or(fire_id = $2), FALSE) FROM parked_fire WHERE token = $1",
            &[&token, &waiting.fire_id],
        )
        .await?;
    if already {
        return Ok(ParkAppend::Refused(ParkRefusal::AlreadyQueued));
    }
    if is_resume && queued > 0 {
        return Ok(ParkAppend::Refused(ParkRefusal::ResumeAlreadyAnswered));
    }
    if !is_resume && queued >= MAX_PARKED_ENTRY_FIRES {
        return Ok(ParkAppend::Refused(ParkRefusal::QueueFull));
    }
    let inserted = tx
        .execute(
            "INSERT INTO parked_fire (token, fire_id, payload, caller, attempts, not_before, waits_for, failures, is_resume, skipped) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (fire_id) DO NOTHING",
            &[
                &token,
                &waiting.fire_id,
                &JsonText(&waiting.payload),
                &waiting.caller,
                &count(waiting.attempts),
                &waiting.not_before,
                &waiting.waits_for.clone().map(String::from),
                &count(waiting.failures),
                &is_resume,
                &waiting.skipped,
            ],
        )
        .await?;
    tx.commit().await?;
    crate::announce::committed(pool);
    // The id is unique across tokens: an event parked under another token
    // already (it cannot be) would read as queued.
    Ok(if inserted == 0 { ParkAppend::Refused(ParkRefusal::AlreadyQueued) } else { ParkAppend::Parked })
}

/// Outcome of [`park`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParkAppend {
    Parked,
    Refused(ParkRefusal),
}

/// Why [`park`] refused, one per guard plus the signal being gone. Each is a
/// different fact for the caller: a retry that finds its event already
/// waiting has lost nothing; a cap has refused a NEW event, which is a loss
/// the caller must say out loud; a vanished signal means the trigger or
/// the wait is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParkRefusal {
    /// The event (its `fire_id`) is already waiting.
    AlreadyQueued,
    /// A run's wait whose one answer is already waiting.
    ResumeAlreadyAnswered,
    /// An entry's queue at [`MAX_PARKED_ENTRY_FIRES`].
    QueueFull,
    /// No signal for this token.
    RowGone,
    /// The holder it was picked up under (a held connection's) no longer
    /// holds the signal: another holder serves its events.
    NotHeld,
}

/// The head of one trigger's queue, as a drain took it.
#[derive(Debug, Clone, PartialEq)]
pub struct Head {
    pub token: String,
    pub seq: i64,
    pub waiting: Waiting,
    pub is_resume: bool,
}

/// A count as its `INTEGER` column holds it.
fn count(n: u32) -> i32 {
    i32::try_from(n).unwrap_or(i32::MAX)
}

/// The columns a head is read with.
const HEAD_COLUMNS: &str = "token, seq, fire_id, payload, caller, attempts, not_before, waits_for, failures, is_resume, skipped";

/// Take the head of `token`'s queue on the caller's transaction, locked
/// for it (`FOR UPDATE SKIP LOCKED`: a head another drain holds is
/// skipped, and the row behind it is no head while it waits). `None` when
/// the queue is empty, its head is locked, or its head is not due at `now`
/// (backing off, or waiting on something no clock brings): one trigger's
/// events never overtake each other.
pub async fn take_head(tx: &impl Client, token: &str, now: i64) -> anyhow::Result<Option<Head>> {
    let row: Option<HeadRow> = tx
        .opt(
            &format!(
                "SELECT {HEAD_COLUMNS} FROM parked_fire p \
                 WHERE p.token = $1 AND p.seq = (SELECT min(q.seq) FROM parked_fire q WHERE q.token = $1) \
                   AND p.not_before <= $2 AND p.waits_for IS NULL \
                 FOR UPDATE SKIP LOCKED"
            ),
            &[&token, &now],
        )
        .await?;
    row.map(HeadRow::into_head).transpose()
}

/// The head of `token`'s queue, whatever its turn says: the same as
/// [`take_head`] for what something that happened hands over again (an
/// activation, an instance's values changing, infra coming back).
pub async fn take_head_now(tx: &impl Client, token: &str) -> anyhow::Result<Option<Head>> {
    let row: Option<HeadRow> = tx
        .opt(
            &format!(
                "SELECT {HEAD_COLUMNS} FROM parked_fire p \
                 WHERE p.token = $1 AND p.seq = (SELECT min(q.seq) FROM parked_fire q WHERE q.token = $1) \
                 FOR UPDATE SKIP LOCKED"
            ),
            &[&token],
        )
        .await?;
    row.map(HeadRow::into_head).transpose()
}

/// A head handed over: it goes.
pub async fn remove_in(tx: &impl Client, head: &Head) -> anyhow::Result<()> {
    tx.execute("DELETE FROM parked_fire WHERE token = $1 AND seq = $2", &[&head.token, &head.seq]).await?;
    Ok(())
}

/// A head that could not be handed over: it stays the head, tried again
/// as `turn` says. A head a failure stopped says when it stopped on the
/// database's clock, whatever the caller's own says: that moment is read
/// against a worker's `alive_since`, which is on the database's. It is the
/// clock as this statement runs (`clock_timestamp()`), never the start of
/// the transaction (`NOW()`): the hand-over that failed may have run inside
/// this transaction and started a worker itself, and that worker came
/// alive before the stop, so it is no reason to start the queue again.
pub async fn restamp_in(tx: &impl Client, head: &Head, turn: &Turn) -> anyhow::Result<()> {
    let stopped = turn.waits_for.as_ref().is_some_and(|waits| waits.on == UnclockedWait::Failure);
    tx.execute(
        "UPDATE parked_fire SET attempts = $3, waits_for = $5, failures = $6, \
             not_before = CASE WHEN $7 THEN EXTRACT(EPOCH FROM clock_timestamp())::BIGINT ELSE $4::bigint END \
         WHERE token = $1 AND seq = $2",
        &[
            &head.token,
            &head.seq,
            &count(turn.attempts),
            &turn.not_before,
            &turn.waits_for.clone().map(String::from),
            &count(turn.failures),
            &stopped,
        ],
    )
    .await?;
    Ok(())
}

/// Hand `answer`, the answer to the wait `token` of run `run_id`,
/// which a worker drives, to that worker, on the caller's transaction:
/// nobody but a run's worker writes the record of a run it drives. The
/// wait's signal is consumed by the caller in the same transaction, so it
/// is answered once.
pub async fn hand_answer_in(tx: &impl Client, token: &str, run_id: weft_core::RunId, answer: &weft_core::primitive::WaitAnswer) -> anyhow::Result<()> {
    let (value, skipped) = answer_row(answer);
    tx.execute(
        "INSERT INTO parked_fire (token, fire_id, payload, attempts, not_before, is_resume, run_id, skipped) \
         VALUES ($1, $2, $3, 0, 0, TRUE, $4, $5)",
        &[&token, &uuid::Uuid::new_v4(), &JsonText(&value), &run_id, &skipped],
    )
    .await?;
    Ok(())
}

/// THE answers handed to runs ([`hand_answer_in`]), as a SQL `SELECT` of
/// `(run_id, token, payload, skipped, seq)` for the runs the SQL
/// expression `runs` names (an id, or a subquery of ids). Read oldest first
/// (`ORDER BY seq`), each answer decoded with [`stored_answer`]. Every
/// reader of a run's answers ([`answers_for`], the broker's recheck of a
/// worker's runs) reads them through here.
pub fn handed_answers_sql(runs: &str) -> String {
    format!("SELECT p.run_id, p.token, p.payload, p.skipped, p.seq FROM parked_fire p WHERE p.run_id IN ({runs})")
}

/// The answers handed to run `run_id` ([`handed_answers_sql`]),
/// oldest first: what the worker driving the run takes. They go once the
/// run's record holds them (`weft_record_batch` deletes the answers a
/// batch resolves).
pub async fn answers_for(db: &impl Client, run_id: weft_core::RunId) -> anyhow::Result<Vec<(String, weft_core::primitive::WaitAnswer)>> {
    let rows: Vec<(weft_core::RunId, String, JsonText<Value>, bool, i64)> =
        db.all(&format!("{} ORDER BY seq", handed_answers_sql("$1")), &[&run_id]).await?;
    Ok(rows.into_iter().map(|(_, token, payload, skipped, _)| (token, stored_answer(payload.0, skipped))).collect())
}

struct HeadRow {
    token: String,
    seq: i64,
    fire_id: uuid::Uuid,
    payload: Value,
    caller: Option<String>,
    attempts: i32,
    not_before: i64,
    waits_for: Option<String>,
    failures: i32,
    is_resume: bool,
    skipped: bool,
}

impl FromRow for HeadRow {
    fn from_row(row: Row) -> crate::db::Result<Self> {
        Ok(Self {
            token: row.try_get("token")?,
            seq: row.try_get("seq")?,
            fire_id: row.try_get("fire_id")?,
            payload: row.try_get::<_, JsonText<Value>>("payload")?.0,
            caller: row.try_get("caller")?,
            attempts: row.try_get("attempts")?,
            not_before: row.try_get("not_before")?,
            waits_for: row.try_get("waits_for")?,
            failures: row.try_get("failures")?,
            is_resume: row.try_get("is_resume")?,
            skipped: row.try_get("skipped")?,
        })
    }
}

impl HeadRow {
    fn into_head(self) -> anyhow::Result<Head> {
        Ok(Head {
            token: self.token,
            seq: self.seq,
            waiting: Waiting {
                fire_id: self.fire_id,
                payload: self.payload,
                caller: self.caller,
                attempts: self.attempts.max(0).unsigned_abs(),
                not_before: self.not_before,
                waits_for: self.waits_for.as_deref().map(WaitsFor::parse).transpose()?,
                failures: self.failures.max(0).unsigned_abs(),
                skipped: self.skipped,
            },
            is_resume: self.is_resume,
        })
    }
}
