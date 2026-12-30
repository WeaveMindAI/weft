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
use weft_core::instance::InstanceId;
use weft_task_wire::parked_fires::{answer_row, stored_answer, Turn, Waiting, WaitsFor};

use crate::db::{Client, FromRow, JsonText, Pool, Row, Transaction};

/// The events waiting for their trigger, one row each, first in first out
/// per trigger (`seq`): the events a parked trigger keeps, the ones that
/// could not become a run yet, and the answers waiting for a run that
/// cannot take them now (it is parked behind a parked trigger, or another
/// worker drives it). A drain takes only each token's head row, for a
/// short while (`held_until`), so two drains never hand one event over at
/// once, and nothing is held in the database while it is handed over.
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
            -- What the trigger wakes with, as its JSON text
            -- (`db::JsonText`): it must come back exactly.
            payload TEXT NOT NULL,
            -- Who sent it, for a trigger somebody outside calls.
            caller TEXT,
            -- The instance whose run sent it, for an event a program sent
            -- one of its triggers: wiping that instance deletes it.
            sender_instance_id TEXT,
            -- How many times it waited for room to run, and the moment
            -- it may be tried again (`park_backoff_secs`).
            attempts INTEGER NOT NULL DEFAULT 0,
            not_before BIGINT NOT NULL,
            -- Set while it waits on something no clock brings
            -- (`WaitsFor`, `<kind>: <reason>`): a value its instance has
            -- not given, infra the run reads, connections the install has
            -- not picked, or a hand-over that kept failing. Not retried on
            -- a timer: what it waits on hands it over. Written only by a
            -- hand-over of the event from its queue (`restamp_in`), never
            -- by the park that puts it there (`park`).
            waits_for TEXT,
            -- How many hand-overs in a row failed (`Turn::next`).
            failures INTEGER NOT NULL DEFAULT 0,
            -- Set while a drain hands it over: the moment (unix seconds)
            -- that drain's hold on it runs out (`take_head`). A drain that
            -- died leaves it set, and the event is handed over again, with
            -- the same `fire_id`, once that moment has passed.
            held_until BIGINT,
            -- How many times something this event may have waited on
            -- happened (its trigger activated again, infra back, an
            -- instance's values given). Whoever hands the event over reads
            -- it with its hold and stamps what the event waits on next only
            -- when it has not moved since: a wait decided before the thing
            -- it waits on happened is not written after it.
            released INTEGER NOT NULL DEFAULT 0,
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
///
/// A park never writes a wait no clock brings (`waiting.waits_for`): the
/// worker decided that wait before the event had a row, so what it waits
/// on may have happened since, with no row for [`release`] to reach, and
/// written now nothing would hand the event over again. It goes in due at
/// once instead. When it is the head of its queue the sweep hands it over
/// again, with its row's `released` read first, and that hand-over writes
/// the wait ([`restamp_in`]); behind a head it waits its turn as it would
/// have anyway.
pub async fn park(pool: &Pool, token: &str, waiting: &Waiting, held_by: Option<&str>) -> anyhow::Result<ParkAppend> {
    Ok(match append(pool, token, waiting, held_by, false).await? {
        Ok(_) => ParkAppend::Parked,
        Err(refusal) => ParkAppend::Refused(refusal),
    })
}

/// [`park`] an entry's event in the caller's transaction, beside what else
/// has to happen with it. The caller commits, then flushes the
/// announcement (`crate::announce::committed`); on a refusal it rolls back.
pub async fn park_in(tx: &Transaction<'_>, token: &str, waiting: &Waiting) -> anyhow::Result<ParkAppend> {
    Ok(match append_in(tx, token, waiting, None, false).await? {
        Ok(_) => ParkAppend::Parked,
        Err(refusal) => ParkAppend::Refused(refusal),
    })
}

/// [`park`] an entry's event that the caller is handing to its worker
/// right now, already held by the caller ([`head_hold_secs`] from the
/// database's now), as if a drain had taken it: nobody else hands it over
/// while the hold stands, wherever it is in its queue, and the caller goes
/// on with [`hold_while`] and then removes or stamps it the way a drain
/// does. The events before it in the queue are not held back by it, and
/// it is handed over by a drain only once they are gone and its hold is.
pub async fn park_held(pool: &Pool, token: &str, waiting: &Waiting) -> anyhow::Result<Result<Head, ParkRefusal>> {
    Ok(append(pool, token, waiting, None, true).await?.map(|(seq, is_resume, held_until)| Head {
        token: token.to_string(),
        seq,
        waiting: waiting.clone(),
        is_resume,
        held_until: held_until.expect("a row parked held says until when"),
        // Its worker was asked before the row was there.
        released: None,
    }))
}

/// A new row's `seq`, whether it answers a waiting run, and its hold when
/// it was asked for.
type Appended = (i64, bool, Option<i64>);

/// The append behind [`park`] and [`park_held`], in a transaction of its
/// own.
async fn append(pool: &Pool, token: &str, waiting: &Waiting, held_by: Option<&str>, held: bool) -> anyhow::Result<Result<Appended, ParkRefusal>> {
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    let appended = append_in(&tx, token, waiting, held_by, held).await?;
    // A refusal commits too: a full queue counts what it kept back.
    tx.commit().await?;
    if appended.is_ok() {
        crate::announce::committed(pool);
    }
    Ok(appended)
}

/// [`append`] in the caller's transaction.
async fn append_in(tx: &Transaction<'_>, token: &str, waiting: &Waiting, held_by: Option<&str>, held: bool) -> anyhow::Result<Result<Appended, ParkRefusal>> {
    use ParkRefusal::*;
    let signal: Option<(bool, bool, bool)> = tx
        .opt(
            "SELECT is_resume, ($2::text IS NULL OR (holds AND held_by = $2)), holds OR wakes_for_room \
             FROM signal WHERE token = $1 FOR UPDATE",
            &[&token, &held_by],
        )
        .await?;
    let Some((is_resume, by_its_holder, source_is_asked)) = signal else { return Ok(Err(RowGone)) };
    if !by_its_holder {
        return Ok(Err(NotHeld));
    }
    let (queued, already): (i64, bool) = tx
        .one(
            "SELECT count(*), COALESCE(bool_or(fire_id = $2), FALSE) FROM parked_fire WHERE token = $1",
            &[&token, &waiting.fire_id],
        )
        .await?;
    if already {
        return Ok(Err(AlreadyQueued));
    }
    if is_resume && queued > 0 {
        return Ok(Err(ResumeAlreadyAnswered));
    }
    if !is_resume && queued >= MAX_PARKED_ENTRY_FIRES {
        // Its source may have kept it: whoever next takes an event off
        // this queue has the source asked again ([`remove_in`]), and
        // until it was, its row says it is owed. Counted, and the count only grows, so each
        // refusal is told from the ones already asked for; under the row
        // lock already held. A signal whose source nobody can ask (no
        // holder has it and its kind wakes for no room) counts nothing.
        if source_is_asked {
            tx.execute("UPDATE signal SET kept_back = kept_back + 1 WHERE token = $1", &[&token]).await?;
        }
        return Ok(Err(QueueFull));
    }
    let inserted: Option<(i64, Option<i64>)> = tx
        .opt(
            &format!(
                "INSERT INTO parked_fire (token, fire_id, payload, caller, attempts, not_before, waits_for, failures, is_resume, skipped, held_until, sender_instance_id) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, CASE WHEN $11 THEN {DB_NOW} + $12 END, $13) \
                 ON CONFLICT (fire_id) DO NOTHING RETURNING seq, held_until"
            ),
            &[
                &token,
                &waiting.fire_id,
                &JsonText(&waiting.payload),
                &waiting.caller,
                &count(waiting.attempts),
                &waiting.not_before,
                // See [`park`]: only a hand-over from the queue writes one.
                &None::<String>,
                &count(waiting.failures),
                &is_resume,
                &waiting.skipped,
                &held,
                &head_hold_secs(),
                &waiting.sender_instance.as_ref().map(InstanceId::as_str),
            ],
        )
        .await?;
    // The id is unique across tokens: an event parked under another token
    // already (it cannot be) would read as queued.
    Ok(inserted.map(|(seq, held_until)| (seq, is_resume, held_until)).ok_or(AlreadyQueued))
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
    /// When this drain's hold on it runs out (`parked_fire.held_until`).
    pub held_until: i64,
    /// `parked_fire.released` as it stood when the hold was taken
    /// ([`restamp_in`]). `None` for an event parked held ([`park_held`]):
    /// the hand-over under way asked its worker before the row was there,
    /// so nothing says what happened since, and no wait it decides that no
    /// clock brings is written.
    pub released: Option<i32>,
}

/// How long one hold on the head a drain hands over lasts: 30 seconds at
/// this install's pace. A hand-over can take longer than that (a worker
/// has that long to answer, and a queue write may follow), so the drain
/// holds the head again every [`hold_renewal_every`] while it hands it
/// over ([`hold_while`]); a drain that died leaves its head to be handed
/// over again once the hold ran out.
pub fn head_hold_secs() -> i64 {
    weft_core::time_scale::scaled_secs(30)
}

/// How often a drain holds its head again while it hands it over: a third
/// of the hold, so two renewals in a row may be late before it runs out.
/// One small write each, and only for a hand-over that lasts that long.
pub fn hold_renewal_every() -> std::time::Duration {
    std::time::Duration::from_secs(head_hold_secs().unsigned_abs()) / 3
}

/// A count as its `INTEGER` column holds it.
fn count(n: u32) -> i32 {
    i32::try_from(n).unwrap_or(i32::MAX)
}

/// The columns a head is read with.
const HEAD_COLUMNS: &str = "p.token, p.seq, p.fire_id, p.payload, p.caller, p.sender_instance_id, p.attempts, p.not_before, p.waits_for, p.failures, p.is_resume, p.skipped, p.held_until, p.released";

/// The database's clock, in unix seconds: what every hold is stamped with
/// and held against, in the statement that takes, renews or reads it, so
/// two dispatchers whose own clocks disagree still agree on who holds a
/// head. `clock_timestamp()` and never `NOW()`, which is the moment the
/// transaction began.
pub const DB_NOW: &str = "floor(extract(epoch from clock_timestamp()))::bigint";

/// The head of `token`'s queue, when no drain holds it and `takeable`
/// (SQL over the row `p`, and the caller's moment `$3` when `turn_now` is
/// given) says so: held by the caller for [`head_hold_secs`] from the
/// database's now. One statement, so of two drains that ask at once one
/// gets it. The row behind a held head is no head: one trigger's events
/// never overtake each other.
async fn hold_head(db: &impl Client, token: &str, takeable: &str, turn_now: Option<i64>) -> anyhow::Result<Option<Head>> {
    let sql = format!(
        "UPDATE parked_fire p SET held_until = {DB_NOW} + $2 \
         WHERE p.token = $1 AND p.seq = (SELECT min(q.seq) FROM parked_fire q WHERE q.token = $1) \
           AND ({takeable}) \
         RETURNING {HEAD_COLUMNS}"
    );
    let hold = head_hold_secs();
    let row: Option<HeadRow> = match turn_now {
        Some(now) => db.opt(&sql, &[&token, &hold, &now]).await?,
        None => db.opt(&sql, &[&token, &hold]).await?,
    };
    row.map(HeadRow::into_head).transpose()
}

/// Take the head of `token`'s queue, held for the caller for
/// [`head_hold_secs`] with no transaction left open. `None` when the queue
/// is empty, a drain holds its head, or its head is not due (backing off
/// at `now`, the clock its turn was stamped on, or waiting on something
/// no clock brings). A head whose hold ran out, on the database's clock,
/// is due whatever its turn says: the drain that held it died handing it
/// over, and nothing else would hand it over again.
pub async fn take_head(db: &impl Client, token: &str, now: i64) -> anyhow::Result<Option<Head>> {
    let takeable = format!("p.held_until <= {DB_NOW} OR (p.held_until IS NULL AND p.not_before <= $3 AND p.waits_for IS NULL)");
    hold_head(db, token, &takeable, Some(now)).await
}

/// The head of `token`'s queue, whatever its turn says: the same as
/// [`take_head`] for what something that happened hands over again (an
/// activation, an instance's values changing, infra coming back).
pub async fn take_head_now(db: &impl Client, token: &str) -> anyhow::Result<Option<Head>> {
    hold_head(db, token, &format!("p.held_until IS NULL OR p.held_until <= {DB_NOW}"), None).await
}

/// A head handed over: it goes, while the caller's hold on it is the one
/// written. `None` when it ran out and another drain took the head: that
/// drain says what becomes of it, and the caller stops. Else what the
/// source is owed ([`OWED_SQL`]), read by the removal itself, so an event
/// refused while this head was being handed over is counted: more than
/// 0, and the caller, who just made room, has the source asked.
///
/// The count is read as the statement found it when it started. An event
/// refused in the instant the statement runs (its park counted the queue
/// before this removal was committed, and committed after this statement
/// began) is not in it: it stays owed on the signal's row, and the next
/// removal from this queue reads it. Reading it again here would cost every removal a
/// query, and locking the signal's row after the queued event's would
/// cross the order a signal's deletion takes them in
/// (`parked_fire_drop_with_signal`).
pub async fn remove_in(db: &impl Client, head: &Head) -> anyhow::Result<Option<i64>> {
    Ok(db
        .scalar_opt(
            &format!(
                "DELETE FROM parked_fire WHERE token = $1 AND seq = $2 AND held_until = $3 \
                 RETURNING COALESCE((SELECT {OWED_SQL} FROM signal s WHERE s.token = $1), 0)"
            ),
            &[&head.token, &head.seq, &head.held_until],
        )
        .await?)
}

/// Hold `head` again from the database's now, for a hand-over still
/// going. `false` when the caller's hold is no longer the one written (it
/// ran out and another drain took the head): the head is not the caller's
/// any more.
pub async fn renew(db: &impl Client, head: &mut Head) -> anyhow::Result<bool> {
    let until: Option<i64> = db
        .scalar_opt(
            &format!("UPDATE parked_fire SET held_until = {DB_NOW} + $4 WHERE token = $1 AND seq = $2 AND held_until = $3 RETURNING held_until"),
            &[&head.token, &head.seq, &head.held_until, &head_hold_secs()],
        )
        .await?;
    if let Some(until) = until {
        head.held_until = until;
    }
    Ok(until.is_some())
}

/// What [`held_while`] holds again: a head on its row, or a test's stand-in.
pub trait Held {
    /// `Ok(false)`: the hold is another's now.
    fn hold_again(&mut self) -> impl std::future::Future<Output = anyhow::Result<bool>> + Send;
}

struct HeldHead<'a, C: Client> {
    db: &'a C,
    head: &'a mut Head,
}

impl<C: Client + Sync> Held for HeldHead<'_, C> {
    async fn hold_again(&mut self) -> anyhow::Result<bool> {
        renew(self.db, self.head).await
    }
}

/// Run `work`, the hand-over of `head`, holding the head again every
/// `every` until it ends ([`renew`]). `None` when the hold was lost:
/// `work` is stopped where it was and the head is another drain's.
pub async fn hold_while<T>(
    db: &impl Client,
    head: &mut Head,
    every: std::time::Duration,
    work: impl std::future::Future<Output = T>,
) -> anyhow::Result<Option<T>> {
    held_while(HeldHead { db, head }, every, work).await
}

/// [`hold_while`] over anything held. A renewal that could not be written
/// is tried once more at the next one, which a hold three renewals long
/// still has room for; a second in a row stops `work` and fails: the hold
/// runs out, and the sweep hands the head over again under the same fire
/// id.
///
/// A renewal that was written while its answer was lost on the way back
/// reads here as one that failed, and the row now carries a hold this
/// caller never learned. The next renewal finds another hold than the one
/// it knows and answers that the hold is lost: `work` is stopped though
/// nobody else took the event. Nothing is lost by it: that hold runs out
/// and the sweep hands the event over again, under the same fire id.
pub async fn held_while<T>(mut held: impl Held, every: std::time::Duration, work: impl std::future::Future<Output = T>) -> anyhow::Result<Option<T>> {
    tokio::pin!(work);
    let mut failed_before = false;
    loop {
        tokio::select! {
            done = &mut work => return Ok(Some(done)),
            _ = tokio::time::sleep(every) => match held.hold_again().await {
                Ok(true) => failed_before = false,
                Ok(false) => return Ok(None),
                Err(e) if failed_before => return Err(e.context("hold the head of a trigger's queue again, twice in a row")),
                Err(e) => {
                    tracing::warn!(target: "weft_task_store::parked_fires", error = %format!("{e:#}"), "could not hold the head of a trigger's queue again; trying once more before its hold runs out");
                    failed_before = true;
                }
            },
        }
    }
}

/// A head that could not be handed over: it stays the head, let go of and
/// tried again as `turn` says. Nothing is written when the caller's hold
/// ran out and another drain took the head: its turn is that drain's to
/// say.
///
/// A turn that waits on something no clock brings is written only when
/// nothing the event may wait on happened since the caller took its hold
/// (`parked_fire.released` has not moved): the worker decided that wait
/// before it happened, and written after it, nothing would hand the event
/// over again. The event is then let go of, due at once, and the next
/// hand-over asks the worker again. The same holds for an event whose
/// hand-over began before it had a row (`head.released` is `None`).
///
/// A head a failure stopped says when it stopped on the database's clock,
/// whatever the caller's own says: that moment is read against a worker's
/// `alive_since`, which is on the database's. It is the clock as this
/// statement runs (`clock_timestamp()`), never the start of a transaction
/// (`NOW()`): the hand-over that failed may have started a worker itself,
/// and that worker came alive before the stop, so it is no reason to
/// start the queue again.
pub async fn restamp_in(db: &impl Client, head: &Head, turn: &Turn) -> anyhow::Result<Restamped> {
    let stopped = turn.waits_for.as_ref().is_some_and(|waits| waits.on == UnclockedWait::Failure);
    let stamped = db
        .execute(
            "UPDATE parked_fire SET attempts = $3, waits_for = $5, failures = $6, held_until = NULL, \
                    not_before = CASE WHEN $9 THEN EXTRACT(EPOCH FROM clock_timestamp())::BIGINT ELSE $4::bigint END \
             WHERE token = $1 AND seq = $2 AND held_until = $7 AND (released = $8::int OR $5::text IS NULL)",
            &[
                &head.token,
                &head.seq,
                &count(turn.attempts),
                &turn.not_before,
                &turn.waits_for.clone().map(String::from),
                &count(turn.failures),
                &head.held_until,
                &head.released,
                &stopped,
            ],
        )
        .await?;
    if stamped > 0 {
        return Ok(Restamped::AsGiven);
    }
    if turn.waits_for.is_none() {
        return Ok(Restamped::LostHold);
    }
    let let_go = db
        .execute(
            "UPDATE parked_fire SET waits_for = NULL, not_before = 0, held_until = NULL WHERE token = $1 AND seq = $2 AND held_until = $3",
            &[&head.token, &head.seq, &head.held_until],
        )
        .await?;
    Ok(match let_go {
        0 => Restamped::LostHold,
        _ => Restamped::DueAtOnce,
    })
}

/// What [`restamp_in`] wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restamped {
    /// The turn, as given.
    AsGiven,
    /// The turn waited on something no clock brings, decided before what
    /// it waits on may have happened: the wait is not written, and the
    /// event is let go of, due at once.
    DueAtOnce,
    /// Nothing: the caller's hold ran out and another drain took the event.
    LostHold,
}

/// Something the queued events of `tokens` may wait on happened: the ones
/// waiting on it (`waits`, SQL over the row `p`) wait no more and are due
/// at once, wherever they are in their queue and whoever holds its head,
/// and a held one is marked ([`restamp_in`]) so the wait its hand-over may
/// still bring back is not written. Answers the tokens that had one.
///
/// The rows are locked in [`QUEUE_ORDER`] before any is written, as every
/// statement that writes rows of several queues at once does: two of them
/// over the same rows then wait on each other in one direction only, where
/// each taking them in the order it found them could leave both waiting
/// for a row the other holds.
pub async fn release(db: &impl Client, tokens: &[String], waits: &str) -> anyhow::Result<Vec<String>> {
    Ok(db
        .scalars(
            &format!(
                "WITH locked AS ( \
                     SELECT p.token, p.seq FROM parked_fire p \
                     WHERE p.token = ANY($1) AND p.run_id IS NULL AND (({waits}) OR p.held_until IS NOT NULL) \
                     ORDER BY {QUEUE_ORDER} FOR UPDATE), \
                 released AS ( \
                     UPDATE parked_fire p SET released = p.released + 1, \
                            waits_for = CASE WHEN {waits} THEN NULL ELSE p.waits_for END, \
                            not_before = CASE WHEN {waits} THEN 0 ELSE p.not_before END \
                     FROM locked l WHERE p.token = l.token AND p.seq = l.seq \
                     RETURNING p.token) \
                 SELECT DISTINCT token FROM released"
            ),
            &[&tokens],
        )
        .await?)
}

/// What the source of the signal `s` is owed, in SQL: `s.kept_back`, how
/// many events found its queue full since it was registered, when that is
/// past the count its source was last asked again at (`s.asked_upto`),
/// else 0. Both counts only grow, so neither can be mistaken for an older
/// value of itself.
pub const OWED_SQL: &str = "CASE WHEN s.kept_back > s.asked_upto THEN s.kept_back ELSE 0 END";

/// SQL true for the signal `alias` when its source is owed an ask
/// ([`OWED_SQL`]) and its queue has room for what it kept: what whoever
/// looks at the row anyway reads to know the ask is still to make (a
/// holder's look, the dispatcher's sweep). The queue is counted only for
/// a signal that is owed.
pub fn owed_with_room_sql(alias: &str) -> String {
    format!(
        "CASE WHEN {alias}.kept_back > {alias}.asked_upto \
              THEN (SELECT count(*) FROM parked_fire q WHERE q.token = {alias}.token) < {MAX_PARKED_ENTRY_FIRES} \
              ELSE FALSE END"
    )
}

/// The source of `token` was asked again for the events that found its
/// queue full, the first `seen` of them, as whoever asked read it: those
/// are owed nothing more. An event refused since then is past `seen`, so
/// it stays owed, and an asker slower than another, saying an older
/// count, takes nothing back. For a source the listener wakes, written by
/// the dispatcher once the listener took the call; a source a holder
/// keeps connected is written as asked by the holder's own question
/// ([`with_room`]), never by the note that tells the holders. Whoever
/// dies or fails before leaves the source owed on its row, where the
/// next look at it finds it: it is asked twice rather than never.
pub async fn asked_again(db: &impl Client, token: &str, seen: i64) -> anyhow::Result<()> {
    db.execute("UPDATE signal SET asked_upto = $2 WHERE token = $1 AND asked_upto < $2", &[&token, &seen]).await?;
    Ok(())
}

/// Holder `held_by` asks about room: which of its signals it asks the
/// source of again. Those are the ones of `tokens` (its connections with
/// an event waiting for room, as it saw them before it called) whose
/// queue has room now, and every signal this call writes as asked.
///
/// THE place a source a holder keeps connected is written as asked: in
/// the same statement, every signal that holder holds whose source is
/// owed an ask and whose queue has room is marked asked up to its count,
/// the ones it named and the ones it did not. Each one written is
/// answered too, named or not: a connection the holder saw idle may have
/// offered an event and been refused since, and its source is then owed
/// the ask this call writes down, so the holder must make it. A holder
/// that never gets through leaves its signals owed. One whose answer was
/// lost asks again and is answered the ones it names with room: its
/// tasks that wait are the ones it names. The rows it writes are locked
/// first, in token order, the order a holder's look takes its rows in.
pub async fn with_room(db: &impl Client, tokens: &[String], held_by: &str) -> anyhow::Result<Vec<String>> {
    Ok(db
        .scalars(
            "WITH owed AS ( \
                 SELECT s.token, s.kept_back FROM signal s \
                 WHERE s.holds AND s.held_by = $2 AND s.kept_back > s.asked_upto \
                   AND (SELECT count(*) FROM parked_fire p WHERE p.token = s.token) < $3 \
                 ORDER BY s.token FOR UPDATE OF s), \
             asked AS ( \
                 UPDATE signal s SET asked_upto = o.kept_back FROM owed o \
                 WHERE s.token = o.token AND s.asked_upto < o.kept_back) \
             SELECT s.token FROM signal s WHERE s.token = ANY($1) AND s.holds AND s.held_by = $2 \
               AND (SELECT count(*) FROM parked_fire p WHERE p.token = s.token) < $3 \
             UNION SELECT token FROM owed",
            &[&tokens, &held_by, &MAX_PARKED_ENTRY_FIRES],
        )
        .await?)
}

/// The order in which a statement that writes rows of several queues at
/// once locks them first (over the row `p`): see [`release`].
// SYNC: QUEUE_ORDER <-> crates/weft-dispatcher/src/store/postgres.rs (HELD_ARRIVALS_DELETE)
pub const QUEUE_ORDER: &str = "p.token, p.seq";

/// Let go of a head taken and not handed over, its turn as it was.
pub async fn let_go(db: &impl Client, head: &Head) -> anyhow::Result<()> {
    db.execute(
        "UPDATE parked_fire SET held_until = NULL WHERE token = $1 AND seq = $2 AND held_until = $3",
        &[&head.token, &head.seq, &head.held_until],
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
    sender_instance_id: Option<String>,
    attempts: i32,
    not_before: i64,
    waits_for: Option<String>,
    failures: i32,
    is_resume: bool,
    skipped: bool,
    held_until: i64,
    released: i32,
}

impl FromRow for HeadRow {
    fn from_row(row: Row) -> crate::db::Result<Self> {
        Ok(Self {
            token: row.try_get("token")?,
            seq: row.try_get("seq")?,
            fire_id: row.try_get("fire_id")?,
            payload: row.try_get::<_, JsonText<Value>>("payload")?.0,
            caller: row.try_get("caller")?,
            sender_instance_id: row.try_get("sender_instance_id")?,
            attempts: row.try_get("attempts")?,
            not_before: row.try_get("not_before")?,
            waits_for: row.try_get("waits_for")?,
            failures: row.try_get("failures")?,
            is_resume: row.try_get("is_resume")?,
            skipped: row.try_get("skipped")?,
            held_until: row.try_get("held_until")?,
            released: row.try_get("released")?,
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
                sender_instance: self.sender_instance_id.map(InstanceId::new).transpose().map_err(anyhow::Error::msg)?,
                attempts: self.attempts.max(0).unsigned_abs(),
                not_before: self.not_before,
                waits_for: self.waits_for.as_deref().map(WaitsFor::parse).transpose()?,
                failures: self.failures.max(0).unsigned_abs(),
                skipped: self.skipped,
            },
            is_resume: self.is_resume,
            held_until: self.held_until,
            released: Some(self.released),
        })
    }
}
#[cfg(test)]
mod renewal_tests {
    use super::*;

    /// What each renewal answers, in order; the last one for every later
    /// one. Counts the renewals asked.
    struct Scripted(Vec<Result<bool, &'static str>>, usize);

    impl Held for &mut Scripted {
        async fn hold_again(&mut self) -> anyhow::Result<bool> {
            let answer = self.0[self.1.min(self.0.len() - 1)];
            self.1 += 1;
            answer.map_err(|why| anyhow::anyhow!(why))
        }
    }

    /// One renewal that could not be written is tried once more, and the
    /// hand-over goes on; two in a row stop it and fail; a hold found lost
    /// stops it at once.
    #[tokio::test(start_paused = true)]
    async fn a_renewal_that_fails_once_is_tried_once_more() {
        let every = std::time::Duration::from_secs(10);
        let lasting = |secs| tokio::time::sleep(std::time::Duration::from_secs(secs));

        let mut held = Scripted(vec![Err("the database was away"), Ok(true)], 0);
        assert_eq!(held_while(&mut held, every, lasting(25)).await.unwrap(), Some(()), "the hand-over ran to its end");
        assert_eq!(held.1, 2);

        let mut held = Scripted(vec![Err("the database is away")], 0);
        let failed = held_while(&mut held, every, lasting(55)).await.unwrap_err();
        assert!(format!("{failed:#}").contains("twice in a row"), "{failed:#}");
        assert_eq!(held.1, 2, "stopped at the second, with a renewal's time left in the hold");

        let mut held = Scripted(vec![Ok(true), Err("away"), Ok(true), Err("away"), Ok(true)], 0);
        assert_eq!(held_while(&mut held, every, lasting(55)).await.unwrap(), Some(()), "two failures apart are each tried again");

        let mut held = Scripted(vec![Ok(false)], 0);
        assert_eq!(held_while(&mut held, every, std::future::pending::<()>()).await.unwrap(), None);
        assert_eq!(held.1, 1);
    }
}
