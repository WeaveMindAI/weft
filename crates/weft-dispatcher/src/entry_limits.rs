//! The install's own flood guard: an address that keeps guessing tokens at
//! the dispatcher's own token doors (a form's, an instance's, a program's)
//! is refused for the rest of the minute. A trigger's limits (per caller,
//! per minute, at once) are counted at its worker's door for every way
//! work arrives (`weft_engine::door::limits`); this reads their refusals
//! for `weft status`.
//!
//! The counts live in an UNLOGGED table in Postgres, so every dispatcher
//! replica counts in the same number (a crash may lose the current minute's
//! counts, which only ever lets a few extra calls through). A call that
//! presents a working token costs the guard no query: each replica
//! remembers the addresses the count told it are past the bound
//! ([`Blocked`]), and the count is only written, and read back, when a
//! token is refused. What the whole install allows (the trusted proxy
//! hops, the token-guessing bound) is [`EdgeConfig`], install config.

use std::net::IpAddr;

use anyhow::{Context, Result};
use weft_task_store::db::{Client, Pool};

pub use weft_core::signal::limits::{Limited, Refused, WINDOW_SECS};
use weft_core::signal::limits::window;

pub static GROUP: weft_task_store::SchemaGroup = weft_task_store::SchemaGroup {
    name: "entry_rate",
    tables: &["entry_rate"],
    ddl: &[
        // One counter per (key, minute). UNLOGGED: a crash loses the
        // current minute's counts, which only lets a few extra calls
        // through, and every hit skips the write-ahead log.
        r#"CREATE UNLOGGED TABLE IF NOT EXISTS entry_rate (
            key TEXT NOT NULL,
            window_start BIGINT NOT NULL,
            hits INTEGER NOT NULL,
            PRIMARY KEY (key, window_start)
        )"#,
        // Count one hit on a key in a minute, and answer its hits so far,
        // this one included. The increment and the read are one statement,
        // so two replicas counting at once each see the other's hit. The
        // minutes that no longer count (every one before the last two)
        // go first: a hit is rare (a refused token), so the table is kept
        // small by the writes that fill it.
        // SYNC: 60 <-> weft_core::signal::limits::WINDOW_SECS
        r#"CREATE OR REPLACE FUNCTION weft_rate_hit(p_key TEXT, p_window_start BIGINT) RETURNS INTEGER AS $$
            DELETE FROM entry_rate WHERE window_start < p_window_start - 60;
            INSERT INTO entry_rate (key, window_start, hits) VALUES (p_key, p_window_start, 1)
            ON CONFLICT (key, window_start) DO UPDATE SET hits = entry_rate.hits + 1
            RETURNING hits
            $$ LANGUAGE sql"#,
    ],
    seed: &[],
    data_steps: &[],
};

/// What the whole install allows at its public edge: the install config's.
pub use weft_platform_traits::config::EdgeConfig;


/// Count one hit on `key` in the current minute (`weft_rate_hit`): its
/// hits so far, this one included, and the seconds left in the minute.
async fn count(db: &impl Client, key: &str, now: i64) -> Result<(i64, u64)> {
    let (start, left) = window(now);
    let hits: i32 = db.scalar("SELECT weft_rate_hit($1, $2)", &[&key, &start]).await.context("count a public call")?;
    Ok((hits as i64, left))
}

/// A door that checks a token. Each keeps its own count of refused
/// tokens per address, so an address blocked at one is not blocked at
/// the other: a website whose visitors follow dead links to its
/// programs still reaches the management API from that address.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Door {
    /// The doors a caller's token opens (signals, instances, programs).
    #[default]
    Tokens,
    /// The management API, which an operator key opens.
    Management,
}

impl Door {
    /// The count of tokens this door refused from `address`.
    fn count_key(self, address: IpAddr) -> String {
        match self {
            Door::Tokens => format!("bad:{address}"),
            Door::Management => format!("bad-key:{address}"),
        }
    }
}

/// The addresses this replica knows are past the bound of refused tokens
/// at one door, each with the minute it is blocked for. Learned from the shared count
/// ([`note_invalid_token`]), so it holds nothing Postgres does not: a
/// replica that has not refused the address since it passed the bound
/// lets one more guess through, then learns it too.
#[derive(Default)]
pub struct Blocked {
    door: Door,
    minutes: std::sync::Mutex<std::collections::HashMap<IpAddr, i64>>,
}

impl Blocked {
    /// The addresses blocked at `door`, none yet.
    pub fn at(door: Door) -> Self {
        Self { door, minutes: Default::default() }
    }


    /// Whether `address` is blocked at `now`, and for how long still.
    pub fn refused(&self, address: IpAddr, now: i64) -> Option<Refused> {
        let (start, left) = window(now);
        let blocked = self.minutes.lock().expect("blocked addresses").get(&address) == Some(&start);
        blocked.then_some(Refused { retry_after_secs: left, reason: Limited::InvalidTokens })
    }

    /// Remember `address` as blocked for the minute starting at `start`,
    /// and forget every address blocked for an earlier one. A request
    /// that began in an earlier minute and is only counted now never
    /// replaces the block of a later one.
    fn block(&self, address: IpAddr, start: i64) {
        let mut blocked = self.minutes.lock().expect("blocked addresses");
        let latest = blocked.values().copied().max().map_or(start, |known| known.max(start));
        blocked.retain(|_, minute| *minute >= latest);
        if start == latest {
            blocked.insert(address, start);
        }
    }
}

tokio::task_local! {
    /// Whether the call a token door is answering presented a token that
    /// is none: set by the lookup that found no such token
    /// ([`note_unknown_token`]), read by the layer that counts guesses
    /// ([`answer_noting_unknown_token`]).
    static UNKNOWN_TOKEN: std::cell::Cell<bool>;
}

/// Say that the token this call presented is none weft knows: the one
/// thing that counts as a guess. Called by the lookup itself, where a
/// missing row is seen, so no answer's status is ever read as one: a
/// right token asking for a wait that is gone, or for an entry it may
/// not start here, is refused without counting. Outside a layer that
/// counts guesses (a test) it does nothing.
pub fn note_unknown_token() {
    let _ = UNKNOWN_TOKEN.try_with(|unknown| unknown.set(true));
}

/// Run `answer`, and say with what it answered whether a lookup inside it
/// called [`note_unknown_token`].
pub async fn answer_noting_unknown_token<T>(answer: impl std::future::Future<Output = T>) -> (T, bool) {
    UNKNOWN_TOKEN
        .scope(std::cell::Cell::new(false), async {
            let answered = answer.await;
            (answered, UNKNOWN_TOKEN.with(std::cell::Cell::get))
        })
        .await
}

/// Count one token refused from `address` at `blocked`'s door, when the install bounds them.
/// The refusal that reaches the bound blocks the address for the rest of
/// the minute; one past it (the address was already blocked, and this
/// replica had not heard) is answered as blocked, which is what comes
/// back.
pub async fn note_invalid_token(pool: &Pool, edge: &EdgeConfig, blocked: &Blocked, address: IpAddr, now: i64) -> Result<Option<Refused>> {
    let Some(limit) = edge.invalid_tokens_per_minute else { return Ok(None) };
    let (hits, left) = count(pool, &blocked.door.count_key(address), now).await?;
    if hits < limit as i64 {
        return Ok(None);
    }
    blocked.block(address, window(now).0);
    Ok((hits > limit as i64).then_some(Refused { retry_after_secs: left, reason: Limited::InvalidTokens }))
}

/// Run `check`, which looks up the token of a call from `address` at
/// `blocked`'s door, unless the address is blocked there. A check whose
/// lookup found no such token ([`note_unknown_token`]) is counted, and
/// refused once the address is past the bound. A check that knew its
/// token costs no query here.
pub async fn stopping_guesses<T>(
    pool: &Pool,
    edge: &EdgeConfig,
    blocked: &Blocked,
    address: IpAddr,
    now: i64,
    check: impl std::future::Future<Output = T>,
) -> Result<T, Refused> {
    if let Some(refused) = blocked.refused(address, now) {
        return Err(refused);
    }
    let (checked, unknown_token) = answer_noting_unknown_token(check).await;
    if !unknown_token {
        return Ok(checked);
    }
    match note_invalid_token(pool, edge, blocked, address, now).await {
        Ok(Some(refused)) => Err(refused),
        Ok(None) => Ok(checked),
        // A lost count only lets one more guess through, and the check's
        // own refusal is the answer either way.
        Err(e) => {
            tracing::warn!(target: "weft_dispatcher::api", error = %e, "could not count a refused token");
            Ok(checked)
        }
    }
}

/// Refusals of the entry `token` in this minute and the one before, by
/// the limit that refused them, as the project's workers' doors counted
/// them (`door_count`, each copy's total, summed). Read for `project`
/// only: a worker writes the keys it is handed, and another project's
/// worker naming this entry's token counts for nothing.
pub async fn recent_refusals(pool: &Pool, project: uuid::Uuid, token: &str, now: i64) -> Result<Vec<(Limited, u64)>> {
    let (start, _) = window(now);
    let mut out = Vec::new();
    for reason in Limited::ALL {
        let hits: Option<i64> = pool
            .scalar(
                "SELECT SUM(hits)::BIGINT FROM door_count WHERE key = $1 AND window_start >= $2 AND project_id = $3",
                &[&reason.refusal_key(token), &(start - WINDOW_SECS), &project],
            )
            .await
            .context("read refusals")?;
        if let Some(hits) = hits.filter(|h| *h > 0) {
            out.push((reason, hits as u64));
        }
    }
    Ok(out)
}

/// How many runs each of the project's triggers started, and how many of
/// those failed, in this minute and the one before, by trigger token, as
/// the doors that started them counted (`door_count`). An unrecorded run
/// leaves no row of its own when it goes well, so this is where it is
/// seen.
pub async fn recent_runs(pool: &Pool, project: uuid::Uuid, now: i64) -> Result<std::collections::HashMap<String, (u64, u64)>> {
    let (start, _) = window(now);
    let rows: Vec<(String, i64)> = pool
        .all(
            "SELECT key, SUM(hits)::BIGINT FROM door_count \
             WHERE project_id = $1 AND window_start >= $2 AND (key LIKE 'ran:%' OR key LIKE 'failed:%') \
             GROUP BY key",
            &[&project, &(start - WINDOW_SECS)],
        )
        .await
        .context("read run counts")?;
    let mut runs: std::collections::HashMap<String, (u64, u64)> = std::collections::HashMap::new();
    for (key, hits) in rows {
        let hits = hits.max(0) as u64;
        match key.split_once(':') {
            Some(("ran", token)) => runs.entry(token.to_string()).or_default().0 += hits,
            Some(("failed", token)) => runs.entry(token.to_string()).or_default().1 += hits,
            _ => {}
        }
    }
    Ok(runs)
}

/// The fires and calls each of the project's triggers dropped in this
/// minute and the one before, by the activation the trigger's signal is
/// governed by, with the reason of the newest minute's count (any
/// counter's, when several dropped in it). A dropped fire was
/// acknowledged, so this is the only trace it leaves outside the log.
// SYNC: 'dropped:' <-> weft_core::signal::limits::dropped_key
pub async fn dropped(
    pool: &Pool,
    project: uuid::Uuid,
    now: i64,
) -> Result<std::collections::BTreeMap<weft_core::activation::ActivationKey, weft_core::projects::Dropped>> {
    let (start, _) = window(now);
    let rows: Vec<(String, Option<String>, i64, Option<String>)> = pool
        .all(
            "SELECT s.activation_trigger, s.instance_id, SUM(c.hits)::BIGINT, \
                    (array_agg(c.reason ORDER BY c.window_start DESC) FILTER (WHERE c.reason IS NOT NULL))[1] \
             FROM door_count c JOIN signal s ON c.key = 'dropped:' || s.token \
             WHERE c.project_id = $1 AND s.project_id = $1 AND c.window_start >= $2 \
               AND c.key LIKE 'dropped:%' AND s.activation_trigger IS NOT NULL \
             GROUP BY s.activation_trigger, s.instance_id",
            &[&project, &(start - WINDOW_SECS)],
        )
        .await
        .context("read what triggers dropped")?;
    let mut dropped = std::collections::BTreeMap::new();
    for (trigger, instance, count, reason) in rows {
        if count <= 0 {
            continue;
        }
        let instance = instance
            .map(weft_core::instance::InstanceId::new)
            .transpose()
            .map_err(|e| anyhow::anyhow!("signal.instance_id for trigger {trigger}: {e}"))?;
        // A drop is counted with its reason in one write, so a count
        // without a reason is a row nothing of this release wrote.
        let last_reason = reason.with_context(|| format!("trigger {trigger}'s dropped fires and calls were counted with no reason"))?;
        let key = weft_core::activation::ActivationKey::new(trigger, weft_core::instance::Owner::from_instance(instance));
        dropped.insert(key, weft_core::projects::Dropped { count: count as u64, last_reason });
    }
    Ok(dropped)
}

/// The `429` a refused call gets: which limit, and when to come back.
pub fn too_many(refused: Refused) -> axum::response::Response {
    use axum::response::IntoResponse;
    refused.too_many_answer().into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_is_the_minute_and_what_is_left_of_it() {
        assert_eq!(window(120), (120, 60));
        assert_eq!(window(179), (120, 1));
        assert_eq!(window(150), (120, 30));
        assert_eq!(Limited::from_slug(Limited::AtOnce.slug()), Some(Limited::AtOnce));
    }

    /// A blocked address is refused until its minute ends, with the
    /// seconds left; another address, and the next minute, are not.
    #[test]
    fn a_blocked_address_is_refused_for_the_rest_of_its_minute() {
        let blocked = Blocked::default();
        let guessing: IpAddr = "203.0.113.9".parse().unwrap();
        let other: IpAddr = "203.0.113.10".parse().unwrap();
        assert!(blocked.refused(guessing, 130).is_none());
        blocked.block(guessing, 120);
        let refused = blocked.refused(guessing, 150).expect("blocked");
        assert_eq!((refused.retry_after_secs, refused.reason), (30, Limited::InvalidTokens));
        assert!(blocked.refused(other, 150).is_none());
        assert!(blocked.refused(guessing, 180).is_none(), "the next minute starts clean");
        // A later minute's block drops the ones before it.
        blocked.block(other, 180);
        assert_eq!(blocked.minutes.lock().unwrap().len(), 1);
    }

    /// A slow request that began last minute and is counted only now
    /// never replaces this minute's block with the older one.
    #[test]
    fn a_block_from_an_earlier_minute_never_replaces_a_later_one() {
        let blocked = Blocked::default();
        let guessing: IpAddr = "203.0.113.9".parse().unwrap();
        let other: IpAddr = "203.0.113.10".parse().unwrap();
        blocked.block(guessing, 180);
        blocked.block(guessing, 120);
        assert!(blocked.refused(guessing, 200).is_some(), "still blocked for the minute it is in");
        // Nor does it drop another address's block of this minute, or
        // leave a block of a minute already over.
        blocked.block(other, 120);
        assert!(blocked.refused(guessing, 200).is_some());
        assert_eq!(blocked.minutes.lock().unwrap().len(), 1);
    }

    /// A wrong operator key and a wrong caller token from one address
    /// are counted in different rows.
    #[test]
    fn each_door_counts_under_its_own_key() {
        let address: IpAddr = "203.0.113.9".parse().unwrap();
        assert_ne!(Door::Tokens.count_key(address), Door::Management.count_key(address));
        assert_eq!(Blocked::default().door, Door::Tokens);
        assert_eq!(Blocked::at(Door::Management).door, Door::Management);
    }

    /// Only a lookup that found no such token marks a call as a guess,
    /// and only inside the layer that asked.
    #[tokio::test]
    async fn only_a_lookup_that_found_no_token_marks_the_call() {
        assert_eq!(answer_noting_unknown_token(async { 404 }).await, (404, false), "a refusal by itself is no guess");
        let guessed = answer_noting_unknown_token(async {
            note_unknown_token();
            401
        })
        .await;
        assert_eq!(guessed, (401, true));
        assert_eq!(answer_noting_unknown_token(async { 200 }).await, (200, false), "the mark does not outlive its call");
        // Outside the layer it does nothing.
        note_unknown_token();
    }
}
