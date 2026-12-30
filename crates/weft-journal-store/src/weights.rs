//! The outputs of a project that came close to what a wire carries, or
//! were cut to fit it (`output_weight`): what `weft status` lists. One row
//! per project, node and port, whatever its runs do, written beside the
//! batch whose record says so (`weft_journal::record::Written::weighed`),
//! or that carries it for a run which keeps no record
//! (`weft_journal::frame::BatchHead::weighed`), and only for such a batch,
//! so an ordinary one does nothing here.

use weft_journal::record::{Fate, Weighed};
use weft_task_store::db::Client;

use crate::record::Recorded;

/// An output already on its row is written again only this many seconds
/// after the last time, or when it is cut for the first time. In between,
/// each batch that carries it costs one read, which takes no lock.
const AGAIN_SECS: i64 = 60;

/// How long `weft status` goes on naming an output that was not heavy
/// since: a month, long enough for a program that runs once a week, short
/// enough that a node fixed long ago is not blamed for ever.
const KEPT_SECS: i64 = 30 * 86400;

/// Note `weighed`, outputs of `project`, on their rows. An output that was
/// cut stays said as cut while it only comes close. An output whose row is
/// recent enough is only read, and with nothing left to write no row is
/// locked. Nothing is written for a project that is gone or being removed:
/// its row is locked before a write, so a removal either waits and deletes
/// what this wrote, or is seen here.
pub async fn note(db: &impl Client, project: uuid::Uuid, weighed: &[Weighed]) -> anyhow::Result<()> {
    if weighed.is_empty() {
        return Ok(());
    }
    let weighed = Weighed::one_per_output(weighed.iter().cloned());
    let nodes: Vec<&str> = weighed.iter().map(|w| w.node_id.as_str()).collect();
    let ports: Vec<&str> = weighed.iter().map(|w| w.port.as_str()).collect();
    let bytes: Vec<i64> = weighed.iter().map(|w| w.bytes).collect();
    let cut: Vec<bool> = weighed.iter().map(|w| w.cut).collect();
    let at: Vec<i64> = weighed.iter().map(|w| w.at_unix).collect();
    db.execute(
        &format!(
            "WITH due AS MATERIALIZED ( \
                 SELECT w.* FROM unnest($2::text[], $3::text[], $4::bigint[], $5::boolean[], $6::bigint[]) AS w(node_id, port, bytes, cut, at_unix) \
                 WHERE NOT EXISTS ( \
                     SELECT 1 FROM output_weight had \
                     WHERE had.project_id = $1 AND had.node_id = w.node_id AND had.port = w.port AND NOT {read}) \
             ), p AS MATERIALIZED ( \
                 SELECT id FROM project WHERE id = $1 AND NOT removing AND EXISTS (SELECT 1 FROM due) FOR KEY SHARE \
             ) \
             INSERT INTO output_weight AS had (project_id, node_id, port, bytes, cut, at_unix) \
             SELECT p.id, due.node_id, due.port, due.bytes, due.cut, due.at_unix FROM p, due ORDER BY due.node_id, due.port \
             ON CONFLICT (project_id, node_id, port) DO UPDATE \
                 SET bytes = EXCLUDED.bytes, cut = EXCLUDED.cut, at_unix = EXCLUDED.at_unix \
                 WHERE {written}",
            read = due("w"),
            written = due("EXCLUDED"),
        ),
        &[&project, &nodes, &ports, &bytes, &cut, &at, &AGAIN_SECS, &KEPT_SECS],
    )
    .await?;
    Ok(())
}

/// SQL condition: `new`, an output seen now, is to be written over `had`,
/// its row ($7 and $8 being [`AGAIN_SECS`] and [`KEPT_SECS`]). Asked once
/// to find what to write, and again under the row's lock.
fn due(new: &str) -> String {
    format!(
        "(({new}.cut AND NOT had.cut) \
          OR ({new}.cut = had.cut AND had.at_unix <= {new}.at_unix - $7::bigint) \
          OR had.at_unix <= {new}.at_unix - $8::bigint)"
    )
}

/// The outputs the runs of one batch of `project` wrote down as heavy,
/// for the runs whose rows are in: `runs` beside what was answered of
/// each. Those of a batch sent again count too, since the first one may
/// have stopped between the record and this.
pub fn landed<'r>(runs: impl Iterator<Item = &'r [Weighed]>, recorded: &[Recorded]) -> Vec<Weighed> {
    runs.zip(recorded)
        .filter(|(_, answer)| matches!(answer.fate, Fate::Accepted | Fate::AlreadyApplied))
        .flat_map(|(weighed, _)| weighed.iter().cloned())
        .collect()
}

/// The heavy outputs of `project` in the last month before `now`, newest
/// first.
pub async fn of_project(db: &impl Client, project: uuid::Uuid, now: i64) -> anyhow::Result<Vec<Weighed>> {
    let rows: Vec<(String, String, i64, bool, i64)> = db
        .all(
            "SELECT node_id, port, bytes, cut, at_unix FROM output_weight WHERE project_id = $1 AND at_unix > $2 \
             ORDER BY at_unix DESC, node_id, port",
            &[&project, &(now - KEPT_SECS)],
        )
        .await?;
    Ok(rows.into_iter().map(|(node_id, port, bytes, cut, at_unix)| Weighed { node_id, port, bytes, cut, at_unix }).collect())
}

/// Forget `project`'s, on the transaction that removes it.
pub async fn forget_project(db: &impl Client, project: uuid::Uuid) -> anyhow::Result<()> {
    db.execute("DELETE FROM output_weight WHERE project_id = $1", &[&project]).await?;
    Ok(())
}
