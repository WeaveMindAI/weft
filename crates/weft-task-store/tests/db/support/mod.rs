//! The schema every database test in this crate stands up: the crate's own
//! task and worker-process groups.

use std::sync::Arc;

use weft_task_store::db::Pool;
use weft_task_store::pg_signal::PgSignalWatch;
use weft_task_store::tasks;

/// Every channel this crate's writes notify on. (Each test file
/// compiles this module; the ones that never wait leave these unused.)
#[allow(dead_code)]
pub const CHANNELS: &[&str] = &[tasks::TASK_READY_CHANNEL, weft_task_store::terminal::TERMINAL_CHANNEL];

/// A signal watch on the test database, listening on [`CHANNELS`].
#[allow(dead_code)]
pub async fn signals(pool: &Pool) -> Arc<PgSignalWatch> {
    PgSignalWatch::start(pool.config(), CHANNELS, weft_task_store::pg_signal::Listening::Always).await.expect("start the signal watch")
}

/// The task `replica` claims next (`tasks::claim_next`), `None` when
/// nothing is claimable.
#[allow(dead_code)]
pub async fn claimed_task(pool: &Pool, replica: &str) -> anyhow::Result<Option<weft_task_wire::Task>> {
    Ok(match tasks::claim_next(pool, replica).await? {
        tasks::Claim::Task(task) => Some(task),
        tasks::Claim::Dry { .. } => None,
    })
}

/// Apply the task and worker-process schema to a fresh test database.
pub async fn setup(pool: &Pool) {
    setup_with(pool, &[]).await;
}

/// The same, and `more` groups with it: a test's database takes its whole
/// schema in one copy (`with_groups`).
#[allow(dead_code)]
pub async fn setup_with(pool: &Pool, more: &[&weft_task_store::SchemaGroup]) {
    let mut groups = vec![&weft_task_store::announce::GROUP, &weft_task_store::worker_door::GROUP, &tasks::GROUP];
    groups.extend_from_slice(more);
    weft_task_store::db::testing::with_groups(pool, &groups).await;
}
