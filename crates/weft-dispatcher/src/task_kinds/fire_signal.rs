//! `fire_signal` task: an answer to a waiting run a listener picked up
//! itself (a form submitted, a job done), which the install hands to its
//! run. An entry's event never comes this way: the listener hands it to its
//! worker, or puts it in its trigger's queue (`weft_listener::fire_sink`).
//! The listener enqueues a row through the broker, the answer already made
//! by its kind; a dispatcher claims it and hands it to its run through
//! `crate::api::signal::answer_run`, without asking the listener again.
//!
//! The listener never speaks HTTP to the dispatcher (only the other way
//! round): listener → dispatcher coordination goes through the task
//! table. The broker lets a listener enqueue this one kind only, and
//! stamps the task with the signal's own tenant, resolved from the
//! signal row, since a pooled listener carries none.

use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;

use weft_task_store::executor::TaskExecutor;
use weft_task_store::tasks::Task;
use weft_task_store::FireSignalPayload;

use crate::api::signal::NotDone;
use crate::state::DispatcherState;

pub struct FireSignalExecutor;

#[async_trait]
impl TaskExecutor<DispatcherState> for FireSignalExecutor {
    async fn execute(&self, state: &DispatcherState, task: &Task) -> Result<Value> {
        let payload: FireSignalPayload = serde_json::from_value(task.payload.clone())?;
        // An answer passes the same rule as one that came in at the door
        // (`weft_core::arrival`): it reaches its run while its trigger is
        // on, waits while it is parked, and is dropped once it takes no
        // work.
        use axum::http::StatusCode;
        let routing = match crate::api::signal::lookup_signal_routing(state, &payload.token).await {
            Ok(routing) => routing,
            // Its row went after the listener heard it (a wipe, which told
            // the listener as it removed it): nothing is left to fire.
            Err(NotDone::Refused(StatusCode::NOT_FOUND, _)) => {
                tracing::info!(target: "weft_dispatcher::fire_signal", token = %payload.token, "fire dropped: its signal is gone");
                return Ok(serde_json::json!({ "status": StatusCode::GONE.as_u16() }));
            }
            Err(e) => return Err(failed(e, "signal", &payload.token)),
        };
        // A trigger that takes no work should not have a listener holding
        // its signal: its worker drops the fire, and the listener lets go
        // below. Read before the fire, which may wait.
        let takes_no_work = routing.standing().arrival(crate::lease::now_unix()) == weft_core::arrival::Arrival::Refused;
        // A retry of this same task finds the wait answered already, and
        // drops it as a duplicate below.
        let status = match crate::api::signal::answer_run(state, &payload.token, &routing, weft_core::primitive::WaitAnswer::Given { value: payload.value }).await {
            Ok(status) if takes_no_work => {
                let_go_of_it(state, &payload.token).await?;
                status
            }
            Ok(status) => status,
            // Nobody called, so there is nobody to answer: a fire the
            // trigger takes no work for (its door refuses, or its window ended), one
            // its full parked queue cannot hold, or an answer a run already
            // has is dropped, and says why.
            Err(NotDone::Refused(code @ (StatusCode::GONE | StatusCode::TOO_MANY_REQUESTS | StatusCode::CONFLICT), msg)) => {
                tracing::info!(
                    target: "weft_dispatcher::fire_signal",
                    token = %payload.token, project_id = %routing.project_id,
                    "fire dropped: {msg}"
                );
                // The trigger takes no work, so its listener should not be
                // holding the signal: it lets go (and holds it again if a
                // reactivation lands meanwhile). A row gone was let go of by
                // whatever removed it.
                if code == StatusCode::GONE {
                    let_go_of_it(state, &payload.token).await?;
                }
                code
            }
            Err(e) => return Err(failed(e, "fire of", &payload.token)),
        };
        Ok(serde_json::json!({ "status": status.as_u16() }))
    }
}

/// The task's error for an answer that did not go through. A failed call
/// keeps its cause, so the executor can tell a database that did not take
/// it (the task goes back, `weft_task_store::executor`) from a failure.
fn failed(not_done: NotDone, what: &str, token: &str) -> anyhow::Error {
    match not_done {
        NotDone::Refused(code, msg) => anyhow::anyhow!("{what} {token} {code}: {msg}"),
        NotDone::Failed(e) => e.context(format!("{what} {token}")),
    }
}

/// Have the listener let go of the signal `token`, whose trigger takes no
/// work (it holds it again if a reactivation lands meanwhile). A row gone
/// was let go of by whatever removed it.
async fn let_go_of_it(state: &DispatcherState, token: &str) -> Result<()> {
    if let Some(signal) = state.registrations.signal_get(token).await? {
        // What it could not let go of is marked on its row, and the
        // door-windows loop tells the listener again; so does its next fire.
        let signals = std::slice::from_ref(&signal);
        let noted = match crate::listener::let_go_of_stopped(&state.pg_pool, &state.listener, signals).await {
            Ok(kept) => crate::listener::note_let_go(&state.pg_pool, signals, &kept).await,
            Err(e) => Err(e),
        };
        if let Err(e) = noted {
            tracing::warn!(
                target: "weft_dispatcher::fire_signal",
                %token, error = %format!("{e:#}"),
                "could not look whether a signal let go of is wanted again; its next fire tries again"
            );
        }
    }
    Ok(())
}


#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use weft_task_store::db;

    /// An answer the database did not take reaches the executor with its
    /// cause, so the task is given back; the install's own refusal does not
    /// read as one.
    #[test]
    fn an_answer_the_database_did_not_take_keeps_its_cause() {
        let busy = anyhow::Error::new(db::Error::NoConnection { why: db::NoConnection::Busy, refused: None }).context("answer");
        assert!(db::database_did_not_take(&failed(NotDone::Failed(busy), "fire of", "tok")));
        let refused = failed(NotDone::Refused(StatusCode::INTERNAL_SERVER_ERROR, "park: refused".into()), "fire of", "tok");
        assert!(!db::database_did_not_take(&refused));
    }
}
