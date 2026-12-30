//! `program_call` task: one call a program makes on a project
//! (`weft_core::program::ProgramCall`). The broker enqueued it for the
//! asking run, under that run's project and owner; a dispatcher carries it
//! out here as that run, through the same actions the CLI and the editor
//! reach (`crate::actions::program_call`), and the worker reads the answer
//! off the task.
//!
//! A call that takes something down never reaches the run that asked: the
//! take-down engines take the asker as the one run to leave alone. With
//! `StopSelf::Include`, and only when the asker is among what the call
//! reaches, the asker is cancelled once the take-down is queued, and the
//! answer says so (`stops_asker`), so the worker waits for its own cancel
//! instead of running on.
//!
//! A call issued again under the same number (its answer lost on the way
//! back, or its body run again after a crash before its next save) is the
//! same task under the same dedup key while that task lives, and once it
//! ended it is issued again, so every call is safe to repeat:
//! starting a running copy, taking down what is already down, activating
//! what is active, forgetting what is gone all answer without doing
//! anything. A run a call starts is named after the call
//! (`weft_core::program::program_call_id`, of the task's dedup key), so
//! the call issued again answers the run it started instead of starting
//! another; an event a program sends one of its triggers is named the
//! same way, and so is the run it starts.
//!
//! That is also why a call the database did not take goes back instead
//! of failing ([`not_done`]): an action answers the install's own `503`
//! only for a step the database did not take with nothing of the request
//! run before it (`crate::api::unavailable_or_internal`,
//! `crate::api::after_writes` for the rest), so the task given back does
//! the call for the first time; and were a part of it done all the same,
//! doing it again is the repeat every call above already has to bear.

use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;

use weft_core::program::ProgramCallPayload;
use weft_task_store::executor::TaskExecutor;
use weft_task_wire::tasks::Task;

use crate::state::DispatcherState;

pub struct ProgramCallExecutor;

#[async_trait]
impl TaskExecutor<DispatcherState> for ProgramCallExecutor {
    async fn execute(&self, state: &DispatcherState, task: &Task) -> Result<Value> {
        let payload: ProgramCallPayload = serde_json::from_value(task.payload.clone())?;
        let asker_project = task.project_id.ok_or_else(|| anyhow::anyhow!("program_call task names no project"))?;
        // The worker keys every call to its step (`weft_engine` context's
        // program_call), and the broker refuses one with no key.
        let step = task.dedup_key.as_deref().ok_or_else(|| anyhow::anyhow!("program_call task names no step"))?;
        let actor = crate::actions::Actor::Program {
            tenant: crate::tenant::TenantId(task.tenant_id.clone()),
            project: asker_project,
            run: payload.by,
            call: weft_core::program::program_call_id(step),
        };
        let target = payload.project.unwrap_or(asker_project);
        let outcome = crate::actions::program_call(state, &actor, target, &payload.call, payload.stop_self).await.map_err(not_done)?;
        Ok(serde_json::to_value(outcome)?)
    }
}

/// A call an action refused, as its task ends: a `503` is the install
/// saying the database did not take it and nothing ran, so the task goes
/// back and the call is made again (`weft_task_store::executor::NotNow`);
/// any other refusal is the call's answer, and fails it with its words.
fn not_done((status, message): crate::actions::Refused) -> anyhow::Error {
    if status == axum::http::StatusCode::SERVICE_UNAVAILABLE {
        return weft_task_store::executor::NotNow(message).into();
    }
    anyhow::anyhow!("{message}")
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    /// A program's call the database did not take is given back and made
    /// again; a refusal the action meant fails the call with its words.
    #[test]
    fn a_call_the_database_did_not_take_goes_back_and_a_refusal_fails_it() {
        let busy = super::not_done(crate::api::unavailable_or_internal(
            "read who owns this project",
            weft_task_store::db::Error::NoConnection { why: weft_task_store::db::NoConnection::Busy, refused: None }.into(),
        ));
        assert!(weft_task_store::executor::not_now(&busy), "{busy:#}");
        let refused = super::not_done((StatusCode::CONFLICT, "cannot take triggers down: project is building".into()));
        assert!(!weft_task_store::executor::not_now(&refused));
        assert_eq!(refused.to_string(), "cannot take triggers down: project is building");
    }
}
