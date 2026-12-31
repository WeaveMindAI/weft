//! `activate` task: an activation of a project's triggers, carried out
//! apart from whoever asked for it.
//!
//! An activation waits on its setup run, which may wait days on a person,
//! and whoever asks may go away meanwhile: a person's `weft activate`
//! whose request lands on a dispatcher copy that stops, weft bringing back
//! triggers whose infra returned from a loop's pass. Done inside the
//! request, an activation whose process went away stayed `activating`,
//! holding every arrival of its triggers, until a repair noticed. Carried
//! by a task, it is driven under the task's claim: a claimant that dies
//! has its claim rescued by another dispatcher, whose run of the task
//! finds the rows the first claimed naming the task
//! (`crate::activation_store::Activation::driver_task`) and carries the
//! activation on from where they say it is
//! (`crate::api::project::plan_activation`).
//!
//! A person's activate answers its task at once and is followed in short
//! looks (`GET /projects/{id}/follow/{task}`, [`followed`]), each of which
//! says where the activation is ([`progress`]). Anything else that asks
//! outside a task's claim waits on the task's end in its own process
//! ([`through_task`]). A program's call and a resync activate under the
//! claim of the task they already run in, and never come here. The
//! maintenance lift's bring-back always comes here, one task per owner,
//! whether the lift's own task or a resync's request brings it back
//! (`crate::maintenance`).

use anyhow::Result;
use async_trait::async_trait;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use weft_core::activation::{ActivateRequest, ActivateResponse};
use weft_task_store::executor::TaskExecutor;
use weft_task_wire::tasks::Task;

use crate::activation_store::ClaimRefused;
use crate::api::project::{ActivateAsker, ActivateError, Rearm};
use crate::state::DispatcherState;

/// What an `activate` task carries: the request, and who asked.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActivatePayload {
    pub request: ActivateRequest,
    pub asker: TaskAsker,
}

/// Who asked for an activation carried by its own task: the askers of
/// [`ActivateAsker`] that ask from outside any task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "by", rename_all = "snake_case")]
pub enum TaskAsker {
    /// A person (`weft activate`, the editor): `ActivateAsker::Outside`,
    /// with the port its request names checked first
    /// (`crate::actions::triggers::activate_checked`).
    Outside,
    /// `ActivateAsker::InfraBack`.
    InfraBack,
    /// `ActivateAsker::Rearm`: the instance's change it re-arms with, or
    /// none when what is stored already is the answer (a pick change).
    Rearm { change: Option<InstanceChange> },
    /// `ActivateAsker::Lift`: bringing back what a maintenance left down.
    Lift,
}

/// An instance's change of values a re-arm sets its triggers up with and
/// stores as they land (`crate::api::project::Rearm`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InstanceChange {
    pub overlay: weft_core::instance::ValueChanges,
    pub tenant: String,
    pub instance: weft_core::instance::InstanceId,
    pub writes: Vec<weft_access_store::InstanceValueWrite>,
    pub cleared: Vec<(String, String)>,
}

impl TaskAsker {
    /// `asker` as a task carries it. A resync's drive only ever activates
    /// under the claim of its own task, so one here is weft's own bug,
    /// said as such.
    fn of(asker: &ActivateAsker<'_>) -> Result<Self, ActivateError> {
        Ok(match asker {
            ActivateAsker::Outside => TaskAsker::Outside,
            ActivateAsker::InfraBack => TaskAsker::InfraBack,
            ActivateAsker::Rearm(rearm) => TaskAsker::Rearm {
                change: match (rearm.overlay, &rearm.store) {
                    (Some(overlay), Some(store)) => Some(InstanceChange {
                        overlay: overlay.clone(),
                        tenant: store.tenant.to_string(),
                        instance: store.instance.clone(),
                        writes: store.writes.to_vec(),
                        cleared: store.cleared.to_vec(),
                    }),
                    (None, None) => None,
                    _ => {
                        return Err(ActivateError::Failed(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "a re-arm names an instance's change to set its triggers up with but not to store, or the other way round"
                                .into(),
                        ))
                    }
                },
            },
            ActivateAsker::Lift => TaskAsker::Lift,
            ActivateAsker::Resync(_) => {
                return Err(ActivateError::Failed(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "a resync activated outside the task that drives it; this is a bug in weft".into(),
                ))
            }
        })
    }
}

/// The `activate` task of project `project_id` carrying `payload`. Never
/// deduplicated: two activates of the same triggers race for their claim,
/// and the one that loses is refused as it always was.
pub fn task(tenant: &str, project_id: uuid::Uuid, payload: &ActivatePayload) -> weft_task_wire::tasks::NewTask {
    weft_task_wire::tasks::NewTask {
        kind: weft_task_wire::TaskKind::Activate,
        project_id: Some(project_id),
        dedup_key: None,
        run_id: None,
        tenant_id: tenant.to_string(),
        payload: serde_json::to_value(payload).expect("an activate payload serializes"),
    }
}

/// How an `activate` task ended, as its result keeps it: what the
/// activation answered, or why it did not activate
/// (`crate::api::project::ActivateError`), which whoever waits on the task
/// reads back as it was.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ended {
    Activated(Box<ActivateResponse>),
    Refused(ClaimRefused),
    Failed { status: u16, error: String },
    Database(String),
}

impl From<Result<ActivateResponse, ActivateError>> for Ended {
    fn from(ended: Result<ActivateResponse, ActivateError>) -> Self {
        match ended {
            Ok(answer) => Ended::Activated(Box::new(answer)),
            Err(ActivateError::Refused(refused)) => Ended::Refused(refused),
            Err(ActivateError::Failed(status, error)) => Ended::Failed { status: status.as_u16(), error },
            Err(ActivateError::Database(error)) => Ended::Database(error),
        }
    }
}

impl From<Ended> for Result<ActivateResponse, ActivateError> {
    fn from(ended: Ended) -> Self {
        match ended {
            Ended::Activated(answer) => Ok(*answer),
            Ended::Refused(refused) => Err(ActivateError::Refused(refused)),
            Ended::Failed { status, error } => {
                Err(ActivateError::Failed(StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR), error))
            }
            Ended::Database(error) => Err(ActivateError::Database(error)),
        }
    }
}

pub struct ActivateExecutor;

#[async_trait]
impl TaskExecutor<DispatcherState> for ActivateExecutor {
    async fn execute(&self, state: &DispatcherState, task: &Task) -> Result<Value> {
        let id = task.project_id.ok_or_else(|| anyhow::anyhow!("an activate task names no project"))?;
        let ActivatePayload { request, asker } = serde_json::from_value(task.payload.clone())?;
        let ended = match asker {
            TaskAsker::Outside => crate::actions::triggers::activate_for_a_person(state, id, request).await,
            TaskAsker::InfraBack => crate::api::project::activate_with(state, id, request, ActivateAsker::InfraBack).await.map(|answer| answer.0),
            TaskAsker::Rearm { change } => {
                let store = change.as_ref().map(|change| crate::activation_store::ValuesStore {
                    tenant: &change.tenant,
                    instance: &change.instance,
                    writes: &change.writes,
                    cleared: &change.cleared,
                });
                let rearm = Rearm { overlay: change.as_ref().map(|change| &change.overlay), store };
                crate::api::project::activate_with(state, id, request, ActivateAsker::Rearm(&rearm)).await.map(|answer| answer.0)
            }
            TaskAsker::Lift => crate::api::project::activate_with(state, id, request, ActivateAsker::Lift).await.map(|answer| answer.0),
        };
        Ok(serde_json::to_value(Ended::from(ended))?)
    }
}

/// How long one wait on an `activate` task's end lasts before its row is
/// read again ([`through_task`]): the wait has no end of its own, an
/// activation waiting on a person for as long as they take.
const LOOK: std::time::Duration = std::time::Duration::from_secs(60);

/// Activate as `asker` asks, outside any task's claim: hand it to an
/// `activate` task, and wait for that task's end, however long it takes,
/// answering what it answered. The activation goes on whatever becomes of
/// this wait.
pub(crate) async fn through_task(
    state: &DispatcherState,
    id: uuid::Uuid,
    request: ActivateRequest,
    asker: &ActivateAsker<'_>,
) -> Result<ActivateResponse, ActivateError> {
    let asker = TaskAsker::of(asker)?;
    let tenant = state
        .projects
        .tenant_for(id)
        .await
        .map_err(|e| ActivateError::failed("the project's tenant", e))?
        .ok_or_else(|| ActivateError::Failed(StatusCode::NOT_FOUND, "project not found".into()))?;
    let task = weft_task_store::tasks::enqueue(&state.pg_pool, self::task(&tenant, id, &ActivatePayload { request, asker }))
        .await
        .map_err(|e| ActivateError::failed("hand the activation to its task", e))?;
    loop {
        let outcome = weft_task_store::terminal::wait_for_terminal_in_project(&state.pg_pool, &state.signals, task, id, LOOK)
            .await
            .map_err(|e| ActivateError::failed("wait for the activation's task", e))?
            .ok_or_else(|| ActivateError::Failed(StatusCode::INTERNAL_SERVER_ERROR, format!("the activation's task {task} is gone")))?;
        match outcome.status {
            weft_core::task::TaskStatus::Pending | weft_core::task::TaskStatus::Claimed => continue,
            weft_core::task::TaskStatus::Complete => return ended(outcome.result).into(),
            weft_core::task::TaskStatus::Failed => {
                return Err(ActivateError::Failed(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    outcome.error.unwrap_or_else(|| "the activation's task ended without saying why".into()),
                ))
            }
        }
    }
}

/// The ending a completed `activate` task's `result` keeps.
fn ended(result: Option<Value>) -> Ended {
    match result.map(serde_json::from_value::<Ended>) {
        Some(Ok(ended)) => ended,
        Some(Err(e)) => Ended::Failed { status: 500, error: format!("the activation's task answered something that does not read: {e}") },
        None => Ended::Failed { status: 500, error: "the activation's task answered nothing".into() },
    }
}

/// What a person following a completed `activate` task is answered: the
/// activation's answer, or its refusal as the request would have refused.
/// One that would answer a 503 (a step the database did not take, or a
/// failure stored with that status) is answered as a 500: a 503 says the
/// same look goes through later (`weft_core::install::asks_again`), and a
/// follower would ask an ending that never changes forever. The activation
/// itself is over, and `weft activate` asks again.
pub(crate) fn followed(result: Option<Value>) -> Result<Value, (StatusCode, String)> {
    let answer: Result<ActivateResponse, ActivateError> = ended(result).into();
    match answer {
        Ok(answer) => serde_json::to_value(answer).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("the activation's answer: {e}"))),
        Err(error) => Err(match <(StatusCode, String)>::from(error) {
            (StatusCode::SERVICE_UNAVAILABLE, error) => {
                (StatusCode::INTERNAL_SERVER_ERROR, format!("{error}; `weft activate` tries it again once the install answers"))
            }
            refused => refused,
        }),
    }
}

/// Where the activation task `task` of project `id` drives is, for whoever
/// follows it: the activation it drives right now, since when and what it
/// waits on (`weft_core::infra::wire::ChangeProgress`), read off the rows
/// it claimed; `None` while it drives none (before its claim, between two
/// owners, after it landed).
pub(crate) async fn progress(
    state: &DispatcherState,
    id: uuid::Uuid,
    task: uuid::Uuid,
) -> anyhow::Result<Option<weft_core::infra::wire::ChangeProgress>> {
    let rows = state.activations.list(id).await?;
    let now = crate::lease::now_unix();
    let driving = rows
        .iter()
        .filter(|a| a.driver_task == Some(task))
        .find_map(|a| Some((a.activating?, a.lifecycle.activating_run_id?)));
    Ok(driving.map(|(activating, run)| weft_core::infra::wire::ChangeProgress {
        since_unix: activating.since_unix,
        as_of_unix: now,
        waiting: Some(activating.step.waiting(run)),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What an activation answered, or why it did not activate, reads
    /// back as it was through the task's result, the claim's refusal
    /// included, which the callers that wait on the task tell apart.
    #[test]
    fn an_ending_reads_back_as_the_activation_answered() {
        let round = |ended: Result<ActivateResponse, ActivateError>| -> Result<ActivateResponse, ActivateError> {
            let stored = serde_json::to_value(Ended::from(ended)).unwrap();
            ended_of(stored)
        };
        assert!(matches!(round(Err(ActivateError::Refused(ClaimRefused::Claimed))), Err(ActivateError::Refused(ClaimRefused::Claimed))));
        assert!(matches!(round(Err(ActivateError::Database("busy".into()))), Err(ActivateError::Database(why)) if why == "busy"));
        let failed = round(Err(ActivateError::Failed(StatusCode::PRECONDITION_FAILED, "no triggers".into())));
        assert!(matches!(failed, Err(ActivateError::Failed(StatusCode::PRECONDITION_FAILED, why)) if why == "no triggers"));
        let answer = ActivateResponse { per_instance_left_out: vec!["inbox".into()], ..Default::default() };
        assert_eq!(round(Ok(answer)).unwrap().per_instance_left_out, ["inbox"]);
    }

    fn ended_of(stored: Value) -> Result<ActivateResponse, ActivateError> {
        ended(Some(stored)).into()
    }

    /// A follower reads an ending the database did not take as a 500 that
    /// says to ask again, never a 503 it would keep asking.
    #[test]
    fn a_follower_never_reads_a_503_for_an_ending() {
        let busy = || "the install's database was busy".to_string();
        for ended in [Ended::Database(busy()), Ended::Failed { status: 503, error: busy() }] {
            let (status, why) = followed(Some(serde_json::to_value(ended).unwrap())).unwrap_err();
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert!(why.contains("`weft activate` tries it again"), "{why}");
        }
        let refused = serde_json::to_value(Ended::Refused(ClaimRefused::Claimed)).unwrap();
        assert_eq!(followed(Some(refused)).unwrap_err().0, StatusCode::CONFLICT);
        assert!(followed(None).is_err(), "a task that answered nothing");
    }

    /// The payload a task carries reads back as it was written, a re-arm's
    /// change included.
    #[test]
    fn a_payload_reads_back_as_written() {
        let change = InstanceChange {
            overlay: weft_core::instance::ValueChanges {
                set: [("read".to_string(), [("url".to_string(), serde_json::json!("https://a"))].into_iter().collect())].into_iter().collect(),
                cleared: [("read".to_string(), "token".to_string())].into_iter().collect(),
            },
            tenant: "local".into(),
            instance: weft_core::instance::InstanceId::new("ada").unwrap(),
            writes: Vec::new(),
            cleared: vec![("read".into(), "token".into())],
        };
        for asker in [TaskAsker::Outside, TaskAsker::InfraBack, TaskAsker::Rearm { change: None }, TaskAsker::Rearm { change: Some(change) }] {
            let payload = ActivatePayload { request: ActivateRequest { port: Some(8080), ..Default::default() }, asker };
            let read: ActivatePayload = serde_json::from_value(serde_json::to_value(&payload).unwrap()).unwrap();
            assert_eq!(read, payload);
        }
    }
}

// Needs a real Postgres: a module of this name runs under the `db` profile
// (`.config/nextest.toml`).
#[cfg(test)]
mod db_tests {
    use std::sync::Arc;

    use super::*;
    use crate::activation_store::ProjectStatus;
    use crate::task_kinds::register_signal::db_tests::{arrives, asked, dispatcher, dispatcher_beside, registered, switched_on, trigger, turning_on, FakeListener, TENANT};
    use weft_core::instance::Owner;
    use weft_core::primitive::SignalSurface;
    use weft_task_store::db::{Client as _, Pool};

    /// Turn `entry` on through its task, which carries on from a setup that
    /// ended already, and answer what a person following it is told.
    async fn turn_entry_on(state: &DispatcherState, id: uuid::Uuid) -> Result<ActivateResponse, String> {
        let pool = &state.pg_pool;
        let payload = ActivatePayload { request: ActivateRequest::default(), asker: TaskAsker::Outside };
        let task = weft_task_store::tasks::enqueue(pool, task(TENANT, id, &payload)).await.unwrap();
        let run_id = turning_on(state, id, "entry", task).await;
        let setup = [
            weft_journal::RunEvent::TriggerCaptured { run_id, node_id: "entry".into(), spec: asked(), port_snapshot: serde_json::json!({}), at_unix: 2 },
            weft_journal::RunEvent::RunCompleted { run_id, at_unix: 3 },
        ];
        state.runs.append(run_id, &setup, weft_journal_store::record::Then::Stays).await.unwrap();
        carried_out(state, id, task).await
    }

    /// Carry out the `activate` task `task`, and answer what a person
    /// following it is told.
    async fn carried_out(state: &DispatcherState, id: uuid::Uuid, task: uuid::Uuid) -> Result<ActivateResponse, String> {
        let pool = &state.pg_pool;
        let store = Arc::new(weft_task_store::PostgresTaskStoreClient::new(pool.clone(), state.signals.clone()).unwrap());
        let picker =
            weft_task_store::dispatcher_picker_loop(store, state.clone(), crate::app::task_registry(), state.replica.clone(), state.stopping.clone());
        (picker.drain)().await.unwrap();
        let outcome = weft_task_store::terminal::wait_for_terminal_in_project(pool, &state.signals, task, id, std::time::Duration::from_secs(60))
            .await
            .unwrap()
            .expect("the project's");
        if let Some(error) = outcome.error {
            return Err(error);
        }
        followed(outcome.result).map(|answer| serde_json::from_value(answer).unwrap()).map_err(|(_, why)| why)
    }

    /// How the activation of trigger `name` stands: its status and whether
    /// its door takes.
    async fn stands(state: &DispatcherState, id: uuid::Uuid, name: &str) -> (ProjectStatus, bool) {
        let rows = state.activations.list(id).await.unwrap();
        let row = rows.into_iter().find(|a| a.key.trigger == name).expect("activated before");
        (row.lifecycle.status, row.lifecycle.accepting_fires)
    }

    /// `weft deactivate --trigger door`, with `--held` as `held`.
    async fn deactivate_door(state: &DispatcherState, id: uuid::Uuid, held: weft_core::take_down::Held) -> weft_core::deactivation::TakeDownReport {
        use weft_core::take_down::{TakeDown, TakeDownChoice};
        let choice = TakeDownChoice { held: Some(held), ..Default::default() };
        let take_down: TakeDown = choice.resolve().unwrap();
        let scope = weft_core::activation::ActivationScope { triggers: vec!["door".into()], ..Default::default() };
        let taken = crate::api::project::deactivate_scope(state, id, &scope, &take_down, crate::take_down::TakeDownAsker::Outside).await.unwrap();
        taken.expect("the project is there").report(take_down)
    }

    /// A project whose program has `entry`, renamed from `door` with its
    /// `path` kept, `door` still on and serving the route.
    async fn renamed(pool: &Pool) -> (DispatcherState, uuid::Uuid) {
        let route = SignalSurface::PublicEntry { path: "hook".into(), methods: Vec::new() };
        let state = dispatcher_beside(pool, FakeListener::on(route)).await;
        let id = uuid::Uuid::new_v4();
        registered(&state, id, vec![trigger("entry", &[])]).await;
        switched_on(&state, id, "door", "door-tok", Some("hook")).await;
        (state, id)
    }

    /// The triggers serving a route of project `id`.
    async fn serving(pool: &Pool, id: uuid::Uuid) -> Vec<String> {
        pool.scalars("SELECT node_id FROM signal WHERE project_id = $1 AND mount_path IS NOT NULL ORDER BY node_id", &[&id]).await.unwrap()
    }

    /// Renaming a trigger with its `path` kept: turning the new one on is
    /// refused before anything is armed while the old one holds the route,
    /// which stays on and serving. The refusal names it and the command that
    /// frees the route, `--held drop` only when it holds work; that command
    /// takes the old one down with its row, and the new one then turns on.
    #[weft_db_macros::test]
    async fn a_renamed_triggers_route_is_freed_by_the_command_the_refusal_names(pool: Pool) {
        use weft_core::take_down::Held;
        let (state, id) = renamed(&pool).await;

        arrives(&pool, "door-tok").await;
        let refused = turn_entry_on(&state, id).await.unwrap_err();
        assert!(refused.contains("held by trigger 'door', which the program no longer has"), "{refused}");
        assert!(refused.contains("'door' (1 arrival)") && refused.contains("`weft deactivate --trigger door --held drop`"), "{refused}");
        assert_eq!(serving(&pool, id).await, ["door"], "nothing was armed");
        assert_eq!(stands(&state, id, "door").await, (ProjectStatus::Active, true), "still on, and still served");
        let left: i64 = pool.scalar("SELECT COUNT(*) FROM parked_fire WHERE token = 'door-tok'", &[]).await.unwrap();
        assert_eq!(left, 1, "its work is kept");

        pool.execute("DELETE FROM parked_fire WHERE token = 'door-tok'", &[]).await.unwrap();
        let refused = turn_entry_on(&state, id).await.unwrap_err();
        assert!(refused.contains("`weft deactivate --trigger door`") && !refused.contains("--held drop"), "{refused}");
        assert_eq!(serving(&pool, id).await, ["door"]);

        let door = [weft_core::activation::OwnerTriggers { owner: Owner::Shared, triggers: vec!["door".into()] }];
        assert_eq!(deactivate_door(&state, id, Held::Keep).await.gone, door);
        assert_eq!(stands(&state, id, "door").await, (ProjectStatus::Inactive, false), "its row and its activation agree");
        assert!(serving(&pool, id).await.is_empty(), "the route is free");
        let answer = turn_entry_on(&state, id).await.unwrap();
        assert_eq!(answer.turned_on.iter().flat_map(|owned| &owned.triggers).collect::<Vec<_>>(), ["entry"]);
        assert_eq!(serving(&pool, id).await, ["entry"]);
    }

    /// A deactivate that keeps what is held leaves the row of a removed
    /// trigger that holds work, and the one that drops it frees the route.
    #[weft_db_macros::test]
    async fn a_removed_trigger_that_holds_work_keeps_its_row_until_it_is_dropped(pool: Pool) {
        use weft_core::take_down::Held;
        let (state, id) = renamed(&pool).await;
        arrives(&pool, "door-tok").await;
        assert!(deactivate_door(&state, id, Held::Keep).await.gone.is_empty());
        assert_eq!(serving(&pool, id).await, ["door"], "its work goes through that row alone");
        assert_eq!(deactivate_door(&state, id, Held::Drop).await.gone.len(), 1);
        assert!(serving(&pool, id).await.is_empty());
    }

    /// A removed trigger already down whose row still stands, as an earlier
    /// weft left it: the activation names the command that frees the route,
    /// and it does; so does a resync.
    #[weft_db_macros::test]
    async fn a_leftover_row_of_a_removed_trigger_never_blocks_for_good(pool: Pool) {
        let (state, id) = renamed(&pool).await;
        let left_over = || async {
            pool.execute(
                "UPDATE trigger_activation SET status = 'inactive', accepting_fires = FALSE WHERE project_id = $1 AND trigger = 'door'",
                &[&id],
            )
            .await
            .unwrap();
        };
        left_over().await;
        let refused = turn_entry_on(&state, id).await.unwrap_err();
        assert!(refused.contains("`weft deactivate --trigger door`"), "{refused}");
        assert_eq!(deactivate_door(&state, id, weft_core::take_down::Held::Keep).await.gone.len(), 1);
        assert!(serving(&pool, id).await.is_empty());

        switched_on(&state, id, "door", "door-tok", Some("hook")).await;
        left_over().await;
        let actor = crate::actions::Actor::operator(crate::tenant::TenantId(TENANT.into()));
        let check = weft_core::deactivation::ResyncRequest { check: true, ..Default::default() };
        let answer = crate::actions::triggers::resync(&state, &actor, id, &check).await.unwrap();
        let weft_core::deactivation::ResyncAnswer::Checked(checked) = answer else { panic!("only asked to check") };
        assert_eq!(checked.removed.iter().flat_map(|owned| &owned.triggers).collect::<Vec<_>>(), ["door"], "a resync takes it down");
    }

    /// `weft activate` with every trigger on: the listener is told of the
    /// ones it is not listening for, the command `weft status` names. One
    /// that still does not answer fails it; once it does, nothing is left to
    /// tell and `weft status` stops saying so.
    #[weft_db_macros::test]
    async fn an_activate_tells_the_listener_of_a_trigger_on_it_never_heard_of(pool: Pool) {
        use std::sync::atomic::Ordering;
        use weft_task_store::unanswered::{failed, failing_for, Callee, Failed};
        let listener = FakeListener::on(SignalSurface::Internal);
        let state = dispatcher_beside(&pool, listener.clone()).await;
        let id = uuid::Uuid::new_v4();
        registered(&state, id, vec![trigger("entry", &[])]).await;
        switched_on(&state, id, "entry", "entry-tok", None).await;
        pool.execute("UPDATE signal SET let_go_failed = 'it was down'", &[]).await.unwrap();
        failed(&pool, Callee::LetGo(id), None, "it was down").await.unwrap().log();
        let activate = || async {
            let payload = ActivatePayload { request: ActivateRequest::default(), asker: TaskAsker::Outside };
            let task = weft_task_store::tasks::enqueue(&pool, task(TENANT, id, &payload)).await.unwrap();
            carried_out(&state, id, task).await
        };
        let named = || async { failing_for(&pool, id).await.unwrap().iter().any(|failing| failing.what == Failed::LetGo) };
        let deaf = || async { pool.scalar::<Option<String>>("SELECT let_go_failed FROM signal", &[]).await.unwrap().is_some() };

        listener.down.store(true, Ordering::SeqCst);
        let refused = activate().await.unwrap_err();
        assert!(refused.contains("may not be listening: 'entry': "), "{refused}");
        assert!(deaf().await && named().await);

        listener.down.store(false, Ordering::SeqCst);
        let before = listener.looks();
        assert!(activate().await.unwrap().turned_on.is_empty(), "it was on already");
        assert_eq!(listener.looks(), before + 1);
        assert!(!deaf().await && !named().await);
    }

    /// An activation keeps what a trigger the program no longer has still
    /// holds, and names it in its answer.
    #[weft_db_macros::test]
    async fn an_activation_keeps_and_names_what_a_removed_trigger_holds(pool: Pool) {
        let state = dispatcher(&pool).await;
        let id = uuid::Uuid::new_v4();
        registered(&state, id, vec![trigger("entry", &[])]).await;
        switched_on(&state, id, "old", "old-tok", None).await;
        arrives(&pool, "old-tok").await;

        let answer = turn_entry_on(&state, id).await.unwrap();
        assert_eq!(answer.turned_on.iter().flat_map(|owned| &owned.triggers).collect::<Vec<_>>(), ["entry"]);
        assert_eq!(answer.gone_on, [weft_core::activation::OwnerTriggers { owner: Owner::Shared, triggers: vec!["old".into()] }]);
        let held = weft_core::projects::HeldWork { arrivals: 1, paused: 0 };
        assert_eq!(answer.gone_holding, [weft_core::activation::GoneHolding { trigger: "old".into(), owner: Owner::Shared, held, dated: 0 }]);
        assert!(state.registrations.signal_get("old-tok").await.unwrap().is_some());
        let left: i64 = pool.scalar("SELECT COUNT(*) FROM parked_fire WHERE token = 'old-tok'", &[]).await.unwrap();
        assert_eq!(left, 1, "the work is still there");
    }
}
