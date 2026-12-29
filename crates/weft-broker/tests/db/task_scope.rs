//! Layer-3 contract test for whose a task is when a caller asks about it
//! (`weft_broker::scope::require_task_owned_by`, behind
//! `POST /v1/task/wait-terminal`), against a REAL Postgres: the project
//! is read from the task's row, or from its run's when the task names
//! only a run.

use axum::http::StatusCode;
use weft_broker::auth::{CallerIdentity, CallerScope, Role};
use weft_broker::scope::require_task_owned_by;
use weft_task_store::db::Pool;
use weft_task_store::{NewTask, TaskKind};

use super::run_claim::{queued, PROJECT, TENANT};

fn worker_of(project: uuid::Uuid) -> CallerIdentity {
    CallerIdentity { scope: CallerScope::Tenant { tenant: TENANT.into(), project }, role: Role::Worker, replica: Some("w1".into()) }
}

/// A worker of another project of the same tenant is refused a task of
/// this one, whether the task names the project or only one of its runs,
/// the way every other verb refuses; the project's own worker and a
/// pooled listener are let through, and a task nobody enqueued is a 404.
#[weft_db_macros::test]
async fn a_worker_is_refused_another_projects_task(pool: Pool) {
    let run_id = queued(&pool).await;
    let enqueue = |kind, project_id, run_id| {
        let spec = NewTask { kind, project_id, dedup_key: None, run_id, tenant_id: TENANT.into(), payload: serde_json::json!({}) };
        weft_task_store::tasks::enqueue(&pool, spec)
    };
    let names_project = enqueue(TaskKind::ProgramCall, Some(PROJECT), Some(run_id)).await.unwrap();
    let names_run_only = enqueue(TaskKind::RegisterSignal, None, Some(run_id)).await.unwrap();

    let sibling = worker_of(uuid::Uuid::from_u128(2));
    for task in [names_project, names_run_only] {
        let refused = require_task_owned_by(&pool, &sibling, task).await.unwrap_err();
        assert_eq!(refused.0, StatusCode::FORBIDDEN, "{}", refused.1);
        assert!(refused.1.contains("different project"), "{}", refused.1);
        require_task_owned_by(&pool, &worker_of(PROJECT), task).await.expect("its own project's worker");
        let listener = CallerIdentity { scope: CallerScope::ControlPlane, role: Role::Listener, replica: None };
        require_task_owned_by(&pool, &listener, task).await.expect("a pooled listener");
    }
    let unknown = require_task_owned_by(&pool, &sibling, uuid::Uuid::from_u128(99)).await.unwrap_err();
    assert_eq!(unknown.0, StatusCode::NOT_FOUND);
}
