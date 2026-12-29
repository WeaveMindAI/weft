//! A task as its producers and the wire see it: what a producer asks for
//! ([`NewTask`]), the row it becomes ([`Task`]), and how it ended
//! ([`TaskOutcome`]). The `task` table and every statement on it are
//! `weft_task_store::tasks`.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Where a task stands: weft-core's, since a client waiting on a task
/// reads it off the wire.
pub use weft_core::task::TaskStatus;

/// A row from the `task` table. Producers fill `NewTask`; consumers
/// receive `Task` from `claim_next`.
///
/// Derives serde directly: this is also the wire shape used by
/// `weft-broker-client::protocol`. A new field on this struct
/// shows up on the wire automatically; no mirror type to keep in
/// sync.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    /// The kind as stored, a [`crate::TaskKind`]'s tag. Kept as text: a row
    /// written by another weft version may name a kind this build does not
    /// know, and the executor fails that task by name rather than the claim
    /// failing to read it.
    pub kind: String,
    pub status: TaskStatus,
    pub project_id: Option<Uuid>,
    /// What its producer named the work (`NewTask::dedup_key`), when it
    /// named it: the same each time the producer asks for the same work.
    #[serde(default)]
    pub dedup_key: Option<String>,
    /// The run that asked for the work, when one did.
    pub run_id: Option<weft_core::RunId>,
    /// The tenant the task belongs to: every task has one, and the dedup
    /// uniqueness is scoped by it.
    pub tenant_id: String,
    /// How many times this row has been claimed, INCLUDING the claim
    /// that returned this value. 1 on the first claim; > 1 means a
    /// prior claim existed (lease expired, or the claimer surrendered
    /// and requeued), which an executor guarding a non-re-runnable
    /// side effect reads to tell a fresh run from a retry.
    pub attempts: i32,
    pub payload: Value,
}

/// Producer-side spec for enqueuing a task. Serializable for the
/// same reason as `Task`: it's the wire shape on
/// `/v1/task/enqueue_dedup`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewTask {
    /// What the task is. Stored on `task.kind` as its serde tag; a producer
    /// can only ask for a kind this build knows.
    pub kind: crate::TaskKind,
    pub project_id: Option<Uuid>,
    pub dedup_key: Option<String>,
    /// The run that asks for the work, when one does.
    pub run_id: Option<weft_core::RunId>,
    /// The tenant the task belongs to: required, because the dedup
    /// uniqueness is scoped by it (a NULL tenant would never dedup) and
    /// every task is somebody's.
    pub tenant_id: String,
    pub payload: Value,
}

/// Result of an `enqueue_dedup` call. Both arms carry the live row's
/// id; the variant tells the caller whether THIS call inserted the
/// row (in which case the executor will run their payload) or
/// attached to a row already in flight from a sibling caller.
///
/// Most callers only want the id (`outcome.id()`); the variant
/// exists for callers that care about idempotency tracing.
#[derive(Debug, Clone)]
pub enum DedupOutcome {
    Inserted(Uuid),
    AlreadyLive(Uuid),
}

impl DedupOutcome {
    /// The task's id: the new one, or the live one it collapsed onto.
    pub fn id(&self) -> Uuid {
        match self {
            Self::Inserted(id) | Self::AlreadyLive(id) => *id,
        }
    }
}

/// Outcome of `wait_for_terminal`. The dispatcher's task executor
/// returns this when a task it enqueued reaches a terminal state.
pub struct TaskOutcome {
    pub status: TaskStatus,
    pub result: Option<Value>,
    pub error: Option<String>,
}

#[cfg(test)]
mod wire_tests {
    // Layer-2 wire-shape tests: NewTask and Task are the JSON contract on
    // `/v1/task/enqueue_dedup` (producer sends NewTask, the row round-trips as
    // Task). Round-trip them through serde_json so a renamed/retyped field breaks
    // the test, not a live enqueue.
    use super::*;

    #[test]
    fn new_task_json_round_trips() {
        let original = NewTask {
            kind: crate::TaskKind::Resync,
            project_id: Some(Uuid::from_u128(1)),
            dedup_key: Some("d1".to_string()),
            run_id: Some(Uuid::from_u128(2)),
            tenant_id: "t1".to_string(),
            payload: serde_json::json!({ "a": 1, "nested": [true, null] }),
        };
        let json = serde_json::to_string(&original).unwrap();
        let back: NewTask = serde_json::from_str(&json).unwrap();
        assert_eq!(back.kind, original.kind);
        assert_eq!(back.project_id, original.project_id);
        assert_eq!(back.dedup_key, original.dedup_key);
        assert_eq!(back.run_id, original.run_id);
        assert_eq!(back.tenant_id, original.tenant_id);
        assert_eq!(back.payload, original.payload);
        // The kind travels as its plain tag.
        assert!(json.contains("\"kind\":\"resync\""));
    }

    #[test]
    fn task_json_round_trips_with_null_optionals() {
        let original = Task {
            id: Uuid::nil(),
            kind: crate::TaskKind::RegisterSignal.to_string(),
            status: TaskStatus::Pending,
            project_id: None,
            dedup_key: None,
            run_id: None,
            tenant_id: "t".into(),
            attempts: 2,
            payload: serde_json::json!(null),
        };
        let json = serde_json::to_string(&original).unwrap();
        let back: Task = serde_json::from_str(&json).unwrap();
        assert_eq!(back.id, original.id);
        assert_eq!(back.kind, original.kind);
        assert_eq!(back.status, original.status);
        assert_eq!(back.project_id, original.project_id);
        assert_eq!(back.run_id, original.run_id);
        assert_eq!(back.tenant_id, original.tenant_id);
        assert_eq!(back.attempts, original.attempts);
        assert_eq!(back.payload, original.payload);
        assert!(json.contains("\"status\":\"pending\""));
    }

    /// Every task is somebody's: a task naming no tenant is refused on
    /// the wire, never stored as one that would never dedup.
    #[test]
    fn a_task_without_a_tenant_is_refused() {
        let json = r#"{
            "kind": "fire_signal",
            "project_id": null,
            "dedup_key": null,
            "run_id": null,
            "tenant_id": null,
            "payload": {}
        }"#;
        assert!(serde_json::from_str::<NewTask>(json).is_err());
    }
}
