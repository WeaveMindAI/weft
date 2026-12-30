//! `run_node_test` task: run ONE node self-test on the project's test
//! server (the per-package node-test image, served like a worker by the
//! platform's `Runner`) and complete the task with its report.
//!
//! The dispatcher holds the task and calls the test server directly,
//! `POST /_weft/test`, and the server answers with the report once the
//! test ran. A LIVE run is a real recorded run, its id the task's: the
//! test server bears it, drives it under a replica named after the task
//! (its lease kept by the server's own ticks) and ends it once the report
//! is in (`weft_engine::test_rig::LiveTestRunner`), so the test's
//! connection resolution takes the exact production path through the
//! broker, including a credential source that answers a relay instead of
//! a raw key. A server that goes away mid-test leaves its run to the
//! lost-run sweep, which ends it.
//!
//! Task semantics: a FAILING test is a SUCCESSFUL task (the report says
//! `passed: false`); the executor errors only when the run itself could
//! not happen (image missing, the server refusing the request).
//!
//! Idempotency under re-claim (a surrendered lease requeues the task; a
//! lapsed one is rescued by `tasks::claim_next`): the run and the replica both
//! derive from the task id. Where the test stands is kept on the TASK row
//! ([`Progress`], through `tasks::store_result_partial`). A live test
//! writes that its call is about to be made just before making it, and
//! every test writes its report before anything else, trying that write
//! again in place while the database does not take it. So a re-claim
//! that finds the report returns it with no call, one that finds nothing
//! makes the call (nothing ran), and one that finds a live call begun
//! with no report cannot know whether the test ran (and spent money), so
//! it fails loudly instead of ever spending twice.

use anyhow::Result;
use async_trait::async_trait;
use serde::Serialize;
use serde_json::Value;

use weft_task_store::executor::TaskExecutor;
use weft_task_wire::tasks::Task;
use weft_task_wire::RunNodeTestPayload;

use crate::state::DispatcherState;

/// The test server's request, as `weft_engine::test_runner` reads it.
/// The dispatcher does not link the engine, so the shape is restated.
// SYNC: TestRequest <-> crates/weft-engine/src/test_runner.rs TestRequest
#[derive(Debug, Serialize)]
struct TestRequest<'a> {
    node: &'a str,
    test: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    live: Option<LiveTest<'a>>,
}

// SYNC: LiveTest <-> crates/weft-engine/src/test_runner.rs LiveRequest
#[derive(Debug, Serialize)]
struct LiveTest<'a> {
    connections: &'a std::collections::BTreeMap<String, String>,
    run_id: uuid::Uuid,
    replica: &'a str,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    fixtures: &'a std::collections::BTreeMap<String, String>,
}

/// Where a test stands, kept on its task's row between claims.
#[derive(Debug, Clone, PartialEq, Serialize, serde::Deserialize)]
#[serde(tag = "at", rename_all = "snake_case")]
enum Progress {
    /// A live test's call to the test server is about to be made.
    Calling,
    /// The test ran: its report.
    Reported { report: Value },
}

/// What a claim does with what an earlier claim left on the row.
#[derive(Debug, PartialEq)]
enum Next {
    /// The test already ran: its report is the answer.
    Answer(Value),
    /// Make the call; a live one says so on the row first.
    Call { mark: bool },
}

/// What this claim of a test does, from what the row keeps. How many
/// times the task was claimed says nothing: a task given back before its
/// call (the database busy, a dispatcher stopping) ran nothing.
fn next(stored: Option<Progress>, live: bool) -> Result<Next> {
    match stored {
        Some(Progress::Reported { report }) => Ok(Next::Answer(report)),
        Some(Progress::Calling) if live => anyhow::bail!(
            "an earlier try of this live test began its call to the test server and recorded no report; the test may or \
             may not have run (and spent money), so it is not run again by itself. Run the test again"
        ),
        // A test that spends nothing writes no mark, and runs again freely.
        Some(Progress::Calling) | None => Ok(Next::Call { mark: live }),
    }
}

pub struct RunNodeTestExecutor;

#[async_trait]
impl TaskExecutor<DispatcherState> for RunNodeTestExecutor {
    async fn execute(&self, state: &DispatcherState, task: &Task) -> Result<Value> {
        let payload: RunNodeTestPayload = serde_json::from_value(task.payload.clone())?;
        for (name, value) in &payload.fixtures {
            require_fixture_safe(name, value)?;
        }
        // The replica the run names itself with, and on a live run the
        // run: both the task's, so every claim lands on the same ones.
        let replica = format!("node-test-{}", task.id.simple());
        let run_id: Option<weft_core::RunId> = payload.live_connections.as_ref().map(|_| task.id);

        let stored = weft_task_store::tasks::stored_result(&state.pg_pool, task.id)
            .await?
            .map(serde_json::from_value::<Progress>)
            .transpose()
            .map_err(|e| anyhow::anyhow!("{}: {e}", UNREADABLE))?;
        let mark = match next(stored, run_id.is_some())? {
            Next::Answer(report) => return Ok(report),
            Next::Call { mark } => mark.then_some(task.id),
        };
        let report = call_test_server(state, &payload, &replica, run_id, mark).await?;
        keep_report(state, task.id, &report).await?;
        Ok(report)
    }
}

/// Keep `progress` on the task's row.
async fn keep(state: &DispatcherState, task: uuid::Uuid, progress: &Progress) -> Result<()> {
    weft_task_store::tasks::store_result_partial(&state.pg_pool, task, state.replica.as_str(), &serde_json::to_value(progress)?).await
}

/// Keep the report of a test that ran, so a later claim answers it
/// instead of running the test again. A database that does not take the
/// write is asked again in place, for as long as this claim lives: the
/// test ran (a live one spent money), and giving the task back with no
/// report would throw that away.
async fn keep_report(state: &DispatcherState, task: uuid::Uuid, report: &Value) -> Result<()> {
    let reported = Progress::Reported { report: report.clone() };
    loop {
        match keep(state, task, &reported).await {
            Ok(()) => return Ok(()),
            Err(e) if weft_task_store::db::database_did_not_take(&e) => {
                tracing::warn!(target: "weft_dispatcher::run_node_test", %task, error = %format!("{e:#}"), "the test ran and the database did not take its report; writing it again");
                tokio::time::sleep(weft_core::time_scale::scaled(REPORT_WRITE_AGAIN)).await;
            }
            Err(e) => {
                tracing::error!(target: "weft_dispatcher::run_node_test", %task, %report, error = %format!("{e:#}"), "the test ran and its report could not be kept");
                return Err(e.context("the test ran, and its report could not be kept on its task"));
            }
        }
    }
}

/// What the task says when what it kept of its test does not read as a
/// [`Progress`]: a weft before this one kept the bare report there, and a
/// test that was under way across the update cannot be picked up.
const UNREADABLE: &str = "what the task keeps of its test does not read (a weft before this one may have stored it): run the test again";

/// How long a report's write the database did not take waits before it
/// is made again.
const REPORT_WRITE_AGAIN: std::time::Duration = std::time::Duration::from_secs(5);

/// Call the project's test server at the payload's image for one test
/// and read its report. With `mark` (a live test's task), the row says
/// the call is about to be made just before it is, once everything that
/// can fail before it has passed.
async fn call_test_server(
    state: &DispatcherState,
    payload: &RunNodeTestPayload,
    replica: &str,
    run_id: Option<weft_core::RunId>,
    mark: Option<uuid::Uuid>,
) -> Result<Value> {
    let target = weft_platform_traits::WorkerTarget {
        tenant: payload.tenant.clone(),
        project: payload.project_id,
        image: payload.image_ref.clone(),
        binary_hash: None,
        settings: state.worker_defaults.clone(),
    };
    // A test the user asked for waits out its worker's start, which ends
    // on its own (ready, or failed naming why).
    let endpoint = state.runner.endpoint(&target, weft_platform_traits::Patience::ToTheEnd).await?;
    let request = TestRequest {
        node: &payload.node,
        test: &payload.test,
        live: payload.live_connections.as_ref().zip(run_id).map(|(connections, run_id)| LiveTest {
            connections,
            run_id,
            replica,
            fixtures: &payload.fixtures,
        }),
    };
    if let Some(task) = mark {
        keep(state, task, &Progress::Calling).await?;
    }
    // No limit on the call: it runs the node's own code, as long as the
    // test the person wrote takes.
    let resp = state
        .http
        .post(format!("{}/_weft/test", endpoint.base_url.trim_end_matches('/')))
        .header(weft_process::WORKER_AUTH_HEADER, endpoint.auth_value())
        .json(&request)
        .send()
        .await
        .map_err(|e| {
            state.runner.call_ended(&target, weft_platform_traits::WorkerCall::no_answer(&e));
            anyhow::anyhow!("call the test server at {}: {e}", endpoint.base_url)
        })?;
    let status = resp.status();
    let call = weft_platform_traits::WorkerCall::answered(status, resp.headers());
    state.runner.call_ended(&target, call);
    if call.platform_refused() {
        anyhow::bail!("the platform refused weft's call to the test server at {} ({status}): weft's account may not invoke it", endpoint.base_url);
    }
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("the test server answered {status}: {body}");
    }
    let report = resp.json().await.map_err(|e| anyhow::anyhow!("read the test report: {e}"))?;
    drop(endpoint);
    Ok(report)
}

/// A fixture pair: the name must be a `WEFT_NODE_TEST_*` identifier (the
/// reserved fixture namespace), the value printable single-line text.
fn require_fixture_safe(name: &str, value: &str) -> Result<()> {
    let name_ok = name.starts_with("WEFT_NODE_TEST_")
        && name.len() <= 200
        && name.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
    if !name_ok {
        anyhow::bail!(
            "run_node_test: fixture '{name}' is not a WEFT_NODE_TEST_* env identifier \
             (ascii uppercase/digits/underscores)"
        );
    }
    if value.is_empty() || value.len() > 4096 || value.bytes().any(|b| b.is_ascii_control()) {
        anyhow::bail!(
            "run_node_test: fixture '{name}' value must be non-empty single-line text \
             (no control characters, at most 4096 bytes)"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixtures_are_gated() {
        assert!(require_fixture_safe("WEFT_NODE_TEST_CHAT_ID", "123").is_ok());
        assert!(require_fixture_safe("WEFT_BROKER_URL", "x").is_err(), "only the reserved fixture namespace");
        assert!(require_fixture_safe("WEFT_NODE_TEST_lower", "x").is_err());
        assert!(require_fixture_safe("WEFT_NODE_TEST_X", "two\nlines").is_err());
        assert!(require_fixture_safe("WEFT_NODE_TEST_X", "").is_err());
    }

    /// A live test is never called twice, and what decides is whether its
    /// call was begun, never how often its task was claimed: a task given
    /// back before the call ran nothing and makes it; one whose call
    /// began with no report fails; one with its report answers it. What
    /// the row keeps reads back as it was written.
    #[test]
    fn a_live_test_runs_again_only_when_its_call_never_began() {
        assert_eq!(next(None, true).unwrap(), Next::Call { mark: true });
        assert_eq!(next(None, false).unwrap(), Next::Call { mark: false });
        assert_eq!(next(Some(Progress::Calling), false).unwrap(), Next::Call { mark: false });
        let began = next(Some(Progress::Calling), true).unwrap_err().to_string();
        assert!(began.contains("began its call") && began.contains("may not have run"), "{began}");
        let report = serde_json::json!({ "passed": false });
        for live in [true, false] {
            assert_eq!(next(Some(Progress::Reported { report: report.clone() }), live).unwrap(), Next::Answer(report.clone()));
        }
        for progress in [Progress::Calling, Progress::Reported { report: report.clone() }] {
            let kept = serde_json::to_value(&progress).unwrap();
            assert_eq!(serde_json::from_value::<Progress>(kept).unwrap(), progress);
        }
        assert_eq!(serde_json::to_value(Progress::Calling).unwrap(), serde_json::json!({ "at": "calling" }));
    }

    /// The request the test server reads: a live run carries the
    /// connection of each service it declared, its run, replica and
    /// fixtures; a free-tier run none.
    #[test]
    fn the_test_request_reads_as_the_server_expects() {
        let fixtures = std::collections::BTreeMap::from([("WEFT_NODE_TEST_CHAT".to_string(), "1".to_string())]);
        let run_id = uuid::Uuid::from_u128(7);
        let connections = std::collections::BTreeMap::from([("slack".to_string(), "c1".to_string())]);
        let live = TestRequest {
            node: "SlackSendMessage",
            test: "posts",
            live: Some(LiveTest { connections: &connections, run_id, replica: "node-test-x", fixtures: &fixtures }),
        };
        assert_eq!(
            serde_json::to_value(&live).unwrap(),
            serde_json::json!({
                "node": "SlackSendMessage", "test": "posts",
                "live": { "connections": { "slack": "c1" }, "run_id": run_id, "replica": "node-test-x", "fixtures": { "WEFT_NODE_TEST_CHAT": "1" } }
            })
        );
        let free = TestRequest { node: "Text", test: "t", live: None };
        assert_eq!(serde_json::to_value(&free).unwrap(), serde_json::json!({ "node": "Text", "test": "t" }));
    }
}
