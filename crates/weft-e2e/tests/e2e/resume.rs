//! Platform: a worker crashes mid-run and the job resumes on a FRESH
//! worker. This is the core local-reliability guarantee (a single machine's
//! worker dies; parked work must survive).
//!
//! Shape: reuse the `human_form` fixture (an event starts a flow that suspends
//! at a HumanQuery). While suspended, KILL the worker process from the host (a
//! fake crash). Then answer the form: the resume task is NOT pinned to the dead
//! worker, so a worker (fresh, re-seeded from the journal) picks it up and
//! completes.
//!
//! Proof is by INFERENCE, and airtight: we kill the ONLY live worker while the
//! run is parked at the form (before we send the answer, so it provably
//! had not finished), then assert it still completed with the right approval. A
//! dead worker cannot finish a job, so a fresh one must have resumed it.
//!
//! Why this fixture: only a resumable park (a signal/form) survives a worker
//! death; a node holding a live-caller connection is terminally
//! cancelled when its worker dies (the external connection died with it), so it is
//! the wrong shape for a resume test. A HumanQuery suspension is unpinned and
//! resumes anywhere.
#![cfg(feature = "e2e")]

use std::time::Duration;

use serde_json::json;
use weft_e2e::{ensure, fakes::{BusyOnceFake, SseFake}, human, platform::Platform, project::Project, run, SettledRun};

#[tokio::test]
async fn worker_crash_resumes_on_fresh_worker() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let platform = Platform::connect(&disp).await?;
    let mut project = Project::prepare("human_form", disp.clone()).await?;
    let pid = project.id();

    // Bring up the entry feed + activate (a HumanQuery resume only dispatches on
    // an active project; activation also brings up the form-routing listener).
    let feed = SseFake::start().await?;
    project.substitute_in_main("__E2E_FAKE_URL__", &feed.url())?;
    project.activate().await?;

    // Start a fresh run that runs to HumanQuery and suspends.
    let before = run::runs(&disp, &pid).await?;
    feed.wait_for_subscriber(Duration::from_secs(60)).await?;
    feed.push_event("go", &json!({ "value": "the change" }).to_string())?;
    let run_id =
        run::wait_for_triggered_run(&disp, &pid, &before, Duration::from_secs(60)).await?;

    // Wait until the run is genuinely parked at the form (the worker has
    // registered the suspension), THEN kill its worker to fake a crash. We kill
    // every worker process of the project; an empty kill set would mean the
    // worker already idle-exited (also a valid resume path), but we assert at
    // least one was live so this test exercises the abrupt-crash path on
    // purpose, not by accident.
    let review = human::wait_for_form_by_node(&disp, &pid, "review").await?;
    // Its trigger pauses it at once (`pauseAfterSecs: 0`); the form shows
    // as the wait registers, a moment before the pause is on record.
    run::wait_for_status(&disp, run_id, "waiting_for_input").await?;
    let killed = platform.kill_workers(&pid).await?;
    assert!(
        !killed.is_empty(),
        "expected a live worker to kill while the run was suspended at the form; \
         killed none (the worker idle-exited before we caught it). Widen the window."
    );

    // Answer the form. The resume task is not pinned to the dead worker, so a
    // worker (fresh, re-seeded from the journal) picks it up and finishes.
    human::answer_form(&disp, &review, &json!({ "decision": "approve" })).await?;

    // The worker that ran it is dead, so a completed run with the right
    // approval was resumed by a fresh one (see the module docs).
    let settled = SettledRun::observe(&disp, run_id).await?;
    settled.completed()?;
    settled.assert_input("out", "data", &json!(true))?;

    project.finish().await
}

/// A node with `_retry` met a busy service: the wait between its two tries
/// is a pause of the run, so with every worker dead by then, a fresh one
/// makes the second try when the timer is over.
#[tokio::test]
async fn a_busy_service_is_tried_again_by_a_fresh_worker() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let platform = Platform::connect(&disp).await?;
    let mut project = Project::prepare("human_form", disp.clone()).await?;
    let pid = project.id();
    let feed = SseFake::start().await?;
    // Long enough to see the run paused and kill its worker meanwhile.
    let service = BusyOnceFake::start(20).await?;
    project.set_main(&format!(
        r#"start = TestSseTrigger -> (value: String) {{
  url: "{}"
  event_name: "go"
  pauseAfterSecs: 0
}}

call = HttpRequest {{ url: "{}", method: "GET", _retry: 2 }}
call._should_flow = start.value

out = Debug
out.data = call.body
"#,
        feed.url(),
        service.url()
    ))?;
    project.activate().await?;

    let before = run::runs(&disp, &pid).await?;
    feed.wait_for_subscriber(Duration::from_secs(60)).await?;
    feed.push_event("go", &json!({ "value": "go" }).to_string())?;
    let run_id = run::wait_for_triggered_run(&disp, &pid, &before, Duration::from_secs(60)).await?;

    run::wait_for_status(&disp, run_id, "waiting_for_input").await?;
    let killed = platform.kill_workers(&pid).await?;
    anyhow::ensure!(!killed.is_empty(), "expected a live worker to kill while the run waited for its next try");
    anyhow::ensure!(service.calls() == 1, "the second try has not gone out yet: {} calls", service.calls());

    let settled = SettledRun::observe(&disp, run_id).await?;
    settled.completed()?;
    settled.assert_input("out", "data", &json!("ready"))?;
    anyhow::ensure!(service.calls() == 2, "one busy answer, one more try: {} calls", service.calls());
    let failed: Vec<_> = settled.events_of("call").filter(|e| e.kind() == "node_try_failed").collect();
    anyhow::ensure!(failed.len() == 1, "the failed try is on the run's record once: {failed:?}");

    project.finish().await
}
