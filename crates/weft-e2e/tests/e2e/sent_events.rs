//! A program sending events to its own trigger, through every tier: the
//! worker's call, the dispatcher that hands the event over or keeps it for
//! its date, the alarm that wakes it, and the run each one starts.
#![cfg(feature = "e2e")]

use serde_json::{json, Value};
use weft_e2e::{ensure, live, project::Project, run};

/// One call sends an event now and one for a few seconds later. Each
/// starts one run, the one its send named, with what it was sent, and the
/// dated one starts at its date.
#[tokio::test]
async fn a_program_starts_its_own_runs_now_and_at_a_date() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let mut project = Project::prepare("sent_events", disp.clone()).await?;
    let base = project.unique_live_path()?;
    project.activate().await?;

    let before = run::runs(&disp, &project.id()).await?;
    let at = chrono::Utc::now() + chrono::Duration::seconds(8);
    let (code, _, body) = live::http_json(&disp, reqwest::Method::POST, &format!("{base}/go"), &[], &json!({ "at": at.to_rfc3339() })).await?;
    let said = String::from_utf8_lossy(&body).into_owned();
    anyhow::ensure!(code == 200, "{code}: {said}");
    let ids: Value = serde_json::from_str(&said)?;

    // The call's own run and the two it started, no more.
    let started = run::wait_for_triggered_runs(&disp, &project.id(), &before, 3, std::time::Duration::from_secs(60)).await?;
    anyhow::ensure!(chrono::Utc::now() >= at, "the third is the dated one, and it came before its date");
    for step in ["now", "later"] {
        let id: uuid::Uuid = ids[step].as_str().unwrap_or_default().parse()?;
        anyhow::ensure!(started.contains(&id), "the run '{step}' named ({id}) is one of {started:?}");
        project.settled(id).await?.completed()?.assert_output("landed", &json!({ "step": step }))?;
    }
    project.finish().await
}
