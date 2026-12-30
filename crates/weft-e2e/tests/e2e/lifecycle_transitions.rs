//! Layer-4: the project-lifecycle state machine, transition by transition.
//!
//! `compute_available_actions` (crates/weft-dispatcher/src/api/project.rs)
//! defines the reconciliation table: every stable state
//! offers exactly its legal verbs, and every transitional state offers ONLY
//! its cancel. Every verb that takes triggers down answers the same three
//! questions (`weft_core::take_down`: the door, what is held, what is
//! running). These tests drive ONE evolving project per test through real
//! verbs (CLI + HTTP, as a user would) and assert the table's answer
//! (`available_actions`), each trigger's state (`triggers`), the rejections
//! (REJ cells must 4xx), and what becomes of the runs (`--running wait`
//! lets them finish on their own version and the command goes on only once
//! they have: a deactivate answers, a resync brings its triggers back on
//! the new build, an infra stop lets the infra go; `cancel` stops them).
//!
//! The lever for "a real run is running" is the `lifecycle` fixture's
//! HoldGate node: it polls a rig-owned fake URL until the rig releases it, so
//! the rig can hold a run open across a take-down and finish it on cue.
//! Source-shape transitions (no-infra -> infra -> orphan, plain -> trigger)
//! are real `main.weft` rewrites followed by the next verb, exactly as a user
//! editing source.
//!
//! Coverage that deliberately does NOT live here:
//!   - `cancel_build`: the build gate only engages when there is a builder; the
//!     local CLI builds before the verb, so there is no `building` window to
//!     cancel against this rig.
//!   - `cancel_activate`: trigger setup on this rig completes in milliseconds
//!     (no deterministic `activating` window to race); the same master rule
//!     is covered below through the window an infra stop's `--running wait`
//!     holds open.
#![cfg(feature = "e2e")]

use crate::common;

use anyhow::Context as _;
use std::time::Duration;

use common::*;
use serde_json::json;
use weft_e2e::client::cli;
use weft_e2e::fakes::{PollFake, SseFake};
use weft_e2e::status::{self, STATUS_DEADLINE};
use weft_e2e::{ensure, human, infra, run, Project, SettledRun};

/// The infra concern's REJ cells, the stop that waits for its runs, and
/// infra cancel: resting infra gates run; a stop with `--running wait`
/// over a running run holds the infra up (master rule: only
/// `infra_cancel` offered, run rejected, the run keeps running); `weft
/// infra cancel` calls the stop off WITHOUT killing the run; the released
/// run then completes untouched.
#[tokio::test]
async fn infra_stop_drains_and_cancel_halts() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let mut project = Project::prepare("lifecycle", disp.clone()).await?;
    let pid = project.id();

    let gate = PollFake::start(HOLD).await?;
    project.add_node_from_fixture("infra_min", "mini_service")?;
    project.set_main(&graph_infra_hold(&gate.url()))?;

    // Run before infra is up: the CLI registers, then the dispatcher rejects
    // (declared infra not running). That registration makes the resting row
    // observable.
    let attempt = cli(project.dispatcher(), project.dir(), &["run", "--json"]).await?;
    anyhow::ensure!(
        !attempt.success,
        "run must fail while declared infra is not running; stdout: {}",
        attempt.stdout
    );
    let s = status::fetch(&disp, &pid).await?;
    s.assert_actions_exactly(&["infra_start"])?;
    assert_run_rejected(&project, "infra resting", INFRA_GATE).await?;

    // Provision, then hold a run open.
    infra::start_and_wait_running(&mut project, INFRA_NODE).await?;
    status::fetch(&disp, &pid)
        .await?
        .assert_actions_exactly(&["run", "infra_stop", "infra_terminate"])?;
    let run_id = run::start(&mut project).await?;
    status::wait_until(&disp, &pid, "run to be live", STATUS_DEADLINE, |s| {
        s.running_count() >= 1
    })
    .await?;

    // Stop with `--running wait` (an infra stop's default, spelled out):
    // the infra stays up until the run reaching it ends. While the stop
    // waits the master rule collapses the table to its cancel, and nothing
    // new is admitted.
    let stop = spawn_weft(&project, vec!["infra".into(), "stop".into(), "--running".into(), "wait".into()]);
    status::wait_until(&disp, &pid, "stop drain to gate the table", STATUS_DEADLINE, |s| {
        s.available_actions() == vec!["infra_cancel"]
    })
    .await?;
    assert_run_rejected(&project, "infra stop draining", LIFECYCLE_GATE).await?;
    anyhow::ensure!(
        run_status(&disp, run_id).await? == "running",
        "the waiting stop must not kill the running run"
    );

    // Cancel the stop: HALT, not rollback. The infra stays running, the
    // run stays running, the table returns to the stable running row.
    project.weft(&["infra", "cancel"]).await?;
    status::wait_until(&disp, &pid, "cancelled stop to settle", STATUS_DEADLINE, |s| {
        s.available_actions() == vec!["run", "infra_stop", "infra_terminate"]
            && s.infra_rollup() == "running"
    })
    .await?;
    anyhow::ensure!(
        run_status(&disp, run_id).await? == "running",
        "infra cancel must not touch the running run"
    );
    let stop_out = stop.await??;
    anyhow::ensure!(
        !stop_out.success,
        "the cancelled stop must not report success; stdout: {}",
        stop_out.stdout
    );

    // Release: the held run completes untouched by all of the above.
    gate.set_body(RELEASE).await;
    SettledRun::observe(&disp, run_id)
        .await?
        .completed()?
        .assert_input("out", "data", &json!("released"))?;

    // Terminate with nothing running: immediate, back to the resting row.
    infra::terminate_and_wait_gone(&project, INFRA_NODE).await?;
    status::fetch(&disp, &pid).await?.assert_actions_exactly(&["infra_start"])?;

    project.finish().await
}

/// The trigger axis: activate (again, with nothing off: no error);
/// deactivate with `--running wait` (the default), which takes the trigger
/// down at once and answers only once the run it fired has ended;
/// deactivate with `--running cancel`, which cancels it; resync under
/// `wait`, which lets the run going on the old version finish there and
/// only then brings the trigger back on the new build; and resync under
/// `cancel`, which cancels that run and switches. All against REAL Fire
/// runs held open by the gate.
#[tokio::test]
async fn deactivate_and_resync_wait_for_or_cancel_the_running_run() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let mut project = Project::prepare("lifecycle", disp.clone()).await?;
    let pid = project.id();

    let gate = PollFake::start(HOLD).await?;
    let feed = SseFake::start().await?;
    project.add_node_from_fixture("human_form", "test_sse_trigger")?;
    project.set_main(&graph_trigger_hold(&feed.url(), "go", &gate.url()))?;

    project.activate().await?;
    let s = status::wait_until_status(&disp, &pid, "active", STATUS_DEADLINE).await?;
    s.assert_actions_exactly(&["run", "activate", "deactivate"])?;
    anyhow::ensure!(s.trigger_state("start") == "on", "the trigger is on: {:?}", s.trigger("start"));
    // Activating with nothing off turns nothing on, and says so: a script
    // can always run it.
    let again = summary_of(&project.weft(&["activate", "--json"]).await?);
    anyhow::ensure!(again.contains("nothing to turn on"), "{again}");

    // Deactivate with the defaults: the trigger is down at once, and the
    // command answers only once the run it fired has finished. The gate
    // holds the run, so the deactivate cannot have answered before the
    // release.
    let run_id = fire_and_hold(&feed, &disp, &pid, "go").await?;
    let deactivate = spawn_weft(&project, words(&["deactivate", "--json"]));
    let s = status::wait_until_status(&disp, &pid, "inactive", STATUS_DEADLINE).await?;
    anyhow::ensure!(s.trigger_state("start") == "off", "the trigger is down: {:?}", s.trigger("start"));
    anyhow::ensure!(!deactivate.is_finished(), "the deactivate answered while the run it fired was still going");
    anyhow::ensure!(run_status(&disp, run_id).await? == "running", "`--running wait` must leave the running run alone");
    gate.set_body(RELEASE).await;
    SettledRun::observe(&disp, run_id)
        .await?
        .completed()?
        .assert_input("out", "data", &json!("released"))?;
    let said = summary_of(&answered(deactivate).await?);
    anyhow::ensure!(
        said.contains("took down 'start'") && said.contains("1 run waited for, finishing on their own version"),
        "{said}"
    );
    status::fetch(&disp, &pid).await?.assert_actions_exactly(&["run", "activate"])?;

    // Back on, a new run held, and `--running cancel` stops it.
    gate.set_body(HOLD).await;
    project.activate().await?;
    status::wait_until_status(&disp, &pid, "active", STATUS_DEADLINE).await?;
    let run_id = fire_and_hold(&feed, &disp, &pid, "go").await?;
    let said = summary_of(&project.weft(&["deactivate", "--running", "cancel", "--json"]).await?);
    anyhow::ensure!(said.contains("1 run cancelled"), "{said}");
    let settled = SettledRun::observe(&disp, run_id).await?;
    anyhow::ensure!(settled.status == "cancelled", "`--running cancel` must cancel the held run; got {}", settled.status);

    // Resync under `wait`: back on, a run held, then the source edited
    // (a new event name), so the trigger is behind the build. The resync
    // takes it down, and it stays down while the run on the old version
    // goes; once that run finishes there, the trigger comes back on the
    // new build.
    project.activate().await?;
    status::wait_until_status(&disp, &pid, "active", STATUS_DEADLINE).await?;
    let run_id = fire_and_hold(&feed, &disp, &pid, "go").await?;
    project.set_main(&graph_trigger_hold(&feed.url(), "go2", &gate.url()))?;
    let resync = spawn_weft(&project, words(&["resync", "--running", "wait", "--json"]));
    status::wait_until(&disp, &pid, "the resync to take the trigger down", STATUS_DEADLINE, |s| {
        s.transition() == "resyncing" && s.trigger_state("start") == "off"
    })
    .await?;
    anyhow::ensure!(!resync.is_finished(), "the resync answered while the old version still had a run going");
    anyhow::ensure!(run_status(&disp, run_id).await? == "running", "the resync must leave the old version's run going");
    let s = status::fetch(&disp, &pid).await?;
    anyhow::ensure!(
        s.trigger_state("start") == "off",
        "the trigger stays down until the old version has nothing left running: {:?}",
        s.trigger("start")
    );
    gate.set_body(RELEASE).await;
    SettledRun::observe(&disp, run_id)
        .await?
        .completed()?
        .assert_input("out", "data", &json!("released"))?;
    let said = summary_of(&answered(resync).await?);
    anyhow::ensure!(said.contains("1 run waited for, finishing on their own version"), "{said}");
    let s = status::wait_until(&disp, &pid, "the trigger back on the new build", STATUS_DEADLINE, |s| {
        s.trigger_state("start") == "on"
    })
    .await?;
    anyhow::ensure!(s.status() == "active" && !s.offers("resync"), "nothing is behind any more: {:?}", s.available_actions());

    // Resync under `cancel`: the NEW registration fires (a run held on
    // it), the source moves again, and the resync cancels that run and
    // switches at once.
    gate.set_body(HOLD).await;
    let run_id = fire_and_hold(&feed, &disp, &pid, "go2").await?;
    project.set_main(&graph_trigger_hold(&feed.url(), "go3", &gate.url()))?;
    let said = summary_of(&project.weft(&["resync", "--running", "cancel", "--json"]).await?);
    anyhow::ensure!(said.contains("1 run cancelled"), "{said}");
    let settled = SettledRun::observe(&disp, run_id).await?;
    anyhow::ensure!(settled.status == "cancelled", "a resync under `cancel` must cancel the old version's run; got {}", settled.status);
    let s = status::wait_until(&disp, &pid, "the trigger back on the newer build", STATUS_DEADLINE, |s| {
        s.trigger_state("start") == "on"
    })
    .await?;
    anyhow::ensure!(s.status() == "active" && !s.offers("resync"), "nothing is behind any more: {:?}", s.available_actions());

    gate.set_body(RELEASE).await;
    let before = run::runs(&disp, &pid).await?;
    let run_id = fire_until_run(&feed, &disp, &pid, "go3", &before).await?;
    SettledRun::observe(&disp, run_id)
        .await?
        .completed()?
        .assert_input("out", "data", &json!("released"))?;

    project.finish().await
}

/// Push `event` and wait until the run it fires is running (held by the
/// gate, which the caller set to hold).
async fn fire_and_hold(feed: &SseFake, disp: &weft_e2e::Dispatcher, pid: &uuid::Uuid, event: &str) -> anyhow::Result<uuid::Uuid> {
    let before = run::runs(disp, pid).await?;
    let run_id = fire_until_run(feed, disp, pid, event, &before).await?;
    run::wait_for_status(disp, run_id, "running").await?;
    Ok(run_id)
}

/// A command line for [`spawn_weft`].
fn words(args: &[&str]) -> Vec<String> {
    args.iter().map(|arg| arg.to_string()).collect()
}

/// What a command [`spawn_weft`] started printed, once it has answered;
/// an error when it failed.
async fn answered(command: tokio::task::JoinHandle<anyhow::Result<weft_e2e::client::CliOutput>>) -> anyhow::Result<String> {
    let out = command.await??;
    anyhow::ensure!(out.success, "`{}` failed:\n{}\n{}", out.invocation, out.stdout, out.stderr);
    Ok(out.stdout)
}

/// A trigger taken down with `--door hide` keeps listening and holds what
/// arrives instead of running it; `weft activate` releases what it held,
/// and it runs. On a second round `weft activate --held drop` drops what
/// was held instead, and nothing runs from it.
#[tokio::test]
async fn a_held_event_runs_when_activate_releases_it_or_is_dropped() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let mut project = Project::prepare("lifecycle", disp.clone()).await?;
    let pid = project.id();

    let gate = PollFake::start(RELEASE).await?;
    let feed = SseFake::start().await?;
    project.add_node_from_fixture("human_form", "test_sse_trigger")?;
    project.set_main(&graph_trigger_hold(&feed.url(), "go", &gate.url()))?;
    project.activate().await?;
    status::wait_until_status(&disp, &pid, "active", STATUS_DEADLINE).await?;

    project.weft(&["deactivate", "--door", "hide"]).await?;
    let s = status::wait_until_status(&disp, &pid, "inactive", STATUS_DEADLINE).await?;
    let copy = s.trigger_copy("start").cloned().unwrap_or_default();
    anyhow::ensure!(copy["state"] == "off" && copy["mode"] == "hide", "down, its door hiding: {copy}");

    // The event is held, and nothing runs from it while the trigger is down.
    let before = fire_runs(&disp, &pid).await?;
    push_until_held(&feed, &disp, &pid, "go", "start").await?;
    anyhow::ensure!(fire_runs(&disp, &pid).await? == before, "a held event starts no run");

    // Activate releases it: it runs, on the version the trigger is back on.
    let said = summary_of(&project.weft(&["activate", "--json"]).await?);
    anyhow::ensure!(said.contains("1 arrival released"), "{said}");
    let run_id = wait_for_one_new_fire(&disp, &pid, &before).await?;
    SettledRun::observe(&disp, run_id)
        .await?
        .completed()?
        .assert_input("out", "data", &json!("released"))?;
    let s = status::fetch(&disp, &pid).await?;
    anyhow::ensure!(s.trigger_held("start") == (0, 0), "nothing is held once it is back: {:?}", s.trigger("start"));

    // Second round: what is held is dropped instead.
    project.weft(&["deactivate", "--door", "hide"]).await?;
    status::wait_until_status(&disp, &pid, "inactive", STATUS_DEADLINE).await?;
    let before = fire_runs(&disp, &pid).await?;
    push_until_held(&feed, &disp, &pid, "go", "start").await?;
    let said = summary_of(&project.weft(&["activate", "--held", "drop", "--json"]).await?);
    anyhow::ensure!(said.contains("1 arrival dropped"), "{said}");
    let s = status::wait_until(&disp, &pid, "the trigger back on", STATUS_DEADLINE, |s| s.trigger_state("start") == "on").await?;
    anyhow::ensure!(s.trigger_held("start") == (0, 0), "the dropped event is gone: {:?}", s.trigger("start"));
    // What an activate releases is handed over before it answers (each
    // event's run is born as it is handed over), so a run released by
    // mistake would be on record by now.
    anyhow::ensure!(fire_runs(&disp, &pid).await? == before, "a dropped event never runs");

    project.finish().await
}

/// An infra stop takes down only the triggers whose cut contains that
/// infra, so the project is left partly on: status shows the one reading
/// it off and the other still on. Once the infra runs again, the trigger
/// it took down comes back on by itself and fires. One a person switched
/// off themselves stays off through the next stop and start.
#[tokio::test]
async fn an_infra_start_brings_back_the_triggers_its_stop_took_down() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let mut project = Project::prepare("lifecycle", disp.clone()).await?;
    let pid = project.id();

    let feed = SseFake::start().await?;
    project.add_node_from_fixture("infra_min", "mini_service")?;
    project.add_node_from_fixture("human_form", "test_sse_trigger")?;
    // `reads` takes its event name off the service, so it reads that infra;
    // `plain` reads nothing of it.
    project.set_main(&format!(
        "svc = MiniService\n\
         reads = TestSseTrigger -> (value: String) {{ url: \"{url}\" }}\n\
         reads.event_name = svc.status\n\
         heard = Debug\n\
         heard.data = reads.value\n\
         plain = TestSseTrigger -> (value: String) {{\n\
         \x20 url: \"{url}\"\n\
         \x20 event_name: \"plain\"\n\
         }}\n\
         also = Debug\n\
         also.data = plain.value\n",
        url = feed.url()
    ))?;

    infra::start_and_wait_running(&mut project, INFRA_NODE).await?;
    project.activate().await?;
    let s = status::wait_until_status(&disp, &pid, "active", STATUS_DEADLINE).await?;
    // Both sides of the cut, as status reads them before anything stops.
    anyhow::ensure!(s.trigger_depends_on("reads") == vec![INFRA_NODE], "{:?}", s.trigger("reads"));
    anyhow::ensure!(s.trigger_depends_on("plain").is_empty(), "{:?}", s.trigger("plain"));
    let takes_down = s.infra_takes_down(INFRA_NODE);
    anyhow::ensure!(
        takes_down == vec!["reads"],
        "stopping the service takes `reads` down and nothing else: {takes_down:?}"
    );

    let said = summary_of(&project.weft(&["infra", "stop", "--infra", INFRA_NODE, "--running", "cancel", "--json"]).await?);
    anyhow::ensure!(said.contains("'reads'") && !said.contains("'plain'"), "the stop names what it took down: {said}");
    // `plain` still listens, so the project reads active; `reads` is down,
    // and turning it on waits for its infra.
    let s = status::wait_until(&disp, &pid, "the stop took down the trigger reading it", STATUS_DEADLINE, |s| {
        s.status() == "active" && s.infra_rollup() == "stopped"
    })
    .await?;
    s.assert_actions_exactly(&["deactivate", "infra_start", "infra_terminate"])?;
    anyhow::ensure!(
        s.trigger_state("reads") == "off" && s.trigger_state("plain") == "on",
        "only the trigger reading the infra goes down: reads {:?}, plain {:?}",
        s.trigger("reads"),
        s.trigger("plain")
    );

    // The start brings `reads` back with its infra: nothing is left off.
    project.weft(&["infra", "start"]).await?;
    status::wait_until(&disp, &pid, "the start brought the trigger back", STATUS_DEADLINE, |s| {
        s.infra_rollup() == "running" && s.trigger_state("reads") == "on" && s.trigger_state("plain") == "on"
    })
    .await?
    .assert_actions_exactly(&["run", "activate", "deactivate", "infra_stop", "infra_terminate"])?;

    // `plain` never let go of the feed, so one subscriber says nothing about
    // `reads`: wait until both are listening before pushing.
    feed.wait_for_subscribers(2, std::time::Duration::from_secs(60)).await?;
    let before = run::runs(&disp, &pid).await?;
    let run_id = fire_until_run(&feed, &disp, &pid, "ready", &before).await?;
    SettledRun::observe(&disp, run_id)
        .await?
        .completed()?
        .assert_input("heard", "data", &json!("go"))?;

    // Switched off by a person, `reads` stays off through a stop and a
    // start: only what the stop itself took down comes back.
    project.weft(&["deactivate", "--trigger", "reads", "--running", "cancel"]).await?;
    project.weft(&["infra", "stop", "--running", "cancel"]).await?;
    status::wait_until(&disp, &pid, "the infra stopped", STATUS_DEADLINE, |s| s.infra_rollup() == "stopped").await?;
    infra::start_and_wait_running(&mut project, INFRA_NODE).await?;
    let s = status::wait_until_status(&disp, &pid, "active", STATUS_DEADLINE).await?;
    s.assert_actions_exactly(&["run", "deactivate", "activate", "infra_stop", "infra_terminate"])?;
    anyhow::ensure!(s.trigger_state("reads") == "off", "a trigger a person took down stays down: {:?}", s.trigger("reads"));

    project.weft(&["deactivate", "--door", "refuse", "--held", "drop", "--running", "cancel"]).await?;
    status::wait_until_status(&disp, &pid, "inactive", STATUS_DEADLINE).await?;
    infra::terminate_and_wait_gone(&project, INFRA_NODE).await?;
    project.finish().await
}

/// A resync over a run waiting on a person keeps it (`--held keep`, the
/// default) and moves it onto the new build: the trigger comes straight
/// back on, the run keeps waiting, and once the form is answered the
/// ORIGINAL run resumes on the new build, reaching the node the edit added.
#[tokio::test]
async fn a_resync_moves_a_run_waiting_on_a_person_onto_the_new_build() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let mut project = Project::prepare("human_form", disp.clone()).await?;
    let pid = project.id();

    let feed = SseFake::start().await?;
    project.substitute_in_main("__E2E_FAKE_URL__", &feed.url())?;
    project.activate().await?;

    let before = run::runs(&disp, &pid).await?;
    feed.wait_for_subscriber(Duration::from_secs(60)).await?;
    feed.push_event("go", &json!({ "value": "the change" }).to_string())?;
    let run_id =
        run::wait_for_triggered_run(&disp, &pid, &before, Duration::from_secs(60)).await?;
    let review = human::wait_for_form_by_node(&disp, &pid, "review").await?;
    run::wait_for_status(&disp, run_id, "waiting_for_input").await?;

    // One more node reads the answer, so the trigger's cut moves and it is
    // behind the build the resync makes.
    let main = project.read_file("src/main.weft")?;
    project.write_file("src/main.weft", &format!("{main}\nalso = Debug\nalso.data = review.decisionApproved\n"))?;
    project.weft(&["resync"]).await?;
    let s = status::wait_until(&disp, &pid, "the trigger back on the new build", STATUS_DEADLINE, |s| {
        s.trigger_state("start") == "on"
    })
    .await?;
    anyhow::ensure!(s.status() == "active", "the resync brings its trigger straight back: {}", s.status());
    let status = run_status(&disp, run_id).await?;
    anyhow::ensure!(status == "waiting_for_input", "the resync must leave the waiting run waiting; got '{status}'");

    human::answer_form(&disp, &review, &json!({ "decision": "approve" })).await?;
    let settled = SettledRun::observe(&disp, run_id).await?;
    settled.completed()?.assert_input("out", "data", &json!(true))?;
    settled.assert_input("also", "data", &json!(true))?;

    project.finish().await
}

/// One binary answers a project's routes. With `front` on, a change to
/// the code of a node of the project gives it a new build, and turning
/// `back` on there is refused, naming `front` and the way through; `weft
/// resync --all` moves `front` to the new build (its answers say the new
/// code ran), and `back` then comes on. A version whose setup fails leaves
/// both on, and one without `back` takes it down. `weft rm --journal` takes the
/// project away, history and all, waiting in short looks for every run.
#[tokio::test]
async fn a_trigger_on_a_new_build_waits_for_a_resync_of_the_others() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let project = Project::prepare("one_binary", disp.clone()).await?;
    let base = project.unique_live_path()?;
    let heard = |route: &'static str, text: &'static str| {
        let (disp, url) = (disp.clone(), format!("{base}/{route}"));
        async move {
            let (status, _, body) =
                weft_e2e::live::http_json(&disp, reqwest::Method::POST, &url, &[], &json!({ "text": text })).await?;
            anyhow::ensure!(status == 200, "{route} answered {status}: {}", String::from_utf8_lossy(&body));
            Ok::<_, anyhow::Error>(serde_json::from_slice::<serde_json::Value>(&body)?)
        }
    };

    project.weft(&["activate", "--trigger", "front"]).await?;
    assert_eq!(heard("front", "hi").await?, json!({ "heard": "hi" }));

    let code = project.dir().join("nodes/echo/mod.rs");
    let before = std::fs::read_to_string(&code)?;
    let after = before.replace("let said = text;", "let said = format!(\"again: {text}\");");
    anyhow::ensure!(after != before, "the fixture's marked line moved: {}", code.display());
    std::fs::write(&code, after)?;

    let refused = project.weft_refused(&["activate", "--trigger", "back"]).await?;
    anyhow::ensure!(
        refused.contains("one binary answers a project's routes") && refused.contains("'front'") && refused.contains("`weft resync --all`"),
        "the refusal names the trigger on the old build and the way through:\n{refused}"
    );
    assert_eq!(heard("front", "hi").await?, json!({ "heard": "hi" }), "the refusal moved nothing");

    project.weft(&["resync", "--all"]).await?;
    assert_eq!(heard("front", "hi").await?, json!({ "heard": "again: hi" }), "front runs the new code");
    project.weft(&["activate", "--trigger", "back"]).await?;
    assert_eq!(heard("back", "yo").await?, json!({ "heard": "again: yo" }));

    // A new version whose setup fails takes nothing down.
    let main = project.dir().join("src/main.weft");
    let works = std::fs::read_to_string(&main)?;
    let broken = format!("{works}\nready = ExecPython -> (ok: Boolean) {{\n  code: \"raise ValueError('no such table')\"\n}}\nfront._should_flow = ready.ok\n");
    project.write_file("src/main.weft", &broken)?;
    let refused = project.weft_refused(&["resync", "--all"]).await?;
    anyhow::ensure!(refused.contains("nothing was taken down") && refused.contains("`weft resync --setup after`"), "{refused}");
    assert_eq!(heard("front", "hi").await?, json!({ "heard": "again: hi" }), "the version that was on still answers");
    assert_eq!(heard("back", "yo").await?, json!({ "heard": "again: yo" }));

    // A route the program no longer has goes down with the resync, for good.
    let (without_back, _) = works.split_once("\nback = Route").context("the fixture's `back` moved")?;
    project.write_file("src/main.weft", without_back)?;
    let said = summary_of(&project.weft(&["resync", "--all", "--json"]).await?);
    anyhow::ensure!(said.contains("took down for good") && said.contains("'back'"), "{said}");
    let (gone, _, _) =
        weft_e2e::live::http_json(&disp, reqwest::Method::POST, &format!("{base}/back"), &[], &json!({ "text": "yo" })).await?;
    assert_eq!(gone, 404, "nothing answers a removed route");
    assert_eq!(heard("front", "hi").await?, json!({ "heard": "again: hi" }));

    let id = project.id().to_string();
    project.weft(&["rm", &id, "--journal", "--yes"]).await?;
    project.finish().await
}
