//! Programs with instances: one program running several separate copies
//! of part of itself, each under its own id. A node marked
//! `@per_instance` exists once per instance, every run is in one
//! instance or in none, and each instance reaches its own copies,
//! connections and files through the doors that name it (`--instance`,
//! an instance token, the `Weft-Instance` header on a gated route).
#![cfg(feature = "e2e")]

use crate::common;

use std::time::Duration;

use common::run_id_of;
use reqwest::Method;
use serde_json::{json, Value};
use uuid::Uuid;
use weft_core::primitive::Phase;
use weft_core::program::RunPage;
use weft_e2e::access::{connect_direct, set_account};
use weft_e2e::{ensure, infra, live, poll_until, project::Project, Dispatcher, SettledRun};

/// A copy coming up builds and pulls an image and waits for its
/// readiness probe, the same bound the rig gives any infra node.
const COPY_DEADLINE: Duration = Duration::from_secs(300);
const POLL: Duration = Duration::from_millis(750);

/// The status of `instance`'s copy of `node`, `None` when there is none.
async fn copy_status(disp: &Dispatcher, project: Uuid, node: &str, instance: &str) -> anyhow::Result<Option<String>> {
    Ok(infra::status(disp, &project)
        .await?
        .into_iter()
        .find(|n| n.node == node && n.instance.as_ref().map(|i| i.as_str()) == Some(instance))
        .map(|n| n.status))
}

/// Wait until `instance`'s copy of `node` is `want` (`None`: gone).
async fn wait_copy(disp: &Dispatcher, project: Uuid, node: &str, instance: &str, want: Option<&str>) -> anyhow::Result<()> {
    poll_until(&format!("instance '{instance}''s copy of '{node}' to be {want:?}"), COPY_DEADLINE, POLL, || async {
        let now = copy_status(disp, project, node, instance).await?;
        anyhow::ensure!(now.as_deref() != Some("failed"), "instance '{instance}''s copy of '{node}' failed");
        Ok((now.as_deref() == want).then_some(()))
    })
    .await
}

/// The runs of the project's fired runs in `instance` (its infra
/// setups are runs in the instance too, and are left out).
async fn runs_in(disp: &Dispatcher, project: Uuid, instance: &str) -> anyhow::Result<Vec<Uuid>> {
    let listed: RunPage =
        disp.get_json(&format!("/runs?project_id={project}&instance={instance}&limit=100")).await?;
    Ok(listed
        .runs
        .into_iter()
        .filter(|run| run.phase == Phase::Fire)
        .map(|run| run.run_id)
        .collect())
}

/// One call at the instance door with `token`, whatever it answers.
async fn instance_door(
    disp: &Dispatcher,
    method: Method,
    path: &str,
    token: &str,
    body: Option<&Value>,
) -> anyhow::Result<(reqwest::StatusCode, String)> {
    door(disp, method, &format!("instance/{path}"), token, body).await
}

/// One call at the program connections door with `token`, whatever it
/// answers.
async fn program_door(
    disp: &Dispatcher,
    method: Method,
    path: &str,
    token: &str,
    body: Option<&Value>,
) -> anyhow::Result<(reqwest::StatusCode, String)> {
    door(disp, method, &format!("program/{path}"), token, body).await
}

/// One call at `path` of the install with `token`, whatever it answers.
async fn door(
    disp: &Dispatcher,
    method: Method,
    path: &str,
    token: &str,
    body: Option<&Value>,
) -> anyhow::Result<(reqwest::StatusCode, String)> {
    let mut req = weft_core::net::http_client()
        .build()?
        .request(method, format!("{}/{path}", disp.base()))
        .bearer_auth(token);
    if let Some(body) = body {
        req = req.json(body);
    }
    let resp = req.send().await?;
    Ok((resp.status(), resp.text().await?))
}

/// The token a `weft token mint --json` printed.
fn minted(stdout: &str) -> anyhow::Result<String> {
    let v: Value = serde_json::from_str(stdout.trim())?;
    v["token"].as_str().map(str::to_string).ok_or_else(|| anyhow::anyhow!("no token in {stdout}"))
}

/// A node marked `@per_instance` exists once per instance: a run must say
/// which copy it reads, an instance's copy is started and taken down on
/// its own, and a run in an instance reads that instance's copy. A plain
/// node cannot be marked.
#[tokio::test]
async fn a_per_instance_infra_node_runs_one_copy_per_instance() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let project = Project::prepare("instances", disp.clone()).await?;
    project.add_node_from_fixture("infra_min", "mini_service")?;
    let pid = project.id();

    project.set_main("svc = MiniService\nout = Debug {\n  @per_instance\n}\nout.data = svc.status\n")?;
    let refused = project.weft_refused(&["run"]).await?;
    anyhow::ensure!(refused.contains("is marked `@per_instance`, but only an infra node"), "{refused}");

    project.set_main("svc = MiniService {\n  @per_instance\n}\nout = Debug\nout.data = svc.status\n")?;
    let refused = project.weft_refused(&["run"]).await?;
    anyhow::ensure!(refused.contains("once per instance, so this run needs to know which instance it is for"), "{refused}");
    let refused = project.weft_refused(&["run", "--instance", "ada"]).await?;
    anyhow::ensure!(refused.contains("svc (instance 'ada')") && refused.contains("--instance ada"), "{refused}");

    project.weft(&["infra", "start", "--instance", "ada"]).await?;
    wait_copy(&disp, pid, "svc", "ada", Some("running")).await?;
    anyhow::ensure!(copy_status(&disp, pid, "svc", "bob").await?.is_none(), "bob has no copy");
    let status = project.weft(&["status"]).await?;
    anyhow::ensure!(status.contains("instance infra:") && status.contains("ada"), "{status}");

    let run_id = run_id_of(&project.weft(&["run", "--json", "--instance", "ada"]).await?)?;
    let settled = SettledRun::observe(&disp, run_id).await?;
    settled.completed()?;
    settled.assert_input("out", "data", &json!("ready"))?;
    anyhow::ensure!(runs_in(&disp, pid, "ada").await? == vec![run_id], "the run is ada's");
    anyhow::ensure!(runs_in(&disp, pid, "bob").await?.is_empty());
    let refused = project.weft_refused(&["run", "--instance", "bob"]).await?;
    anyhow::ensure!(refused.contains("svc (instance 'bob')"), "bob's copy is not ada's: {refused}");

    project.weft(&["clean", "--project", &pid.to_string(), "--instance", "ada", "--yes"]).await?;
    anyhow::ensure!(runs_in(&disp, pid, "ada").await?.is_empty(), "clean took ada's runs");

    project.weft(&["infra", "terminate", "--infra", "svc", "--instance", "ada", "--yes"]).await?;
    wait_copy(&disp, pid, "svc", "ada", None).await?;
    project.finish().await
}

/// The doors that name an instance: the `Weft-Instance` header on a route
/// gated by a connection, and an instance token. An instance connects its
/// own account and gives it for an `@instance_filled` connection field
/// through the instance door, a run in it gets exactly that connection
/// and its own files, and the doors refuse what cannot be trusted.
#[tokio::test]
async fn an_instance_picks_its_connection_and_runs_with_it() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let mut project = Project::prepare("instances", disp.clone()).await?;
    let base = project.unique_live_path()?;
    let keys = connect_direct(
        &disp,
        serde_json::to_value(weft_core::access::callers::CallerScheme::ApiKeys.recipe())?,
        "own",
        json!({ "keys": "k-backend" }),
    )
    .await?;
    set_account(&project, "hook", keys.handle()).await?;
    project.activate().await?;

    let hook = format!("{base}/hook");
    let call = |headers: Vec<(&'static str, String)>| {
        let disp = disp.clone();
        let hook = hook.clone();
        async move {
            let mut all: Vec<(&str, &str)> = vec![("x-api-key", "k-backend")];
            all.extend(headers.iter().map(|(k, v)| (*k, v.as_str())));
            let (status, _, body) = live::http_json(&disp, Method::POST, &hook, &all, &json!({ "text": "hi" })).await?;
            anyhow::Ok((status, String::from_utf8_lossy(&body).to_string()))
        }
    };

    let (status, body) = call(vec![]).await?;
    anyhow::ensure!(status == 422 && body.contains("once per instance, so this run needs to know"), "{status}: {body}");
    let (status, body) = call(vec![("Weft-Instance", "ada".into())]).await?;
    anyhow::ensure!(status != 200 && body.contains("instance 'ada' has not filled 'theirs.account'"), "{status}: {body}");

    // Instance ada connects its own key set through the instance door,
    // and gives it as its value for `theirs.account`.
    let token = minted(&project.weft(&["token", "mint", "--instance", "ada", "--expires", "1h", "--json"]).await?)?;
    let (status, fields) = instance_door(&disp, Method::GET, "fields", &token, None).await?;
    anyhow::ensure!(status == 200, "{status}: {fields}");
    let fields: Value = serde_json::from_str(&fields)?;
    anyhow::ensure!(
        fields.as_array().map(|f| f.len()) == Some(1)
            && fields[0]["node"] == json!("theirs")
            && fields[0]["field"] == json!("account")
            && fields[0]["needed"] == json!(true),
        "{fields}"
    );
    let shared = json!({ "spec": fields[0]["spec"], "door": "shared", "values": {} });
    let (status, body) = instance_door(&disp, Method::POST, "connections/direct", &token, Some(&shared)).await?;
    anyhow::ensure!(status == 403 && body.contains("the shared key is the program author's"), "{status}: {body}");
    // The program decides what an instance connects and how: a service it
    // does not ask for is refused at each connect door, and a recipe that
    // reads otherwise than its own (an older copy, one written by hand)
    // only names the service.
    let mut other = fields[0]["spec"].clone();
    other["service"] = json!("not_asked_for");
    for (door, body) in [
        ("doors", json!({ "spec": other })),
        ("connections/direct", json!({ "spec": other, "door": "own", "values": { "keys": "k-ada" } })),
        ("connections/begin", json!({ "spec": other, "door": "own", "redirectUri": "", "permissions": [] })),
    ] {
        let (status, body) = instance_door(&disp, Method::POST, door, &token, Some(&body)).await?;
        anyhow::ensure!(status == 400 && body.contains("asks for no 'not_asked_for' connection"), "{door}: {status}: {body}");
    }
    let mut older = fields[0]["spec"].clone();
    older["test"] = json!({ "url": "http://127.0.0.1:9/nothing-listens-here" });
    let own = json!({ "spec": older, "door": "own", "values": { "keys": "k-ada" } });
    let (status, body) = instance_door(&disp, Method::POST, "connections/direct", &token, Some(&own)).await?;
    anyhow::ensure!(status == 200, "{status}: {body}");
    let grant = serde_json::from_str::<Value>(&body)?["grant"]["id"].as_str().map(str::to_string).expect("a grant id");
    let give = json!({ "set": [{ "node": "theirs", "field": "account", "value": { "id": grant } }] });
    let (status, body) = instance_door(&disp, Method::PUT, "values", &token, Some(&give)).await?;
    anyhow::ensure!(status.is_success(), "{status}: {body}");

    // The header on the gated route: the run is in ada, with its key set
    // and its own files.
    let (status, body) = call(vec![("Weft-Instance", "ada".into())]).await?;
    anyhow::ensure!(status == 200, "{status}: {body}");
    let answer: Value = serde_json::from_str(&body)?;
    anyhow::ensure!(answer["instance"] == json!("ada") && answer["key"]["__weft_access__"]["accessId"] == json!(grant) && answer["files"] == json!(1), "{answer}");
    // The token names it too, and its files are still its own.
    let (status, body) = call(vec![("Weft-Instance-Token", token.clone())]).await?;
    anyhow::ensure!(status == 200, "{status}: {body}");
    let answer: Value = serde_json::from_str(&body)?;
    anyhow::ensure!(answer["instance"] == json!("ada") && answer["files"] == json!(2), "{answer}");
    let (status, body) = call(vec![("Weft-Instance-Token", token.clone()), ("Weft-Instance", "bob".into())]).await?;
    anyhow::ensure!(status == 400 && body.contains("names instance 'bob'"), "{status}: {body}");
    let (status, runs) = instance_door(&disp, Method::GET, "runs", &token, None).await?;
    anyhow::ensure!(status == 200 && serde_json::from_str::<Value>(&runs)?["runs"].as_array().map(Vec::len) == Some(2), "{runs}");

    // The open route and the bare address never take an instance.
    let (status, _, body) =
        live::http_json(&disp, Method::POST, &format!("{base}/open"), &[("Weft-Instance", "ada")], &json!({ "text": "x" })).await?;
    let body = String::from_utf8_lossy(&body);
    anyhow::ensure!(status == 400 && body.contains("honoured only on a route gated by a connection"), "{status}: {body}");
    let (status, bare) = weft_core::net::http_client()
        .build()?
        .post(format!("{}/{base}/open", disp.base()))
        .header("Weft-Instance", "ada")
        .json(&json!({ "text": "x" }))
        .send()
        .await
        .map(|r| (r.status(), r))?;
    let bare = bare.text().await?;
    anyhow::ensure!(status == 400 && bare.contains("a bare fire runs for no instance"), "{status}: {bare}");

    // A token that is not an instance's never passes the instance door.
    let plain = minted(&project.weft(&["token", "mint", "--json"]).await?)?;
    let (status, body) = instance_door(&disp, Method::GET, "fields", &plain, None).await?;
    anyhow::ensure!(status == 403 && body.contains("this door takes an instance token"), "{status}: {body}");

    // Clearing its value puts the refusal back.
    let clear = json!({ "clear": [{ "node": "theirs", "field": "account" }] });
    let (status, body) = instance_door(&disp, Method::PUT, "values", &token, Some(&clear)).await?;
    anyhow::ensure!(status.is_success(), "{status}: {body}");
    let (status, body) = call(vec![("Weft-Instance", "ada".into())]).await?;
    anyhow::ensure!(status != 200 && body.contains("has not filled 'theirs.account'"), "{status}: {body}");

    // The terminal does what an instance's connect page does: it picks
    // ada's stored key set back, connects bob one of its own, and drops
    // a pick, each for that instance alone.
    project.weft(&["connect", "theirs", "--instance", "ada", "--grant", &grant, "--json"]).await?;
    let (status, body) = call(vec![("Weft-Instance", "ada".into())]).await?;
    anyhow::ensure!(status == 200, "ada's pick is back: {status}: {body}");
    project.weft(&["connect", "theirs", "--instance", "bob", "--door", "own", "--set", "keys=k-bob"]).await?;
    let (status, body) = call(vec![("Weft-Instance", "bob".into())]).await?;
    anyhow::ensure!(status == 200 && serde_json::from_str::<Value>(&body)?["instance"] == json!("bob"), "bob runs with its own: {status}: {body}");
    project.weft(&["connect", "theirs", "--instance", "ada", "--disconnect"]).await?;
    let (status, body) = call(vec![("Weft-Instance", "ada".into())]).await?;
    anyhow::ensure!(status != 200 && body.contains("has not filled 'theirs.account'"), "{status}: {body}");
    let (status, _) = call(vec![("Weft-Instance", "bob".into())]).await?;
    anyhow::ensure!(status == 200, "bob's pick is its own: {status}");

    // A connection written as an instance's fallback is the old way: its
    // id means nothing on another install, so the node does not compile,
    // and the resync of the trigger that needs it is refused saying why.
    project.set_node_config("theirs", "account", &format!("@instance_filled({})", keys.handle()))?;
    let refused = project.weft_refused(&["resync"]).await?;
    anyhow::ensure!(refused.contains("falls back to a connection written in the source"), "{refused}");

    // The program's own connection, from its site's server: a
    // connections key lists what the program picks on the install,
    // stores a pasted key set for `hook` and picks it (the author's old
    // one, used by nothing else, is forgotten), and opens no other door.
    // Picking sets `hook` up again from the source, so the source
    // compiles again first.
    project.set_node_config("theirs", "account", "@instance_filled")?;
    project.weft(&["resync"]).await?;
    let site = minted(&project.weft(&["token", "mint", "--connections", "--json"]).await?)?;
    let (status, listed) = program_door(&disp, Method::GET, "connections", &site, None).await?;
    anyhow::ensure!(status == 200, "{status}: {listed}");
    let listed: Value = serde_json::from_str(&listed)?;
    let entry = listed
        .as_array()
        .and_then(|fields| fields.iter().find(|f| f["node"] == json!("hook")))
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("the door lists `hook`: {listed}"))?;
    anyhow::ensure!(
        entry["needed"] == json!(true) && entry["value"]["id"] == json!(keys.id()) && entry["spec"].is_object(),
        "{entry}"
    );
    let paste = json!({ "node": "hook", "field": entry["field"], "spec": entry["spec"], "door": "own", "values": { "keys": "k-site" } });
    let (status, body) = program_door(&disp, Method::POST, "connections/direct", &site, Some(&paste)).await?;
    anyhow::ensure!(status == 200, "{status}: {body}");
    let stored: Value = serde_json::from_str(&body)?;
    let site_keys = weft_e2e::access::Connection::adopt(&disp, &stored["grant"])?;
    anyhow::ensure!(stored["forgotten"] == json!([keys.id()]), "the old key set was forgotten: {stored}");
    keys.forgotten()?;
    let (status, _, body) = live::http_json(
        &disp,
        Method::POST,
        &hook,
        &[("x-api-key", "k-site"), ("Weft-Instance", "bob")],
        &json!({ "text": "hi" }),
    )
    .await?;
    anyhow::ensure!(status == 200, "the route takes the key the site pasted: {status}: {}", String::from_utf8_lossy(&body));
    let (status, _) = call(vec![("Weft-Instance", "bob".into())]).await?;
    anyhow::ensure!(status == 401, "the forgotten key set no longer opens the route: {status}");
    let (status, body) = instance_door(&disp, Method::GET, "fields", &site, None).await?;
    anyhow::ensure!(status == 403, "a connections key opens no other door: {status}: {body}");
    let (status, body) = program_door(&disp, Method::GET, "connections", &token, None).await?;
    anyhow::ensure!(status == 403, "an instance token opens no program door: {status}: {body}");
    // Clearing a connection the program needs leaves `hook` set up on the
    // one it had, so that one is still in use and is not forgotten, and
    // a run through `hook` is refused naming the pick it lacks.
    let field = entry["field"].as_str().unwrap_or_default();
    let (status, body) = program_door(&disp, Method::DELETE, &format!("connections/hook/{field}"), &site, None).await?;
    anyhow::ensure!(status == 409 && body.contains("still set up with the connection they had"), "{status}: {body}");
    let (status, _, body) = live::http_json(
        &disp,
        Method::POST,
        &hook,
        &[("x-api-key", "k-site"), ("Weft-Instance", "bob")],
        &json!({ "text": "hi" }),
    )
    .await?;
    let body = String::from_utf8_lossy(&body);
    anyhow::ensure!(status == 422 && body.contains("has no connection; run `weft connect hook`"), "{status}: {body}");
    site_keys.finish().await?;

    project.finish().await
}

/// A program manages its instances itself, through the instance nodes:
/// it starts an instance's copy, watches it come up, mints the instance a
/// token, and wipes the instance, taking its copy, token and runs.
#[tokio::test]
async fn a_program_manages_its_instances_through_the_instance_nodes() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let mut project = Project::prepare("instances", disp.clone()).await?;
    project.add_node_from_fixture("infra_min", "mini_service")?;
    let pid = project.id();
    project.set_main(
        r#"svc = MiniService {
  @per_instance
}
out = Debug
out.data = svc.status

up = Route -> (body: { instance: String }) { path: "__E2E_PATH__/up", method: "POST", auth: "none" }
start = StartInfra { node: "svc" }
start.instance = up.body.instance
upReply = Reply
upReply.body = start.done

look = Route -> (body: { instance: String }) { path: "__E2E_PATH__/look", method: "POST", auth: "none" }
state = InstanceInfraStatus { node: "svc" }
state.instance = look.body.instance
lookReply = Reply
lookReply.body = state.status

mint = Route -> (body: { instance: String }) { path: "__E2E_PATH__/mint", method: "POST", auth: "none" }
token = MintInstanceToken { expiresInHours: 1 }
token.instance = mint.body.instance
mintReply = Reply
mintReply.body = token.token

wipe = Route -> (body: { instance: String }) { path: "__E2E_PATH__/wipe", method: "POST", auth: "none" }
gone = WipeInstance { infra: ["svc"] }
gone.instance = wipe.body.instance
wipeReply = Reply
wipeReply.body = gone.done
"#,
    )?;
    let base = project.unique_live_path()?;
    project.activate().await?;
    let ask = |route: &'static str| {
        let disp = disp.clone();
        let url = format!("{base}/{route}");
        async move {
            let (status, _, body) = live::http_json(&disp, Method::POST, &url, &[], &json!({ "instance": "ada" })).await?;
            let body = String::from_utf8_lossy(&body).to_string();
            anyhow::ensure!(status == 200, "{route}: {status}: {body}");
            anyhow::Ok(serde_json::from_str::<Value>(&body)?)
        }
    };

    // `StartInfra` answers once the copy runs. Ada's copy is the
    // program's first, so the project's workers move next to it: the run
    // asking is on the worker being replaced, and its setup lands on the
    // new one while it waits, so the wait ends instead of holding the
    // replacement up.
    anyhow::ensure!(ask("up").await? == json!(true));
    anyhow::ensure!(
        copy_status(&disp, pid, "svc", "ada").await?.as_deref() == Some("running"),
        "`done` fired before ada's copy ran"
    );
    // A call pinned to the worker being replaced is told so (503) and
    // asks again, as any caller does.
    let look = format!("{base}/look");
    poll_until("the program to see ada's copy running", COPY_DEADLINE, POLL, || async {
        let (status, _, body) = live::http_json(&disp, Method::POST, &look, &[], &json!({ "instance": "ada" })).await?;
        if status == 503 {
            return Ok(None);
        }
        anyhow::ensure!(status == 200, "look: {status}: {}", String::from_utf8_lossy(&body));
        Ok((serde_json::from_slice::<Value>(&body)? == json!("running")).then_some(()))
    })
    .await?;
    let run_id = run_id_of(&project.weft(&["run", "--json", "--instance", "ada"]).await?)?;
    SettledRun::observe(&disp, run_id).await?.completed()?.assert_input("out", "data", &json!("ready"))?;

    let token = ask("mint").await?.as_str().map(str::to_string).expect("a token");
    let (status, body) = instance_door(&disp, Method::GET, "fields", &token, None).await?;
    anyhow::ensure!(status == 200, "the minted token is ada's: {status}: {body}");

    anyhow::ensure!(ask("wipe").await? == json!(true));
    wait_copy(&disp, pid, "svc", "ada", None).await?;
    let (status, _) = instance_door(&disp, Method::GET, "fields", &token, None).await?;
    anyhow::ensure!(status == 401, "ada's token went with it: {status}");
    poll_until("ada's runs to be cleaned", COPY_DEADLINE, POLL, || async {
        Ok(runs_in(&disp, pid, "ada").await?.is_empty().then_some(()))
    })
    .await?;
    project.finish().await
}

/// A value each instance gives, beyond a connection: an instance's
/// schedule. Its trigger runs on its value (or the written fallback until
/// it has one), a value the node's rules refuse is refused when it is
/// given, and giving a new one while its trigger listens sets the trigger
/// up again on it, with no one re-arming by hand.
#[tokio::test]
async fn an_instances_value_reaches_its_live_trigger() -> anyhow::Result<()> {
    let disp = ensure::up().await?;
    let project = Project::prepare("instances", disp.clone()).await?;
    project.set_main("tick = Cron { cron: @instance_filled(\"0 0 3 * * *\") }\nlog = Debug\nlog.data = tick.scheduledTime\n")?;
    let pid = project.id();

    // No value given yet: the fallback arms ada's trigger.
    project.weft(&["activate", "--trigger", "tick", "--instance", "ada"]).await?;
    let token = minted(&project.weft(&["token", "mint", "--instance", "ada", "--expires", "1h", "--display", "tick", "--json"]).await?)?;
    let fires = || async {
        weft_e2e::display::as_token(&disp, &token, &pid, "tick").await?.expect_text("Fires")
    };
    anyhow::ensure!(fires().await?.starts_with("0 0 3 * * *"), "the fallback: {}", fires().await?);

    // A value the Cron node's own rule refuses is refused as it is given,
    // naming the rule, and nothing changes.
    let bad = json!({ "set": [{ "node": "tick", "field": "cron", "value": "0 7 * * *" }] });
    let (status, body) = instance_door(&disp, Method::PUT, "values", &token, Some(&bad)).await?;
    anyhow::ensure!(status == 422 && body.contains("needs six fields"), "{status}: {body}");
    anyhow::ensure!(fires().await?.starts_with("0 0 3 * * *"), "a refused value changes nothing");

    // A good one re-arms its live trigger on it before the answer.
    let good = json!({ "set": [{ "node": "tick", "field": "cron", "value": "0 0 7 * * *" }] });
    let (status, body) = instance_door(&disp, Method::PUT, "values", &token, Some(&good)).await?;
    anyhow::ensure!(status == 200, "{status}: {body}");
    anyhow::ensure!(serde_json::from_str::<Value>(&body)?["rearmed"] == json!(["tick"]), "{body}");
    anyhow::ensure!(fires().await?.starts_with("0 0 7 * * *"), "its trigger fires on its value now: {}", fires().await?);

    // The field is listed with its value, and bob, which gave none, still
    // gets the fallback.
    let (_, fields) = instance_door(&disp, Method::GET, "fields", &token, None).await?;
    let fields: Value = serde_json::from_str(&fields)?;
    anyhow::ensure!(fields[0]["value"] == json!("0 0 7 * * *") && fields[0]["fallback"] == json!("0 0 3 * * *"), "{fields}");
    project.weft(&["instance-values", "--instance", "bob", "--set", "tick.cron=0 30 9 * * *"]).await?;
    let listed = project.weft(&["instance-values", "--instance", "bob", "--json"]).await?;
    anyhow::ensure!(listed.contains("0 30 9 * * *"), "{listed}");
    project.finish().await
}
