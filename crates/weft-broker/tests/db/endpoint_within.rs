//! An endpoint inside another infra node's endpoint, read through at
//! every lookup (`PostgresInfraReader::reach`): its row keeps the other
//! node's handle and the path, and a lookup reads where that node answers
//! now, so a node made again on another port moves it along.

use weft_task_store::db::{Client as _, Pool};
use weft_task_store::{PostgresInfraReader, Reached};

const PROJECT: uuid::Uuid = uuid::Uuid::from_u128(1);

async fn schema(pool: &Pool) {
    weft_task_store::db::testing::with_groups(pool, weft_dispatcher::app::DISPATCHER_GROUPS).await;
}

/// The copy of `node` is `status`, its endpoints `endpoints` (name to
/// what `endpoints_json` keeps).
async fn row(pool: &Pool, node: &str, status: &str, endpoints: serde_json::Value) {
    pool.execute(
        "INSERT INTO infra_node (project_id, node_id, copy_id, status, endpoints_json, health_rules_json_version) \
         VALUES ($1, $2, $2, $3, $4, 1) \
         ON CONFLICT (project_id, node_id, instance_id) DO UPDATE SET status = EXCLUDED.status, endpoints_json = EXCLUDED.endpoints_json",
        &[&PROJECT, &node, &status, &endpoints.to_string()],
    )
    .await
    .expect("infra_node row");
}

fn within(place: &str) -> serde_json::Value {
    let handle = weft_core::infra::InfraHandle::new(place, "api", None);
    serde_json::json!({ "api": { "within": handle, "path": "/apps/claude" } })
}

/// A lookup reads where the endpoint the agent lives inside answers at
/// that moment, the other node's new port included; a flaky node still
/// answers, on either side; one inside a node that is stopped says so,
/// naming it and how to start it; one inside a node that declares no
/// such endpoint says that instead; one the caller may not reach is
/// refused with the caller's words; an endpoint inside one that is
/// itself inside another is refused.
#[weft_db_macros::test]
async fn an_endpoint_inside_another_is_read_through_at_every_lookup(pool: Pool) {
    schema(&pool).await;
    let reader = PostgresInfraReader::new(pool.clone());
    row(&pool, "box", "running", serde_json::json!({ "api": "http://127.0.0.1:5000" })).await;
    row(&pool, "agent", "running", within("box")).await;
    let reach = || reader.reach(PROJECT, "agent", None, "api", |_| Ok(()));
    assert_eq!(reach().await.unwrap(), Some(Reached::At { url: "http://127.0.0.1:5000/apps/claude".into(), public_path: None }));

    row(&pool, "box", "running", serde_json::json!({ "api": "http://127.0.0.1:6001/" })).await;
    assert_eq!(
        reach().await.unwrap(),
        Some(Reached::At { url: "http://127.0.0.1:6001/apps/claude".into(), public_path: None }),
        "the other node's new address, never one kept"
    );

    row(&pool, "box", "flaky", serde_json::json!({ "api": "http://127.0.0.1:6001" })).await;
    row(&pool, "agent", "flaky", within("box")).await;
    assert_eq!(
        reach().await.unwrap(),
        Some(Reached::At { url: "http://127.0.0.1:6001/apps/claude".into(), public_path: None }),
        "a failed health check is never read as a node that is down"
    );

    row(&pool, "box", "running", serde_json::json!({ "web": "http://127.0.0.1:6001" })).await;
    assert_eq!(
        reach().await.unwrap(),
        Some(Reached::Unreachable("this endpoint runs inside endpoint 'api' of 'box', which that node does not declare".into()))
    );

    row(&pool, "box", "stopped", serde_json::json!({ "api": "http://127.0.0.1:6001" })).await;
    assert_eq!(
        reach().await.unwrap(),
        Some(Reached::Unreachable("the infra node 'box' this endpoint runs inside is not running: start it with `weft infra start`".into()))
    );

    let refused = reader.reach(PROJECT, "agent", None, "api", |inner| Err(format!("{inner} is not yours"))).await.unwrap();
    assert_eq!(refused, Some(Reached::Unreachable("endpoint 'api' of 'box' is not yours".into())));

    row(&pool, "box", "running", within("deeper")).await;
    let Some(Reached::Unreachable(why)) = reach().await.unwrap() else { panic!("a chain is refused") };
    assert!(why.contains("followed one step only"), "{why}");

    assert_eq!(reader.reach(PROJECT, "agent", None, "other", |_| Ok(())).await.unwrap(), None);
}

/// The addresses a run may be asking about: every endpoint of the
/// project's shared copies and of the run's own instance's, never another
/// instance's, and none of a copy that does not answer.
#[weft_db_macros::test]
async fn a_runs_own_addresses_are_the_shared_copies_and_its_instances(pool: Pool) {
    schema(&pool).await;
    let reader = PostgresInfraReader::new(pool.clone());
    row(&pool, "shared", "running", serde_json::json!({ "api": "http://127.0.0.1:5000", "in": within("shared")["api"] })).await;
    row(&pool, "down", "stopped", serde_json::json!({ "api": "http://127.0.0.1:5001" })).await;
    for (instance, port) in [("ada", 5002), ("bob", 5003)] {
        pool.execute(
            "INSERT INTO infra_node (project_id, node_id, instance_id, copy_id, status, endpoints_json, health_rules_json_version) \
             VALUES ($1, 'mine', $2, $3, 'running', $4, 1)",
            &[&PROJECT, &instance, &format!("mine-{instance}"), &format!("{{\"api\":\"http://127.0.0.1:{port}\"}}")],
        )
        .await
        .expect("an instance's copy");
    }
    let addresses = |instance: Option<&'static str>| {
        let reader = &reader;
        async move {
            let instance = instance.map(|id| weft_core::instance::InstanceId::new(id).unwrap());
            let mut found: Vec<(String, bool)> =
                reader.addresses(PROJECT, instance.as_ref()).await.unwrap().into_iter().map(|copy| (copy.url, copy.of_an_instance)).collect();
            found.sort();
            found
        }
    };
    let shared = ("http://127.0.0.1:5000".to_string(), false);
    assert_eq!(addresses(None).await, std::slice::from_ref(&shared));
    assert_eq!(addresses(Some("ada")).await, [shared, ("http://127.0.0.1:5002".to_string(), true)]);
}

/// Post one of the supervisor's writes on the copy of `box`, and expect it
/// taken.
async fn supervisor_writes(router: &axum::Router, call: weft_broker_client::line::BrokerCall, body: serde_json::Value) {
    let request = axum::http::Request::post(call.path)
        .header("authorization", format!("Bearer {}", crate::old_shapes::CORE_TOKEN))
        .header(weft_process::identity::ROLE_HEADER, "supervisor")
        .header("x-weft-replica", "sup-1")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let (status, said) = crate::old_shapes::answer(router, request).await;
    assert_eq!(status, axum::http::StatusCode::OK, "{}: {said}", call.path);
}

/// An apply that starts on a copy keeps where it last answered, for a wait
/// or a last call named meanwhile, and hands it to nobody until it is up;
/// the apply's end puts the new address in its place. One that finishes a
/// terminate starts with none.
#[weft_db_macros::test]
async fn a_copy_started_again_keeps_where_it_last_answered(pool: Pool) {
    use weft_broker_client::protocol::{SUPERVISOR_SET_APPLIED, SUPERVISOR_SET_PROVISIONING};
    schema(&pool).await;
    let store = std::sync::Arc::new(weft_platform_traits::object_store::fake::FakeObjectStore::new());
    let router = weft_broker::router(crate::old_shapes::broker_state_on(pool.clone(), store).await);
    pool.execute(
        "INSERT INTO project (id, name, tenant_id, status, project_json, updated_at, project_json_version, resync_version, running_build_inputs_version) \
         VALUES ($1, 'p', 'local', 'registered', '{}', 0, $2, 1, 1)",
        &[&PROJECT, &weft_core::ProjectDefinition::STORED.version()],
    )
    .await
    .unwrap();
    pool.execute(
        "INSERT INTO infra_owner (project_id, supervisor_replica, tenant_id, leased_until_unix) \
         VALUES ($1, 'sup-1', 'local', EXTRACT(EPOCH FROM NOW())::BIGINT + 3600)",
        &[&PROJECT],
    )
    .await
    .unwrap();
    let command: i64 = pool
        .scalar(
            "INSERT INTO infra_lifecycle_command (tenant_id, project_id, node_id, verb, issued_by_replica, issued_at_unix) \
             VALUES ('local', $1, 'box', 'apply', 'dispatcher', 0) RETURNING id",
            &[&PROJECT],
        )
        .await
        .unwrap();
    let provisioning = serde_json::json!({
        "replica": "sup-1", "command_id": command, "project_id": PROJECT, "node_id": "box", "instance": null,
        "copy_id": "box", "keep_disks": [], "units": {}, "health_rules": null
    });
    let mut applied = provisioning.clone();
    for (key, value) in serde_json::json!({
        "applied_spec_hash": "h", "endpoints": { "api": "http://127.0.0.1:6000" }, "public_paths": {}, "doors": {}, "notes": []
    })
    .as_object()
    .unwrap()
    {
        applied[key] = value.clone();
    }
    let reader = PostgresInfraReader::new(pool.clone());
    let kept = || async {
        let every = PostgresInfraReader::addresses_in(&pool, PROJECT, None).await.unwrap();
        let handed_out = reader.addresses(PROJECT, None).await.unwrap();
        assert_eq!(reader.endpoint(PROJECT, "box", None, "api").await.unwrap().is_some(), !handed_out.is_empty());
        (every.into_iter().map(|copy| copy.url).collect::<Vec<_>>(), handed_out.len())
    };
    let old = "http://127.0.0.1:5000".to_string();
    for (status, stays) in [("running", vec![old.clone()]), ("stopped", vec![old.clone()]), ("failed", vec![old]), ("terminating", vec![])] {
        row(&pool, "box", status, serde_json::json!({ "api": "http://127.0.0.1:5000" })).await;
        // Sent twice, as a call whose answer was lost is.
        for _ in 0..2 {
            supervisor_writes(&router, SUPERVISOR_SET_PROVISIONING, provisioning.clone()).await;
            assert_eq!(kept().await, (stays.clone(), 0), "an apply on a {status} copy");
        }
        supervisor_writes(&router, SUPERVISOR_SET_APPLIED, applied.clone()).await;
        assert_eq!(kept().await, (vec!["http://127.0.0.1:6000".to_string()], 1), "applied over a {status} copy");
    }
}
