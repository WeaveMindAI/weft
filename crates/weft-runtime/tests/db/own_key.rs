//! A local install's boot seals what an older weft kept under the shared
//! key again under the install's own, over every sealed column of the
//! whole schema (`weft_runtime::schema::sealed_columns`).

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use weft_access_store::SealingKey;
use weft_task_store::db::{Client as _, Pool};

/// Every listed column is one the schema really has (the carry's SQL runs
/// against each, key column included), a run's secret under the shared
/// key is sealed again, and every column is recorded, so the next boot
/// reads the record and nothing else.
#[weft_db_macros::test]
async fn a_boot_carries_every_sealed_column_of_the_schema(pool: Pool) {
    weft_runtime::schema::apply(&pool).await.unwrap();
    let own = SealingKey::from_base64(&BASE64.encode([7u8; 32])).unwrap();
    let shared = SealingKey::older_installs_shared();
    let secret = uuid::Uuid::new_v4();
    pool.execute(
        "INSERT INTO run_secret (secret_id, project_id, run_id, sealed) VALUES ($1, $2, $3, $4)",
        &[&secret, &uuid::Uuid::new_v4(), &uuid::Uuid::new_v4(), &shared.seal_json(&serde_json::json!("Bearer abc")).unwrap()],
    )
    .await
    .unwrap();

    weft_runtime::schema::seal_under_own_key(&pool, &own).await.unwrap();

    let sealed: String = pool.scalar("SELECT sealed FROM run_secret WHERE secret_id = $1", &[&secret]).await.unwrap();
    assert_eq!(own.open_json(&sealed).unwrap(), serde_json::json!("Bearer abc"));
    let columns = weft_runtime::schema::sealed_columns();
    let recorded: Vec<(String, String)> = pool
        .all(
            "SELECT table_name, column_name FROM weft_document_version WHERE version = $1",
            &[&weft_access_store::own_key::UNDER_OWN_KEY],
        )
        .await
        .unwrap();
    for c in &columns {
        assert!(recorded.contains(&(c.table.to_string(), c.column.to_string())), "{}.{} is not recorded", c.table, c.column);
    }

    // A second boot: still sealed once, under the install's key.
    weft_runtime::schema::seal_under_own_key(&pool, &own).await.unwrap();
    let again: String = pool.scalar("SELECT sealed FROM run_secret WHERE secret_id = $1", &[&secret]).await.unwrap();
    assert_eq!(again, sealed);
}

/// Forgetting a row puts right, in the same step, what the schema's other
/// tables keep about it: a connection an infra node published is told as
/// its own kind, by node and project, and the baked output that named it
/// is no longer saved (so a run runs the node, where the saved value
/// would fail with "access not found"); a signal whose subscription goes
/// is marked for its registration again, so it subscribes afresh and does
/// not sit silent until its old renewal time.
#[weft_db_macros::test]
async fn forgetting_puts_right_what_other_tables_keep_about_a_row(pool: Pool) {
    use weft_access_store::own_key::{confirmation, told, Forgot};
    weft_runtime::schema::apply(&pool).await.unwrap();
    let key = |byte: u8| SealingKey::from_base64(&BASE64.encode([byte; 32])).unwrap();
    let (own, lost_key) = (key(7), key(9));
    weft_runtime::schema::seal_under_own_key(&pool, &own).await.unwrap();

    let project = uuid::Uuid::new_v4();
    pool.execute(
        "INSERT INTO project (id, name, tenant_id, status, project_json, updated_at, has_infra, project_json_version, resync_version, running_build_inputs_version) \
         VALUES ($1, 'shop', 'local', 'inactive', '{}', 0, TRUE, $2, 1, 1)",
        &[&project, &weft_core::ProjectDefinition::STORED.version()],
    )
    .await
    .unwrap();
    // A person's connection the key opens, and one a node published that
    // it does not.
    let (mine, published) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
    pool.execute(
        "INSERT INTO access_grant (id, tenant_id, service, spec, spec_version, exclusive, values_sealed) VALUES ($1, 'local', 'slack', '{}', 1, FALSE, $2)",
        &[&mine, &own.seal_json(&serde_json::json!({ "token": "mine" })).unwrap()],
    )
    .await
    .unwrap();
    pool.execute(
        "INSERT INTO access_grant (id, tenant_id, service, spec, spec_version, exclusive, values_sealed, project_id, published_by_node) \
         VALUES ($1, 'local', 'postgres', '{}', 1, FALSE, $2, $3, 'db')",
        &[&published, &lost_key.seal_json(&serde_json::json!({ "password": "gone" })).unwrap(), &project],
    )
    .await
    .unwrap();
    let baked = serde_json::json!({
        "access": { "__weft_access__": { "accessId": published.to_string(), "service": "postgres" } },
        "address": "db:5432",
    });
    pool.execute(
        "INSERT INTO infra_node (project_id, node_id, copy_id, status, health_rules_json_version, baked_json) VALUES ($1, 'db', 'c1', 'running', 1, $2)",
        &[&project, &baked.to_string()],
    )
    .await
    .unwrap();
    // Two signals acting as the person's connection, which stays: one
    // whose subscription the key does not open, one whose it does.
    for (token, sealing) in [("lost-sub", &lost_key), ("kept-sub", &own)] {
        pool.execute(
            "INSERT INTO signal (token, tenant_id, project_id, node_id, is_resume, spec_json, created_at, activation_trigger, \
             spec_json_version, program_json_version, access_id) VALUES ($1, 'local', $2, $1, FALSE, '{}', 0, $1, $3, 1, $4)",
            &[&token, &project, &weft_core::primitive::SignalSpec::STORED.version(), &mine.to_string()],
        )
        .await
        .unwrap();
        pool.execute(
            "INSERT INTO signal_subscription (id, tenant_id, service, topic, access_id, signal_token, token_sealed) \
             VALUES ($1, 'local', 'slack', 'message', $2, $1, $3)",
            &[&token, &mine, &sealing.seal_str("echo")],
        )
        .await
        .unwrap();
    }

    let Forgot::Asked(found) = weft_runtime::schema::forget_unreadable_on(&pool, &own, None).await.unwrap() else { panic!("asked first") };
    let said = told(&found);
    assert!(said.contains("1 x connection an infra node published") && said.contains("weft infra rebake <node>"), "{said}");
    assert!(said.contains("node db in project shop"), "{said}");
    assert!(!said.contains("saved connection ("), "the one a person made opens: {said}");

    let done = weft_runtime::schema::forget_unreadable_on(&pool, &own, Some(&confirmation(&found))).await.unwrap();
    assert_eq!(done, Forgot::Done(found));
    let connections: Vec<uuid::Uuid> = pool.scalars("SELECT id FROM access_grant", &[]).await.unwrap();
    assert_eq!(connections, vec![mine]);
    let saved: String = pool.scalar("SELECT baked_json FROM infra_node WHERE project_id = $1", &[&project]).await.unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&saved).unwrap(),
        serde_json::json!({ "address": "db:5432" }),
        "the output that named the forgotten connection is no longer saved; the other is"
    );
    let stale: Vec<String> = pool.scalars("SELECT token FROM signal WHERE access_stale ORDER BY token", &[]).await.unwrap();
    assert_eq!(stale, vec!["lost-sub".to_string()], "registered again, so it subscribes afresh");

    // The start that follows passes.
    weft_runtime::schema::seal_under_own_key(&pool, &own).await.unwrap();
}
