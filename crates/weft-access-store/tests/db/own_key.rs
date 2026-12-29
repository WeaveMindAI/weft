//! The carry from the key older local installs shared to the install's own
//! (`weft_access_store::own_key`), against a real database: what was
//! sealed under the shared key is sealed again under the install's, once,
//! and a value under neither key stops it with nothing changed.

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use serde_json::json;
use weft_access_store::own_key::{
    code, confirmation, forget_unreadable, key_opens_what_is_stored, nothing_else, seal_under_own_key, told, typed, Forgot, SealedColumn,
    SEALED_COLUMNS, UNDER_OWN_KEY,
};
use weft_access_store::SealingKey;
use weft_task_store::db::{Client as _, Pool};

const TENANT: &str = "local";

fn key(byte: u8) -> SealingKey {
    SealingKey::from_base64(&BASE64.encode([byte; 32])).unwrap()
}

async fn setup(pool: &Pool) {
    weft_task_store::apply_groups(pool, &[&weft_access_store::GROUP]).await.unwrap();
}

/// A connection whose values, and app snapshot when it has one, are the
/// sealed texts given.
async fn grant(pool: &Pool, values_sealed: &str, registration_sealed: Option<&str>) -> uuid::Uuid {
    let id = uuid::Uuid::new_v4();
    pool.execute(
        "INSERT INTO access_grant (id, tenant_id, service, registration_sealed, spec, spec_version, exclusive, values_sealed)
         VALUES ($1, $2, 'slack', $3, '{}', 1, FALSE, $4)",
        &[&id, &TENANT, &registration_sealed, &values_sealed],
    )
    .await
    .unwrap();
    id
}

async fn subscription(pool: &Pool, id: &str, token_sealed: &str) {
    pool.execute(
        "INSERT INTO signal_subscription (id, tenant_id, service, topic, access_id, signal_token, token_sealed)
         VALUES ($1, $2, 'slack', 'message', $3, 'signal-1', $4)",
        &[&id, &TENANT, &uuid::Uuid::new_v4(), &token_sealed],
    )
    .await
    .unwrap();
}

async fn sealed(pool: &Pool, column: &str, table: &str, key: &str, row: &str) -> Option<String> {
    pool.scalar(&format!("SELECT {column} FROM {table} WHERE {key}::text = $1"), &[&row]).await.unwrap()
}

/// Every connection there is.
async fn grant_ids(pool: &Pool) -> Vec<uuid::Uuid> {
    pool.scalars("SELECT id FROM access_grant ORDER BY id", &[]).await.unwrap()
}

/// Which sealed columns the ledger says were carried, and to what.
async fn carried(pool: &Pool) -> Vec<(String, String, i32)> {
    pool.all("SELECT table_name, column_name, version FROM weft_document_version ORDER BY table_name, column_name", &[]).await.unwrap()
}

/// Every value an older install sealed under the shared key opens under
/// the install's own afterwards, to what it held; one already under the
/// install's key is left byte for byte; running it again changes nothing;
/// and once the columns are recorded, the shared key opens nothing new.
#[weft_db_macros::test]
async fn what_the_shared_key_sealed_is_sealed_again_under_the_installs_own(pool: Pool) {
    setup(&pool).await;
    let (own, shared) = (key(7), SealingKey::older_installs_shared());
    let values = json!({ "token": "xoxb-secret", "refresh_token": "r-secret" });
    let app = json!({ "client_id": "abc", "client_secret": "shh" });

    let old = grant(&pool, &shared.seal_json(&values).unwrap(), Some(&shared.seal_json(&app).unwrap())).await;
    let already = own.seal_json(&values).unwrap();
    let kept = grant(&pool, &already, None).await;
    pool.execute(
        "INSERT INTO access_connect (state, tenant_id, service, registration_sealed, spec_json, redirect_uri, pkce_verifier)
         VALUES ('state-1', $1, 'slack', $2, '{}', 'http://x/cb', $3)",
        &[&TENANT, &shared.seal_json(&app).unwrap(), &shared.seal_str("verifier-123")],
    )
    .await
    .unwrap();
    subscription(&pool, "sub-1", &shared.seal_str("echo-token")).await;
    // More rows than one read takes, so the walk goes over several.
    pool.execute(
        "INSERT INTO access_transfer_key (id, tenant_id, secret_sealed)
         SELECT gen_random_uuid(), $1, $2 FROM generate_series(1, 1200)",
        &[&TENANT, &shared.seal_str("transfer-secret")],
    )
    .await
    .unwrap();

    let resealed = seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap();
    assert_eq!(resealed, 2 + 2 + 1 + 1200, "the old grant's two, the connect's two, the subscription, every transfer key");

    let old = old.to_string();
    assert_eq!(own.open_json(&sealed(&pool, "values_sealed", "access_grant", "id", &old).await.unwrap()).unwrap(), values);
    assert_eq!(own.open_json(&sealed(&pool, "registration_sealed", "access_grant", "id", &old).await.unwrap()).unwrap(), app);
    let kept = kept.to_string();
    assert_eq!(sealed(&pool, "values_sealed", "access_grant", "id", &kept).await.unwrap(), already, "left as it was");
    assert_eq!(sealed(&pool, "registration_sealed", "access_grant", "id", &kept).await, None);
    assert_eq!(own.open_json(&sealed(&pool, "registration_sealed", "access_connect", "state", "state-1").await.unwrap()).unwrap(), app);
    assert_eq!(own.open_str(&sealed(&pool, "pkce_verifier", "access_connect", "state", "state-1").await.unwrap()).unwrap(), "verifier-123");
    assert_eq!(own.open_str(&sealed(&pool, "token_sealed", "signal_subscription", "id", "sub-1").await.unwrap()).unwrap(), "echo-token");
    let transfer: Vec<String> = pool.scalars("SELECT secret_sealed FROM access_transfer_key", &[]).await.unwrap();
    assert_eq!(transfer.len(), 1200);
    for secret in &transfer {
        assert_eq!(own.open_str(secret).unwrap(), "transfer-secret");
        assert!(shared.open_str(secret).is_err(), "the shared key opens it no more");
    }
    let recorded = carried(&pool).await;
    assert_eq!(recorded.len(), SEALED_COLUMNS.len(), "{recorded:?}");
    assert!(recorded.iter().all(|(_, _, version)| *version == UNDER_OWN_KEY), "{recorded:?}");

    // Again: nothing is read, nothing is sealed a second time.
    let before = sealed(&pool, "values_sealed", "access_grant", "id", &old).await;
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 0);
    assert_eq!(sealed(&pool, "values_sealed", "access_grant", "id", &old).await, before);

    // The columns are recorded, so the shared key is accepted nowhere: a
    // value under it written now is never carried.
    subscription(&pool, "sub-late", &shared.seal_str("late")).await;
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 0);
    assert!(own.open_str(&sealed(&pool, "token_sealed", "signal_subscription", "id", "sub-late").await.unwrap()).is_err());
}

/// One value that opens under neither key stops the carry: the error
/// names its row and the way on, no other value was touched (the ones the
/// carry had already sealed again are back as they were), and nothing is
/// recorded, so the next start tries again. With that row gone it goes
/// through.
#[weft_db_macros::test]
async fn a_value_under_neither_key_stops_the_carry_and_changes_nothing(pool: Pool) {
    setup(&pool).await;
    let (own, shared, another) = (key(7), SealingKey::older_installs_shared(), key(9));
    let under_shared = shared.seal_json(&json!({ "token": "xoxb-secret" })).unwrap();
    let old = grant(&pool, &under_shared, None).await.to_string();
    subscription(&pool, "sub-lost", &another.seal_str("echo-token")).await;
    subscription(&pool, "sub-junk", "not sealed text").await;

    let refused = format!("{:#}", seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap_err());
    assert!(refused.contains("2 stored secrets open under neither"), "{refused}");
    assert!(refused.contains("nothing was changed"), "{refused}");
    assert!(refused.contains("signal_subscription.token_sealed, row id = sub-lost (sealed under another key)"), "{refused}");
    assert!(refused.contains("signal_subscription.token_sealed, row id = sub-junk (not sealed text"), "{refused}");
    assert!(refused.contains("weft daemon forget-unreadable"), "{refused}");
    assert!(!refused.contains("echo-token") && !refused.contains("xoxb-secret"), "no secret in the refusal: {refused}");

    assert_eq!(sealed(&pool, "values_sealed", "access_grant", "id", &old).await.unwrap(), under_shared, "rolled back");
    assert!(carried(&pool).await.is_empty(), "nothing recorded, so the next start carries again");

    pool.execute("DELETE FROM signal_subscription WHERE id IN ('sub-lost', 'sub-junk')", &[]).await.unwrap();
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 1);
    assert_eq!(
        own.open_json(&sealed(&pool, "values_sealed", "access_grant", "id", &old).await.unwrap()).unwrap(),
        json!({ "token": "xoxb-secret" })
    );
}

/// A column recorded as carried is not walked again while the others are:
/// a list that gains a column carries that one alone.
#[weft_db_macros::test]
async fn only_the_columns_not_yet_recorded_are_carried(pool: Pool) {
    setup(&pool).await;
    let (own, shared) = (key(7), SealingKey::older_installs_shared());
    let grants_only: Vec<SealedColumn> = SEALED_COLUMNS.iter().filter(|c| c.table == "access_grant").copied().collect();
    assert_eq!(seal_under_own_key(&pool, &grants_only, &own).await.unwrap(), 0);
    assert_eq!(carried(&pool).await.len(), 2);

    subscription(&pool, "sub-1", &shared.seal_str("echo-token")).await;
    let late = grant(&pool, &shared.seal_str("late"), None).await.to_string();
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 1, "the subscription, whose column was not recorded");
    assert_eq!(own.open_str(&sealed(&pool, "token_sealed", "signal_subscription", "id", "sub-1").await.unwrap()).unwrap(), "echo-token");
    assert!(own.open_str(&sealed(&pool, "values_sealed", "access_grant", "id", &late).await.unwrap()).is_err());
}

/// A boot under a key that is not the one the database was sealed under
/// is refused, on a converted install (through the boot's carry, which
/// has nothing left to carry) and on one that never needed converting
/// (the check alone, as a cloud install runs it): it names the row, says
/// nothing changed, and nothing did. The right key and an empty database
/// both pass.
#[weft_db_macros::test]
async fn a_key_that_does_not_open_what_is_stored_stops_the_boot(pool: Pool) {
    setup(&pool).await;
    let (own, another) = (key(7), key(9));
    // An empty database has nothing to check, under any key.
    key_opens_what_is_stored(&pool, SEALED_COLUMNS, &another).await.unwrap();
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 0);

    let stored = own.seal_json(&json!({ "token": "xoxb-secret" })).unwrap();
    let id = grant(&pool, &stored, None).await.to_string();
    subscription(&pool, "sub-junk", "not sealed text").await;
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 0, "the key it was sealed under passes");

    for refused in [
        seal_under_own_key(&pool, SEALED_COLUMNS, &another).await.map(|_| ()),
        key_opens_what_is_stored(&pool, SEALED_COLUMNS, &another).await,
    ] {
        let refused = format!("{:#}", refused.expect_err("another key"));
        assert!(refused.contains("does not open what its database holds"), "{refused}");
        assert!(refused.contains("nothing was changed"), "{refused}");
        assert!(refused.contains(&format!("access_grant.values_sealed, row id = {id}")), "{refused}");
        assert!(!refused.contains("sub-junk"), "text that is not sealed says nothing about the key: {refused}");
        assert!(!refused.contains("xoxb-secret"), "{refused}");
    }
    assert_eq!(sealed(&pool, "values_sealed", "access_grant", "id", &id).await.unwrap(), stored);
}

/// The way out when the key is gone: forgetting removes exactly the rows
/// the install's key does not open and leaves what it opens. Nothing goes
/// without the confirmation, nor with words that confirm another count.
/// A connection that goes takes the pick that named it, so its field
/// asks for a connection again, and the start that follows passes the
/// boot's check.
#[weft_db_macros::test]
async fn forgetting_takes_only_what_the_key_does_not_open_and_only_when_confirmed(pool: Pool) {
    setup(&pool).await;
    let (own, lost_key) = (key(7), key(9));
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 0);
    let kept = grant(&pool, &own.seal_json(&json!({ "token": "mine" })).unwrap(), None).await;
    let lost = grant(&pool, &lost_key.seal_json(&json!({ "token": "gone" })).unwrap(), Some(&lost_key.seal_json(&json!({})).unwrap())).await;
    pool.execute("UPDATE access_grant SET label = 'Work', identity = 'me@example.com' WHERE id = $1", &[&lost]).await.unwrap();
    for (id, project) in [(kept, uuid::Uuid::from_u128(1)), (lost, uuid::Uuid::from_u128(2))] {
        pool.execute(
            "INSERT INTO install_pick (tenant_id, project_id, node, field, grant_id) VALUES ($1, $2, 'send', 'account', $3)",
            &[&TENANT, &project, &id],
        )
        .await
        .unwrap();
    }
    subscription(&pool, "sub-kept", &own.seal_str("echo")).await;
    subscription(&pool, "sub-lost", &lost_key.seal_str("echo")).await;
    let mut both = vec![kept, lost];
    both.sort();

    // The boot refuses, and names the command.
    let refused = format!("{:#}", seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap_err());
    assert!(refused.contains("weft daemon forget-unreadable"), "{refused}");

    // Asked: what would go, by name, and nothing went.
    let Forgot::Asked(found) = forget_unreadable(&pool, SEALED_COLUMNS, &own, None, nothing_else).await.unwrap() else { panic!("asked first") };
    assert_eq!(found.unreadable.len(), 2, "the connection once (two of its columns do not open) and the subscription: {found:?}");
    assert_eq!((found.opens, found.sealed), (2, 5), "the kept connection's values and the kept subscription's token");
    let said = told(&found);
    assert!(said.contains("slack \"Work\" (me@example.com)") && said.contains("slack message"), "{said}");
    assert!(said.contains("opens 2 of the 5 sealed values"), "{said}");
    assert!(!said.contains("gone") && !said.contains("mine"), "no secret is told: {said}");
    assert_eq!(grant_ids(&pool).await, both);

    // Neither the count alone nor another count removes anything.
    for wrong in [typed(&found), format!("forget 1 {}", code(&found))] {
        let refused = format!("{:#}", forget_unreadable(&pool, SEALED_COLUMNS, &own, Some(&wrong), nothing_else).await.unwrap_err());
        assert!(refused.contains("nothing was forgotten") && refused.contains(&confirmation(&found)), "{refused}");
        assert_eq!(grant_ids(&pool).await, both);
    }

    // Confirmed: exactly those rows, and what named the connection.
    let done = forget_unreadable(&pool, SEALED_COLUMNS, &own, Some(&confirmation(&found)), nothing_else).await.unwrap();
    assert_eq!(done, Forgot::Done(found));
    assert_eq!(grant_ids(&pool).await, vec![kept]);
    let picks: Vec<uuid::Uuid> = pool.scalars("SELECT grant_id FROM install_pick", &[]).await.unwrap();
    assert_eq!(picks, vec![kept], "the field that used the lost one asks for a connection again");
    let subscriptions: Vec<String> = pool.scalars("SELECT id FROM signal_subscription", &[]).await.unwrap();
    assert_eq!(subscriptions, vec!["sub-kept".to_string()]);

    // The start that follows passes, and there is nothing left to forget.
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 0);
    assert_eq!(forget_unreadable(&pool, SEALED_COLUMNS, &own, Some("forget 0"), nothing_else).await.unwrap(), Forgot::Nothing);
    assert_eq!(forget_unreadable(&pool, SEALED_COLUMNS, &own, None, nothing_else).await.unwrap(), Forgot::Nothing);
}

/// The confirmation is of the rows that were listed: when another row has
/// taken the place of one of them, the count is the same and the words
/// are refused, with nothing removed.
#[weft_db_macros::test]
async fn the_confirmation_of_one_list_does_not_forget_another_of_the_same_size(pool: Pool) {
    setup(&pool).await;
    let (own, lost_key) = (key(7), key(9));
    let lost = |token: &'static str| lost_key.seal_json(&json!({ "token": token })).unwrap();
    grant(&pool, &lost("a"), None).await;
    let replaced = grant(&pool, &lost("b"), None).await;
    let Forgot::Asked(listed) = forget_unreadable(&pool, SEALED_COLUMNS, &own, None, nothing_else).await.unwrap() else { panic!("asked first") };
    assert_eq!(typed(&listed), "forget 2");

    pool.execute("DELETE FROM access_grant WHERE id = $1", &[&replaced]).await.unwrap();
    grant(&pool, &lost("c"), None).await;
    let Forgot::Asked(now) = forget_unreadable(&pool, SEALED_COLUMNS, &own, None, nothing_else).await.unwrap() else { panic!("asked again") };
    assert_eq!(typed(&now), "forget 2", "the same count");

    let before = grant_ids(&pool).await;
    let refused = format!("{:#}", forget_unreadable(&pool, SEALED_COLUMNS, &own, Some(&confirmation(&listed)), nothing_else).await.unwrap_err());
    assert!(refused.contains("does not confirm what is stored now") && refused.contains(&confirmation(&now)), "{refused}");
    assert_eq!(grant_ids(&pool).await, before, "nothing was removed");

    forget_unreadable(&pool, SEALED_COLUMNS, &own, Some(&confirmation(&now)), nothing_else).await.unwrap();
    assert!(grant_ids(&pool).await.is_empty());
}

/// The listing takes no table lock: it answers while another transaction
/// holds a sealed table against every writer, as a running install's
/// writes do row by row, where a listing that locked the table would wait
/// on them without end. The removal does wait, for a bounded time, and
/// then ends with nothing changed, saying what to do. A table held whole
/// (a boot's carry) ends the listing the same bounded way.
#[weft_db_macros::test]
async fn the_listing_goes_on_while_a_table_is_held_and_the_removal_gives_up(pool: Pool) {
    setup(&pool).await;
    let (own, lost_key) = (key(7), key(9));
    let lost = grant(&pool, &lost_key.seal_json(&json!({ "token": "gone" })).unwrap(), None).await;
    let soon = std::time::Duration::from_secs(3);
    let bounded = std::time::Duration::from_secs(20);

    let mut holder = pool.get().await.unwrap();
    let held = holder.transaction().await.unwrap();
    held.batch_execute("LOCK TABLE access_grant IN SHARE ROW EXCLUSIVE MODE").await.unwrap();

    let listing = tokio::time::timeout(soon, forget_unreadable(&pool, SEALED_COLUMNS, &own, None, nothing_else));
    let Forgot::Asked(found) = listing.await.expect("the listing waited on the held table").unwrap() else { panic!("asked") };
    assert_eq!(found.rows_of("access_grant"), vec![lost.to_string()]);

    let confirmed = confirmation(&found);
    let removal = tokio::time::timeout(bounded, forget_unreadable(&pool, SEALED_COLUMNS, &own, Some(&confirmed), nothing_else));
    let gave_up = format!("{:#}", removal.await.expect("the removal waited without end").unwrap_err());
    assert!(gave_up.contains("nothing was forgotten") && gave_up.contains("Stop the install's runtime"), "{gave_up}");
    assert_eq!(grant_ids(&pool).await, vec![lost]);

    // Held whole, no read gets through: the listing says so and ends.
    held.batch_execute("LOCK TABLE access_grant IN ACCESS EXCLUSIVE MODE").await.unwrap();
    let listing = tokio::time::timeout(bounded, forget_unreadable(&pool, SEALED_COLUMNS, &own, None, nothing_else));
    let ended = format!("{:#}", listing.await.expect("the listing waited without end").unwrap_err());
    assert!(ended.contains("run this again once that has ended"), "{ended}");
}

/// On an install the boot has not carried yet, a value still under the
/// key older installs shared is not unreadable: forgetting leaves it for
/// the boot, which seals it again.
#[weft_db_macros::test]
async fn forgetting_leaves_what_the_boot_will_still_carry(pool: Pool) {
    setup(&pool).await;
    let (own, shared, lost_key) = (key(7), SealingKey::older_installs_shared(), key(9));
    let carried_later = grant(&pool, &shared.seal_json(&json!({ "token": "old" })).unwrap(), None).await;
    grant(&pool, &lost_key.seal_json(&json!({ "token": "gone" })).unwrap(), None).await;

    let Forgot::Asked(found) = forget_unreadable(&pool, SEALED_COLUMNS, &own, None, nothing_else).await.unwrap() else { panic!("asked first") };
    assert_eq!((found.unreadable.len(), found.opens), (1, 1), "what the boot will carry counts as opening");
    forget_unreadable(&pool, SEALED_COLUMNS, &own, Some(&confirmation(&found)), nothing_else).await.unwrap();
    assert_eq!(seal_under_own_key(&pool, SEALED_COLUMNS, &own).await.unwrap(), 1, "the boot carries the one that was left");
    let left: Vec<uuid::Uuid> = pool.scalars("SELECT id FROM access_grant", &[]).await.unwrap();
    assert_eq!(left, vec![carried_later]);
}
