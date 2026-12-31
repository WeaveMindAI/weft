//! Layer-3 test of how a statement the database had no disk left for reads,
//! against a REAL Postgres, raising the code it answers with then.

use weft_task_store::db::{self, Client as _, Pool};

/// Said in words a person can act on, wherever the error is printed, and
/// never as a database that is busy or out of reach, which would be asked
/// again for good.
#[weft_db_macros::test]
async fn a_full_disk_is_said_and_never_asked_again(pool: Pool) {
    let raise = |code: &str| format!("DO $$ BEGIN RAISE EXCEPTION 'could not extend file' USING ERRCODE = '{code}'; END $$");
    let full = anyhow::Error::from(pool.batch_execute(&raise("53100")).await.unwrap_err()).context("write the run");
    assert!(db::database_disk_full(&full));
    assert!(!db::database_did_not_take(&full), "no wait makes room");
    let said = format!("{full:#}");
    assert!(said.contains(db::DISK_FULL) && said.contains("could not extend file"), "{said}");

    let other = anyhow::Error::from(pool.batch_execute(&raise("23505")).await.unwrap_err());
    assert!(!db::database_disk_full(&other));
}
