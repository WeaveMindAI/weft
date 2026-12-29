//! The channel infra lifecycle commands are announced on, and the one
//! notice on it that no command row sends: a request that the supervisor
//! look at a project's infra.
//!
//! The commands' own notices come from the `infra_command_notify` trigger
//! in the dispatcher's `infra_lifecycle_command::GROUP`, once when a
//! command is issued and once when it completes; a health take-down or
//! bring-back that completes also asks for a look at its project from
//! there. Otherwise a look is asked for by whoever learns that a
//! project's infra may have changed how it stands (a machine running it,
//! through the broker; a person, through the dispatcher), on its own
//! connection. Readers parse every payload with
//! `weft_broker_client::lifecycle_command::InfraCommandSignal`.

use weft_task_wire::infra_command::{look_payload, INFRA_COMMAND_CHANNEL};

/// Ask the supervisor to look at `project`'s infra: announce it, which
/// wakes a supervisor that scales to zero. Inside a transaction, the
/// notice goes out as it commits.
pub async fn ask_for_look(db: &impl crate::db::Client, project: uuid::Uuid) -> crate::db::Result<()> {
    db.execute("SELECT pg_notify($1, $2)", &[&INFRA_COMMAND_CHANNEL, &look_payload(project)]).await?;
    Ok(())
}
