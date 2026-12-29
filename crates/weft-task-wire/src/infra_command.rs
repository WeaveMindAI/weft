//! The channel infra lifecycle commands are announced on, and the payload
//! that asks the supervisor for a look (`weft_task_store::infra_command`
//! sends it).

/// The channel an `infra_lifecycle_command` row notifies on (see the
/// module docs), and where a look is asked for (`look:<project_id>`),
/// which wakes a supervisor that scales to zero to look at it.
// SYNC: 'weft_infra_command' <-> the `infra_command_notify` and
//       `infra_command_cancel_notify` functions in
//       crates/weft-dispatcher/src/infra_lifecycle_command.rs (GROUP)
pub const INFRA_COMMAND_CHANNEL: &str = "weft_infra_command";

/// The [`INFRA_COMMAND_CHANNEL`] payload asking for a look at `project`.
// SYNC: the 'look:' prefix <-> weft_broker_client::lifecycle_command::InfraCommandSignal::parse,
//       the `infra_command_notify` function in crates/weft-dispatcher/src/infra_lifecycle_command.rs (GROUP)
pub fn look_payload(project: uuid::Uuid) -> String {
    format!("look:{project}")
}
