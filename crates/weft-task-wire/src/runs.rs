//! How a cancel reaches the worker that drives a run, and how an
//! announcement names a run. The rule for "a worker is driving this run
//! right now" and the other run channels are `weft_task_store::runs`.

/// The channel a cancel of a running run is announced on, with its run
/// ([`run_payload`]), in the same transaction that sets the run's
/// `cancel_requested`: the broker pushes it down the lines of the project's
/// workers, and the one driving the run fires its flag. A worker that may
/// have missed one (its line came back, it just claimed a run) reads
/// `cancel_requested` of the runs it drives.
// SYNC: CANCEL_CHANNEL <-> weft_broker_client::line::LINE_CHANNELS, crates/weft-broker/src/line.rs (audience)
pub const CANCEL_CHANNEL: &str = "weft_cancel";

/// How an announcement names a run: `<project id> <run id>`.
// SYNC: run_payload <-> parked_fire_notify in crates/weft-task-store/src/parked_fires.rs (GROUP)
pub fn run_payload(project_id: uuid::Uuid, run_id: weft_core::RunId) -> String {
    format!("{project_id} {run_id}")
}

/// The project and run a [`run_payload`] names.
pub fn parse_run_payload(payload: &str) -> Option<(uuid::Uuid, weft_core::RunId)> {
    let (project, run) = payload.split_once(' ')?;
    Some((project.parse().ok()?, run.parse().ok()?))
}

#[cfg(test)]
mod tests {
    /// A run named in an announcement reads back as the project and run.
    #[test]
    fn a_run_payload_reads_back() {
        let (project, run) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2));
        assert_eq!(super::parse_run_payload(&super::run_payload(project, run)), Some((project, run)));
        assert_eq!(super::parse_run_payload("not a run"), None);
        assert_eq!(super::parse_run_payload(&project.to_string()), None, "a project alone names no run");
    }
}
