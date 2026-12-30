//! Worker-facing task and infra surfaces.
//!
//! The task shape mirrors the free functions in `weft_task_store::tasks`;
//! `InfraReader` reads the dispatcher-written `infra_node` table. Two
//! implementations of `TaskStoreClient`:
//!   - `weft_task_store::PostgresTaskStoreClient`: direct DB. Used by the
//!     dispatcher and by the broker (after its scope check).
//!   - `BrokerTaskStoreClient` (in `weft-broker-client`): HTTP through the
//!     broker. Used by workers and listeners.
//! `InfraReader` is the exception: its only implementation is the
//! broker client, because the worker names a run and the broker
//! decides whose copy that run may reach. The broker reads the row
//! through `weft_task_store::PostgresInfraReader::reach` after that check.
//!
//! The engine takes `TaskStoreClient` and `InfraReader`; the listener
//! takes only `TaskStoreClient`.

use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use uuid::Uuid;

use crate::tasks::{DedupOutcome, NewTask, TaskOutcome};

#[async_trait]
pub trait TaskStoreClient: Send + Sync {
    async fn enqueue_dedup(&self, spec: NewTask) -> Result<DedupOutcome>;

    /// Wait for the task to finish, or for `timeout` to pass, and hand
    /// back its outcome either way. Ends the moment the task does (see
    /// `weft_task_store::terminal`), never on a polling tick.
    async fn wait_for_terminal(&self, task_id: Uuid, timeout: Duration) -> Result<TaskOutcome>;
}

/// Read surface for `infra_node`, the table the dispatcher writes as it
/// provisions infrastructure.
#[async_trait]
pub trait InfraReader: Send + Sync {
    /// Where the endpoint `infra` names answers, for the run
    /// `run_id`. `None` when the copy does not answer now (it is not
    /// running or flaky, [`InfraNodeStatus::answers`](weft_core::infra::InfraNodeStatus::answers)) or declares no
    /// endpoint by that name. Backs `ctx.endpoint(name)` and
    /// `ctx.endpoint_of(&handle)` in node code. The project is the
    /// broker's to resolve from the run, and a handle naming an instance
    /// other than the run's is refused there, so a run can never reach
    /// another project's or another instance's copy. `run_instance` is
    /// the run's instance as the worker read it from the run's journal:
    /// the broker reads it again off the run's row and goes by that; the
    /// worker keys what it keeps by it (`weft_engine`'s `held`).
    async fn endpoint_address(
        &self,
        run_id: weft_core::RunId,
        run_instance: Option<&weft_core::instance::InstanceId>,
        infra: &weft_core::infra::InfraHandle,
    ) -> Result<Option<weft_core::infra::EndpointAddress>>;

    /// Whether `url` is an address weft runs for the run `run_id`: an
    /// endpoint of infra its program declares, shared or its own
    /// instance's, or a link weft signed to a stored file. `None` when it
    /// is none of them. Asked only about an address the run's calls were
    /// refused (`weft_core::outside::OwnAddresses`).
    async fn own_address(&self, run_id: weft_core::RunId, url: &str) -> Result<Option<crate::infra::OwnAddress>>;

    /// What the copy of the infra node at `place` (spelled) saved for its
    /// baked outputs (`weft_core::infra::bake`), port to value, for the
    /// run `run_id` that runs it: the shared copy (`copy` `None`) or
    /// the run's own instance's. Empty when it saved nothing. The broker
    /// checks the copy against the run, like an endpoint's.
    async fn baked_outputs(
        &self,
        run_id: weft_core::RunId,
        run_instance: Option<&weft_core::instance::InstanceId>,
        place: &str,
        copy: Option<&weft_core::instance::InstanceId>,
    ) -> Result<std::collections::BTreeMap<String, serde_json::Value>>;
}
