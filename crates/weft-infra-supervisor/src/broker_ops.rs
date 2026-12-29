//! The supervisor's view of the broker. A consumer-side trait, so
//! adding a new broker endpoint that the dispatcher needs but the
//! supervisor doesn't doesn't pollute this surface.
//!
//! Production: `BrokerSupervisorClient` from `weft-broker-client`
//! implements this via HTTP.
//! Tests: `FakeBroker` implements it
//! against in-memory state.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;

use weft_broker_client::client::BrokerSupervisorClient;
use weft_broker_client::protocol::{
    SupervisorClaim, SupervisorHealthStateResponse, SupervisorInfraNode, SupervisorProject,
    SupervisorSetHealthStateRequest, SupervisorSetHealthStateResponse, SupervisorSetStatusRequest,
    SupervisorSetStatusResponse, SupervisorSyncOwnershipRequest, SupervisorSyncOwnershipResponse,
};
use weft_broker_client::WriteOutcome;

#[async_trait]
pub trait BrokerSupervisorOps: Send + Sync {
    /// Sync this supervisor's project ownership: renew its existing
    /// exclusive `infra_owner` leases, claim a batch more unowned
    /// projects' infra, and return the full owned set plus the projects
    /// this tick took on. The work loops act ONLY on the owned projects,
    /// so two supervisors never reconcile the same project.
    /// The request's `held_projects` (every project the host holds a
    /// copy of) are claimed and renewed too, so the gone-copy sweep can
    /// judge them under their lease; it also reports what this process
    /// settled and could not get through, and gives the leases back when
    /// a pass ends (see
    /// `SupervisorSyncOwnershipRequest`). The broker books the next pass
    /// of a supervisor that scales to zero as it answers.
    async fn sync_ownership(&self, req: &SupervisorSyncOwnershipRequest) -> Result<SupervisorSyncOwnershipResponse>;
    /// Pure read of the projects this supervisor owns (no claim/renew).
    /// The work loops iterate this; ownership breadth changes only via
    /// `sync_ownership` (the ownership tick).
    async fn owned_projects(&self, replica: &str) -> Result<Vec<SupervisorProject>>;
    /// Which of `copies` (all of `project`) are gone for good, as their
    /// copy ids, or `None` when this supervisor does not hold the
    /// project's lease and so may not judge them (see
    /// `SupervisorGoneCopiesRequest`).
    async fn gone_copies(
        &self,
        replica: &str,
        project: uuid::Uuid,
        copies: &[weft_core::infra::NodeRef],
    ) -> Result<Option<Vec<String>>>;
    async fn infra_nodes(&self, project_id: uuid::Uuid) -> Result<Vec<SupervisorInfraNode>>;
    /// Where each health rule of the project's copies stands, and how the
    /// commands they queued ended.
    async fn health_state(&self, project_id: uuid::Uuid) -> Result<SupervisorHealthStateResponse>;
    /// Replace where the project's health rules stand, under its lease.
    async fn set_health_state(&self, req: &SupervisorSetHealthStateRequest) -> Result<WriteOutcome<SupervisorSetHealthStateResponse>>;
    /// The oldest waiting command of a project this supervisor owns that no
    /// older waiting command reaches a copy of, other than the ones it runs
    /// already (`busy_commands`), holding up to `wait` for one to be issued
    /// when none is waiting; or the busy commands a person asked to cancel
    /// (none of `cancelling`, whose cancel it heard already).
    async fn claim_command(
        &self,
        claimer: &str,
        busy_commands: &[i64],
        cancelling: &[i64],
        wait: std::time::Duration,
    ) -> Result<SupervisorClaim>;
    /// Record one typed infra_event. The kind + payload pair comes
    /// from the `InfraEvent` enum so writers can't typo the kind or
    /// drift the payload shape; see protocol.rs.
    async fn event_record(
        &self,
        project_id: uuid::Uuid,
        node_id: Option<&str>,
        instance: Option<&weft_core::instance::InstanceId>,
        event: weft_broker_client::protocol::InfraEvent,
    ) -> Result<i64>;
    /// Set the `infra_node.status` row, as the command `command_id`
    /// moves it along. The broker refuses the UPDATE when the caller no
    /// longer owns the
    /// project (its `infra_owner` lease moved), answering
    /// `WriteOutcome::Displaced`.
    /// `unit = Some` sets that unit's status (and recomputes the node
    /// rollup); `None` sets the node + all units (a lifecycle-driven
    /// uniform transition).
    async fn set_status(
        &self,
        replica: &str,
        command_id: i64,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        unit: Option<&str>,
        status: weft_broker_client::protocol::InfraNodeStatus,
        failure_stage: Option<weft_broker_client::protocol::FailureStage>,
        failure_message: Option<&str>,
    ) -> Result<WriteOutcome<SupervisorSetStatusResponse>>;
    /// The health loop's write of one unit: its latched status, the
    /// window it is in, and a restart the row does not hold yet
    /// (`UnitRuntime`; `restart` `None` leaves the row's), fenced on
    /// ownership, on no command reaching the copy, and on the unit being
    /// in the roster.
    #[allow(clippy::too_many_arguments)]
    async fn set_unit_health(
        &self,
        replica: &str,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        unit: &str,
        status: weft_broker_client::protocol::InfraNodeStatus,
        not_ready_since_unix: Option<i64>,
        ready_since_unix: Option<i64>,
        restart: Option<&weft_core::infra::LastRestart>,
    ) -> Result<WriteOutcome<SupervisorSetStatusResponse>>;
    /// Record what the command `command_id` (an apply, a stop, a
    /// terminate) waits on for this copy, for `weft status`.
    async fn set_waiting(
        &self,
        replica: &str,
        command_id: i64,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        waiting: &str,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorSetWaitingResponse>>;
    /// Cascade-delete the node, gated on the caller still OWNING the
    /// project (via `replica` = the supervisor's claim id). `Displaced`
    /// means ownership moved mid-Terminate; the supervisor aborts and
    /// leaves the command for the new owner.
    async fn remove_node(
        &self,
        replica: &str,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        command_id: i64,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorRemoveNodeResponse>>;
    /// `cancelled = true` records outcome `cancelled` (a user-honored
    /// cancel), never a failure; `error` then carries the halt point.
    async fn command_complete(
        &self,
        replica: &str,
        command_id: i64,
        error: Option<&str>,
        cancelled: bool,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorCommandCompleteResponse>>;
    /// The project's uncompleted supervisor commands (apply / stop /
    /// terminate), each as the copies it acts on. The health loop stands
    /// down for those copies so it never races a user action.
    async fn infra_commands_in_flight(
        &self,
        project_id: uuid::Uuid,
    ) -> Result<Vec<weft_broker_client::protocol::InFlightCommand>>;
    /// Pre-apply commitment. Writes the infra_node row at Provisioning
    /// status with the locked-in (copy_id, keep_disks) pair.
    /// Subsequent apply failure leaves a visible row the user can
    /// Terminate; apply success flips Provisioning -> Running via
    /// set_applied.
    async fn set_provisioning(
        &self,
        replica: &str,
        command_id: i64,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        copy_id: &str,
        keep_disks: Vec<String>,
        health_rules: Option<Vec<weft_core::infra::health::HealthRule>>,
        units: BTreeMap<String, weft_broker_client::protocol::UnitRuntime>,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorSetProvisioningResponse>>;

    /// Post-apply state write. Gated on the caller still OWNING the
    /// project (via `replica`): a displaced supervisor can't resurrect
    /// a `remove_node`d row or stamp over the new owner's apply.
    async fn set_applied(
        &self,
        replica: &str,
        command_id: i64,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        copy_id: &str,
        applied_spec_hash: &str,
        addresses: weft_broker_client::protocol::AppliedEndpoints,
        keep_disks: Vec<String>,
        health_rules: Option<Vec<weft_core::infra::health::HealthRule>>,
        notes: Vec<String>,
        units: BTreeMap<String, weft_broker_client::protocol::UnitRuntime>,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorSetAppliedResponse>>;
    async fn project_image_tags(
        &self,
        project_id: uuid::Uuid,
        node_id: &str,
    ) -> Result<HashMap<String, String>>;
    /// Enqueue a dispatcher-targeted lifecycle command. The typed
    /// `LifecycleSpec` only constructs `Deactivate(...)` /
    /// `Reactivate`, so the supervisor cannot accidentally enqueue
    /// a supervisor-owned verb. Used by the health rules' actions.
    async fn enqueue_lifecycle(
        &self,
        project_id: uuid::Uuid,
        spec: weft_broker_client::protocol::LifecycleSpec,
    ) -> Result<i64>;
}

#[async_trait]
impl BrokerSupervisorOps for BrokerSupervisorClient {
    async fn sync_ownership(&self, req: &SupervisorSyncOwnershipRequest) -> Result<SupervisorSyncOwnershipResponse> {
        BrokerSupervisorClient::sync_ownership(self, req).await
    }
    async fn owned_projects(&self, replica: &str) -> Result<Vec<SupervisorProject>> {
        BrokerSupervisorClient::owned_projects(self, replica).await
    }
    async fn gone_copies(
        &self,
        replica: &str,
        project: uuid::Uuid,
        copies: &[weft_core::infra::NodeRef],
    ) -> Result<Option<Vec<String>>> {
        BrokerSupervisorClient::gone_copies(self, replica, project, copies).await
    }
    async fn infra_nodes(&self, project_id: uuid::Uuid) -> Result<Vec<SupervisorInfraNode>> {
        BrokerSupervisorClient::infra_nodes(self, project_id).await
    }
    async fn health_state(&self, project_id: uuid::Uuid) -> Result<SupervisorHealthStateResponse> {
        BrokerSupervisorClient::health_state(self, project_id).await
    }
    async fn set_health_state(&self, req: &SupervisorSetHealthStateRequest) -> Result<WriteOutcome<SupervisorSetHealthStateResponse>> {
        BrokerSupervisorClient::set_health_state(self, req).await
    }
    async fn claim_command(
        &self,
        claimer: &str,
        busy_commands: &[i64],
        cancelling: &[i64],
        wait: std::time::Duration,
    ) -> Result<SupervisorClaim> {
        BrokerSupervisorClient::claim_command(self, claimer, busy_commands, cancelling, wait).await
    }
    async fn event_record(
        &self,
        project_id: uuid::Uuid,
        node_id: Option<&str>,
        instance: Option<&weft_core::instance::InstanceId>,
        event: weft_broker_client::protocol::InfraEvent,
    ) -> Result<i64> {
        BrokerSupervisorClient::event_record(self, project_id, node_id, instance, event).await
    }
    async fn set_status(
        &self,
        replica: &str,
        command_id: i64,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        unit: Option<&str>,
        status: weft_broker_client::protocol::InfraNodeStatus,
        failure_stage: Option<weft_broker_client::protocol::FailureStage>,
        failure_message: Option<&str>,
    ) -> Result<WriteOutcome<SupervisorSetStatusResponse>> {
        BrokerSupervisorClient::set_status(
            self,
            &SupervisorSetStatusRequest {
                replica: replica.to_string(),
                command_id: Some(command_id),
                project_id,
                node_id: node_id.to_string(),
                instance: instance.cloned(),
                unit: unit.map(str::to_string),
                status,
                failure_stage,
                failure_message: failure_message.map(str::to_string),
                not_ready_since_unix: None,
                ready_since_unix: None,
                restart: None,
            },
        )
        .await
    }
    async fn set_unit_health(
        &self,
        replica: &str,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        unit: &str,
        status: weft_broker_client::protocol::InfraNodeStatus,
        not_ready_since_unix: Option<i64>,
        ready_since_unix: Option<i64>,
        restart: Option<&weft_core::infra::LastRestart>,
    ) -> Result<WriteOutcome<SupervisorSetStatusResponse>> {
        BrokerSupervisorClient::set_status(
            self,
            &SupervisorSetStatusRequest {
                replica: replica.to_string(),
                command_id: None,
                project_id,
                node_id: node_id.to_string(),
                instance: instance.cloned(),
                unit: Some(unit.to_string()),
                status,
                failure_stage: None,
                failure_message: None,
                not_ready_since_unix,
                ready_since_unix,
                restart: restart.cloned(),
            },
        )
        .await
    }
    async fn set_waiting(
        &self,
        replica: &str,
        command_id: i64,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        waiting: &str,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorSetWaitingResponse>> {
        BrokerSupervisorClient::set_waiting(self, replica, command_id, project_id, node_id, instance, waiting).await
    }
    async fn remove_node(
        &self,
        replica: &str,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        command_id: i64,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorRemoveNodeResponse>> {
        BrokerSupervisorClient::remove_node(self, replica, project_id, node_id, instance, command_id).await
    }
    async fn command_complete(
        &self,
        replica: &str,
        command_id: i64,
        error: Option<&str>,
        cancelled: bool,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorCommandCompleteResponse>> {
        BrokerSupervisorClient::command_complete(self, replica, command_id, error, cancelled)
            .await
    }

    async fn infra_commands_in_flight(
        &self,
        project_id: uuid::Uuid,
    ) -> Result<Vec<weft_broker_client::protocol::InFlightCommand>> {
        BrokerSupervisorClient::infra_commands_in_flight(self, project_id).await
    }
    async fn set_provisioning(
        &self,
        replica: &str,
        command_id: i64,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        copy_id: &str,
        keep_disks: Vec<String>,
        health_rules: Option<Vec<weft_core::infra::health::HealthRule>>,
        units: BTreeMap<String, weft_broker_client::protocol::UnitRuntime>,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorSetProvisioningResponse>> {
        BrokerSupervisorClient::set_provisioning(
            self,
            replica,
            command_id,
            project_id,
            node_id,
            instance,
            copy_id,
            keep_disks,
            health_rules,
            units,
        )
        .await
    }
    async fn set_applied(
        &self,
        replica: &str,
        command_id: i64,
        project_id: uuid::Uuid,
        node_id: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        copy_id: &str,
        applied_spec_hash: &str,
        addresses: weft_broker_client::protocol::AppliedEndpoints,
        keep_disks: Vec<String>,
        health_rules: Option<Vec<weft_core::infra::health::HealthRule>>,
        notes: Vec<String>,
        units: BTreeMap<String, weft_broker_client::protocol::UnitRuntime>,
    ) -> Result<weft_broker_client::WriteOutcome<weft_broker_client::protocol::SupervisorSetAppliedResponse>> {
        BrokerSupervisorClient::set_applied(
            self,
            replica,
            command_id,
            project_id,
            node_id,
            instance,
            copy_id,
            applied_spec_hash,
            addresses,
            keep_disks,
            health_rules,
            notes,
            units,
        )
        .await
    }
    async fn project_image_tags(
        &self,
        project_id: uuid::Uuid,
        node_id: &str,
    ) -> Result<HashMap<String, String>> {
        BrokerSupervisorClient::project_image_tags(self, project_id, node_id).await
    }
    async fn enqueue_lifecycle(
        &self,
        project_id: uuid::Uuid,
        spec: weft_broker_client::protocol::LifecycleSpec,
    ) -> Result<i64> {
        BrokerSupervisorClient::enqueue_lifecycle(self, project_id, spec).await
    }
}

/// Convenience for binaries: take a real `BrokerSupervisorClient` and
/// hand back a trait object.
pub fn production(client: Arc<BrokerSupervisorClient>) -> Arc<dyn BrokerSupervisorOps> {
    client
}

// ---------- fake ----------

mod fake;

pub use fake::{BrokerCall, FakeBroker};
