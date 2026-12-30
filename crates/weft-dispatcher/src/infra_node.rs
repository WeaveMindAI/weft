//! Per-project infra registry, backed by Postgres `infra_node` rows.
//!
//! One row per `(project_id, node_id, instance_id)` tracking the
//! desired-vs-applied state of one COPY of an infra node: the program's
//! shared copy (`instance_id` NULL), or one instance's copy of a node marked
//! `@per_instance`. `node_id` is
//! the node's PLACE spelled the way a person writes it (`db`, or
//! `one.db` inside the file the site `one` includes). A file included
//! twice holds two placements, one row each, and the spelling is what
//! tells them apart; it is also what every reader prints and every
//! verb takes, so nothing translates on the way in or out. The
//! compiled id behind a place is never stored here. The supervisor
//! writes status transitions as it executes a claimed
//! `infra_lifecycle_command`, and writes runtime events (Flaky /
//! Recovered) and may flip status as part of that run.
//!
//! Workers read `endpoints_json` through the broker's
//! `/v1/infra/endpoint_url` endpoint, which answers from
//! `weft_task_store::PostgresInfraReader` (NOT from this module).

use anyhow::Result;
use serde_json::Value;
use std::collections::BTreeMap;
use weft_task_store::db::{self, Client, Pool};

// `InfraNodeStatus` and `FailureStage` are the wire contract for the
// `status` and `failure_stage` columns of `infra_node`. They live in
// `weft-broker-client::protocol` so the supervisor + dispatcher share
// one source of truth. Re-export here so this module stays the
// canonical home for infra_node glue.
pub use weft_broker_client::protocol::{FailureStage, InfraNodeStatus, UnitRuntime};

/// One row in `infra_node`.
#[derive(Debug, Clone)]
pub struct InfraNodeRow {
    pub project_id: uuid::Uuid,
    /// The node's placement, spelled (see the module doc).
    pub node_id: String,
    /// Whose copy: `None` for the shared one, else the instance's.
    pub instance: Option<weft_core::instance::InstanceId>,
    /// Stable per-copy id the host names the copy's units by. Empty
    /// string when status is `Failed` and the apply never produced one.
    pub copy_id: String,
    pub status: InfraNodeStatus,
    pub failure_stage: Option<FailureStage>,
    pub failure_message: Option<String>,
    /// Hash of the resolved manifest set this row was last applied
    /// against. Set by the apply task on success; used by the next
    /// apply attempt to decide skip-vs-roll.
    pub applied_spec_hash: Option<String>,
    pub applied_at_unix: Option<i64>,
    /// Endpoint name → where the project's workers and weft's own roles
    /// reach it (a URL, or `tcp://host:port`), or the endpoint of another
    /// node it lives inside, which [`reach`] follows. `BTreeMap`: callers
    /// resolve endpoints by name, and a deterministic order keeps any
    /// "first" semantics stable. Where the copy last answered, while it
    /// does not: read it by the status (`InfraNodeStatus::answers`).
    pub endpoints: BTreeMap<String, weft_core::infra::EndpointRecord>,
    /// Endpoint name → the path a `Public` endpoint answers at on the
    /// front door (`/infra/<project>/<copy_id>/<declared path>`), for
    /// that kind of endpoint only. A path, not a URL: the front door's
    /// address is the install's, joined on read.
    pub public_paths: BTreeMap<String, String>,
    /// Endpoint name → `host:port` a `SameNetwork` endpoint answers at
    /// on the install's network, as its host gave it at apply.
    pub doors: BTreeMap<String, String>,
    /// Disks (volume names) to KEEP on terminate. Carried from
    /// `InfraSpec.keep_on_terminate` at apply time so the supervisor can
    /// honor it at terminate time (terminate has no access to the spec;
    /// the worker that applied the spec is long gone). Stored in the
    /// `keep_disks_json` column.
    pub keep_disks: Vec<String>,
    /// Per-unit runtime (status + resolved health windows +
    /// stop_behavior), keyed by unit name. The `status` column above
    /// is a rollup over these. Stamped at apply from the spec's units;
    /// the authoritative unit roster the supervisor operates on.
    pub units: BTreeMap<String, UnitRuntime>,
    /// What the host runs differently from what was asked (a GPU kind
    /// it cannot choose), one plain sentence each; empty when it runs the
    /// copy as asked. Stamped at apply, in the `notes_json` column.
    pub notes: Vec<String>,
    /// While the copy changes (an apply, a stop or a terminate under
    /// way): what the change waits on, in the supervisor's or the host's
    /// words ("its machine's agent does not answer yet: ...", "its host
    /// is taking it down"). The broker clears it whenever the row's
    /// status changes, so it is always about the change the row's own
    /// status is in.
    pub waiting: Option<String>,
    /// When the apply under way began; cleared when it leaves
    /// provisioning.
    pub provisioning_since_unix: Option<i64>,
    /// The hash of its place's infra in the build its last apply came
    /// from (`weft_core::builds::BuiltProgram::infra_places`): a copy whose
    /// place hashes otherwise in the source now is behind it. `None` for a
    /// copy no apply of a build that named them has landed on.
    pub source_hash: Option<String>,
}

impl InfraNodeRow {
    /// Where the copy answers now, for a status line: its first endpoint
    /// by name (node code asks for one by name, `ctx.endpoint`), and none
    /// while it does not answer.
    pub fn shown_address(&self) -> Option<String> {
        let first = self.endpoints.values().next().filter(|_| self.status.answers())?;
        Some(first.summary())
    }

    /// The latest restart of any of its units' containers since weft last
    /// started that unit (`UnitRuntime::last_restart`), for the status
    /// answer.
    pub fn last_restart(&self) -> Option<weft_core::infra::LastRestart> {
        self.units.values().filter_map(|u| u.last_restart.as_ref()).max_by_key(|r| r.at_unix).cloned()
    }
}

/// Each unit an older weft kept inside its copy's row, in
/// `infra_node.units_json`, copied into a row of `infra_unit`. An entry
/// with no `stop_behavior` is a status-only stub an older broker could
/// leave, never a real unit, and is left out.
// SYNC: the unit's columns <-> weft_broker_client::protocol::UnitRuntime, units_of_copy_sql, infra_unit (the table below), crates/weft-broker/src/lifecycle_writes.rs (write_units)
const UNITS_MOVE: weft_task_store::DataStep = weft_task_store::DataStep {
    table: "infra_node",
    until: weft_task_store::Until::Dropped("units_json"),
    work: weft_task_store::StepWork::Sql("INSERT INTO infra_unit (project_id, node_id, instance_id, unit, status, stop_behavior, \
              flaky_after_seconds, recovery_after_seconds, not_ready_since_unix, ready_since_unix, image_refs) \
          SELECT n.project_id, n.node_id, n.instance_id, u.key, u.value->>'status', \
              u.value->'stop_behavior'->>'kind', (u.value->>'flaky_after_seconds')::bigint, \
              (u.value->>'recovery_after_seconds')::bigint, (u.value->>'not_ready_since_unix')::bigint, \
              (u.value->>'ready_since_unix')::bigint, \
              ARRAY(SELECT jsonb_array_elements_text(COALESCE(u.value->'image_refs', '[]'::jsonb))) \
          FROM infra_node n CROSS JOIN LATERAL jsonb_each(n.units_json) AS u \
          WHERE u.value ? 'stop_behavior' \
          ON CONFLICT DO NOTHING"),
};

pub static GROUP: weft_task_store::SchemaGroup = weft_task_store::SchemaGroup {
    name: "infra_node",
    tables: &["infra_node", "infra_unit"],
    ddl: &[
        r#"CREATE TABLE IF NOT EXISTS infra_node (
            -- The key the boot walks `health_rules_json`'s rows by when it
            -- carries them to a newer shape: the natural key holds a
            -- nullable `instance_id`, so it cannot be the primary key.
            id                  BIGSERIAL PRIMARY KEY,
            project_id          UUID NOT NULL,
            node_id             TEXT NOT NULL,
            copy_id             TEXT NOT NULL DEFAULT '',
            status              TEXT NOT NULL,
            failure_stage       TEXT,
            failure_message     TEXT,
            applied_spec_hash   TEXT,
            applied_at_unix     BIGINT,
            -- Endpoint name to where it answers. This column and the
            -- other `_json` ones below are each kept as JSON text
            -- (`db::JsonText`): the names in them are the ones the
            -- node's spec wrote.
            endpoints_json      TEXT NOT NULL DEFAULT '{}',
            -- Endpoint name to its front-door path, for Public
            -- endpoints only. Stamped at apply.
            public_paths_json   TEXT NOT NULL DEFAULT '{}',
            -- Disk names to keep on terminate. JSON array; empty means
            -- "delete every disk the copy owns".
            keep_disks_json  TEXT NOT NULL DEFAULT '[]',
            -- Whose copy: NULL for the program's shared one, else the
            -- instance whose copy of a `@per_instance` node this is.
            instance_id         TEXT,
            -- Endpoint name to the `host:port` a SameNetwork endpoint
            -- answers at on the install's network. Stamped at apply.
            doors_json          TEXT NOT NULL DEFAULT '{}',
            -- What the host runs differently from what was asked (a
            -- GPU kind it cannot choose), one sentence each. JSON
            -- array. Stamped at apply.
            notes_json          TEXT NOT NULL DEFAULT '[]',
            -- While an apply is under way: what it waits on, in the
            -- host's words, and when it began. Cleared when it lands.
            waiting_on          TEXT,
            provisioning_since_unix BIGINT,
            -- The node's baked outputs (`weft_core::infra::bake`), port
            -- to value: what its infra setup sent out on them, or the
            -- infra pushed since. A run that reads only these does not
            -- run the node.
            baked_json          TEXT NOT NULL DEFAULT '{}',
            -- The hash of its place's infra in the build its last apply
            -- came from (`BuiltProgram::infra_places`), copied from the
            -- apply command as it lands: what tells whether it is behind
            -- the source.
            source_hash         TEXT,
            -- The health rules its node wrote (`InfraSpec::health_rules`,
            -- a JSON array), which the supervisor's health loop runs on
            -- the copy. NULL: the node wrote none, so it runs the
            -- built-in ones. Stamped at apply.
            health_rules_json   TEXT,
            -- The version `health_rules_json` was written at
            -- (`weft_core::infra::health::STORED_RULES`).
            health_rules_json_version INTEGER NOT NULL
        )"#,
        r#"CREATE UNIQUE INDEX IF NOT EXISTS idx_infra_node_copy
             ON infra_node(project_id, node_id, instance_id) NULLS NOT DISTINCT"#,
        r#"CREATE INDEX IF NOT EXISTS idx_infra_node_project   ON infra_node(project_id)"#,
        // One row per unit of a copy, as it runs: the copy's roster, which
        // its apply stamps whole (a unit at 0 replicas or a Service-only
        // unit shows no workload, so the supervisor cannot learn the roster
        // from what it observes), and each unit's status, which the
        // copy's `status` is the rollup of. The units of a copy go with it
        // (`infra_node_units_on_delete`).
        // SYNC: infra_unit's columns <-> weft_broker_client::protocol::UnitRuntime, units_of_copy_sql, UNITS_MOVE, crates/weft-broker/src/lifecycle_writes.rs (write_units)
        r#"CREATE TABLE IF NOT EXISTS infra_unit (
            project_id UUID NOT NULL,
            node_id TEXT NOT NULL,
            -- Whose copy: NULL for the shared one (`infra_node.instance_id`).
            instance_id TEXT,
            unit TEXT NOT NULL,
            -- `InfraNodeStatus::as_str`.
            status TEXT NOT NULL,
            -- `StopBehavior`'s kind, resolved at apply from `Unit.on_stop`.
            stop_behavior TEXT NOT NULL,
            -- The health windows, resolved at apply: the unit's own or the
            -- supervisor's default.
            flaky_after_seconds BIGINT NOT NULL,
            recovery_after_seconds BIGINT NOT NULL,
            -- Since when (unix seconds) a running unit has been seen not
            -- ready, and a flaky one ready again.
            not_ready_since_unix BIGINT,
            ready_since_unix BIGINT,
            -- The image refs its containers run after the apply that
            -- stamped it, which image reclamation keeps.
            image_refs TEXT[] NOT NULL DEFAULT '{}',
            -- The latest time one of its containers stopped on its own
            -- and its host brought it back, since weft last started the
            -- unit (`UnitRuntime::last_restart`): when it stopped (unix
            -- seconds), why (`RestartCause::as_str`), and the exit code
            -- when it exited. All NULL when none was seen.
            last_restart_at_unix BIGINT,
            -- SYNC: last_restart_cause's values <-> weft_core::infra::RestartCause::as_str
            last_restart_cause TEXT CHECK (last_restart_cause IN ('out_of_memory', 'exited', 'unknown')),
            last_restart_exit_code BIGINT,
            CHECK ((last_restart_at_unix IS NULL) = (last_restart_cause IS NULL)),
            CHECK ((last_restart_exit_code IS NOT NULL) = (last_restart_cause IS NOT DISTINCT FROM 'exited'))
        )"#,
        r#"CREATE UNIQUE INDEX IF NOT EXISTS idx_infra_unit_key
             ON infra_unit(project_id, node_id, instance_id, unit) NULLS NOT DISTINCT"#,
        // A copy's units go with it, whichever statement removes it: a
        // foreign key cannot say this, since the shared copy's
        // `instance_id` is NULL.
        r#"CREATE OR REPLACE FUNCTION infra_node_units_delete() RETURNS trigger AS $$
            BEGIN
                DELETE FROM infra_unit u
                 WHERE u.project_id = OLD.project_id AND u.node_id = OLD.node_id
                   AND u.instance_id IS NOT DISTINCT FROM OLD.instance_id;
                RETURN NULL;
            END;
            $$ LANGUAGE plpgsql"#,
        r#"DROP TRIGGER IF EXISTS infra_node_units_on_delete ON infra_node"#,
        r#"CREATE TRIGGER infra_node_units_on_delete
            AFTER DELETE ON infra_node
            FOR EACH ROW
            EXECUTE FUNCTION infra_node_units_delete()"#,
        // Tell every dispatcher a project's copies came, went, changed
        // status or now answer at another address, so its copy of which
        // are up (`crate::held::Held`) is read again; the broker passes it
        // on to the project's workers, which keep the addresses.
        // SYNC: 'weft_infra_status' <-> weft_broker_client::line::INFRA_STATUS_CHANNEL
        r#"CREATE OR REPLACE FUNCTION infra_node_status_notify() RETURNS trigger AS $$
            BEGIN
                IF TG_OP = 'DELETE' THEN
                    PERFORM pg_notify('weft_infra_status', OLD.project_id::text);
                ELSE
                    PERFORM pg_notify('weft_infra_status', NEW.project_id::text);
                END IF;
                RETURN NULL;
            END;
            $$ LANGUAGE plpgsql"#,
        r#"DROP TRIGGER IF EXISTS infra_node_status_on_row ON infra_node"#,
        r#"CREATE TRIGGER infra_node_status_on_row
            AFTER INSERT OR DELETE ON infra_node
            FOR EACH ROW
            EXECUTE FUNCTION infra_node_status_notify()"#,
        r#"DROP TRIGGER IF EXISTS infra_node_status_on_change ON infra_node"#,
        r#"CREATE TRIGGER infra_node_status_on_change
            AFTER UPDATE OF status, endpoints_json, public_paths_json, baked_json ON infra_node
            FOR EACH ROW
            WHEN (NEW.status IS DISTINCT FROM OLD.status
                  OR NEW.endpoints_json IS DISTINCT FROM OLD.endpoints_json
                  OR NEW.public_paths_json IS DISTINCT FROM OLD.public_paths_json
                  OR NEW.baked_json IS DISTINCT FROM OLD.baked_json)
            EXECUTE FUNCTION infra_node_status_notify()"#,
    ],
    seed: &[],
    data_steps: &[UNITS_MOVE],
};

/// The columns every read decodes (`parse_row`), its units among them.
static ROW_COLUMNS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "project_id, node_id, instance_id, copy_id, status, \
         failure_stage, failure_message, applied_spec_hash, \
         applied_at_unix, endpoints_json, public_paths_json, doors_json, keep_disks_json, \
         {} AS units, notes_json, waiting_on, provisioning_since_unix, source_hash",
        weft_broker_client::protocol::units_of_copy_sql("infra_node")
    )
});

/// Read one copy's row. Returns None when the row doesn't exist (no
/// infra was ever applied for this copy).
pub async fn get(
    pool: &Pool,
    project_id: uuid::Uuid,
    node_id: &str,
    instance: Option<&weft_core::instance::InstanceId>,
) -> Result<Option<InfraNodeRow>> {
    let row: Option<db::Row> = pool
        .opt(
            &format!(
                "SELECT {} FROM infra_node \
                 WHERE project_id = $1 AND node_id = $2 AND instance_id IS NOT DISTINCT FROM $3",
                *ROW_COLUMNS
            ),
            &[&project_id, &node_id, &instance.map(|m| m.as_str())],
        )
        .await?;
    match row {
        None => Ok(None),
        Some(r) => Ok(Some(parse_row(r)?)),
    }
}

pub use weft_task_store::infra_copies::{statuses, CopyStatus};

/// List every row for a project. Drives the project status response.
pub async fn list_for_project(
    pool: &Pool,
    project_id: uuid::Uuid,
) -> Result<Vec<InfraNodeRow>> {
    let rows = pool
        .query(
            &format!("SELECT {} FROM infra_node WHERE project_id = $1 ORDER BY node_id, instance_id NULLS FIRST", *ROW_COLUMNS),
            &[&project_id],
        )
        .await?;
    rows.into_iter().map(parse_row).collect()
}

/// Delete one copy's row. Idempotent. Called after a successful
/// terminate.
pub async fn remove(
    pool: &Pool,
    project_id: uuid::Uuid,
    node_id: &str,
    instance: Option<&weft_core::instance::InstanceId>,
) -> Result<bool> {
    let removed = pool
        .execute(
            "DELETE FROM infra_node WHERE project_id = $1 AND node_id = $2 AND instance_id IS NOT DISTINCT FROM $3",
            &[&project_id, &node_id, &instance.map(|m| m.as_str())],
        )
        .await?;
    Ok(removed > 0)
}

/// Drop every row for a project. Called on `weft rm` after the
/// project's terminate has completed.
pub async fn remove_project(db: &impl Client, project_id: uuid::Uuid) -> Result<u64> {
    Ok(db.execute("DELETE FROM infra_node WHERE project_id = $1", &[&project_id]).await?)
}

/// What starts, stops and terminates are under way for a project's copies
/// that the rows do not show yet: an infra setup run still going (it will
/// issue its applies), and every lifecycle command the supervisor has not
/// finished. A row changes only when the supervisor gets to it, so a
/// reader that took the row alone would say `stopped` for a copy whose
/// start was just queued, and `running` for one whose stop was; every
/// reader goes through [`PendingOps::status_of`] instead, so they all
/// give one answer.
#[derive(Debug, Clone, Default)]
pub struct PendingOps {
    ops: Vec<PendingOp>,
}

/// One operation [`PendingOps`] holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingOp {
    pub kind: PendingKind,
    /// The place it acts on, spelled; `None` for every node of `copies`.
    pub node: Option<String>,
    pub copies: weft_core::instance::Copies,
    /// The order the supervisor carries it out in: a command's id. A
    /// setup still running issues its applies after every command that
    /// exists now, so it orders after them all.
    pub order: i64,
    /// The setup run behind a start, when a setup run is what it is (a
    /// stop of the copy cancels it, so its applies never land after the
    /// stop).
    pub setup: Option<weft_core::RunId>,
    /// When it was asked for (unix seconds): a command's
    /// `issued_at_unix`, a setup run's `started_at`. The change it makes
    /// counts its progress from it.
    pub asked_unix: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingKind {
    Start,
    Stop,
    Terminate,
}

impl PendingOps {
    pub fn new(ops: Vec<PendingOp>) -> Self {
        Self { ops }
    }

    /// What the copy of `node` owned by `instance` reads as, given its row's
    /// status (`None` when it has no row). The operation carried out last
    /// decides: a start makes a copy that is not up read `provisioning`,
    /// a stop makes a copy that is not already down read `stopping`, a
    /// terminate makes any copy read `terminating`. `None` means no copy
    /// and nothing starting one.
    pub fn status_of(
        &self,
        node: &str,
        instance: Option<&weft_core::instance::InstanceId>,
        row: Option<InfraNodeStatus>,
    ) -> Option<InfraNodeStatus> {
        let last = self
            .ops
            .iter()
            .filter(|op| op.node.as_deref().is_none_or(|n| n == node) && op.copies.admits(instance))
            .max_by_key(|op| op.order);
        match (last.map(|op| op.kind), row) {
            (None, row) => row,
            (Some(PendingKind::Start), Some(up @ (InfraNodeStatus::Running | InfraNodeStatus::Flaky))) => Some(up),
            (Some(PendingKind::Start), _) => Some(InfraNodeStatus::Provisioning),
            (Some(PendingKind::Stop), Some(down @ (InfraNodeStatus::Stopped | InfraNodeStatus::Terminating))) => Some(down),
            (Some(PendingKind::Stop), Some(_)) => Some(InfraNodeStatus::Stopping),
            (Some(PendingKind::Terminate), Some(_)) => Some(InfraNodeStatus::Terminating),
            (Some(PendingKind::Stop | PendingKind::Terminate), None) => None,
        }
    }

    /// When the change under way for this copy was asked for, `None` when
    /// nothing is under way. A start brings the copy up, a stop or a
    /// terminate takes it down: of the operations going the way the last
    /// one goes, carried out after the copy's last one going the other
    /// way, the earliest. A setup run issues its applies once it runs, so
    /// the run asked first; a stop asked again while the first still runs
    /// counts from the first.
    pub fn change_asked_unix(&self, node: &str, instance: Option<&weft_core::instance::InstanceId>) -> Option<i64> {
        let covering = || {
            self.ops.iter().filter(|op| op.node.as_deref().is_none_or(|n| n == node) && op.copies.admits(instance))
        };
        let brings_up = |op: &PendingOp| op.kind == PendingKind::Start;
        let up = brings_up(covering().max_by_key(|op| op.order)?);
        let last_turned = covering().filter(|op| brings_up(op) != up).map(|op| op.order).max();
        covering()
            .filter(|op| brings_up(op) == up && last_turned.is_none_or(|order| op.order > order))
            .map(|op| op.asked_unix)
            .min()
    }

    /// Whether a start of this copy is under way.
    pub fn starting(&self, node: &str, instance: Option<&weft_core::instance::InstanceId>) -> bool {
        self.status_of(node, instance, None) == Some(InfraNodeStatus::Provisioning)
    }

    /// The setup runs bringing this copy up.
    pub fn setups_starting(&self, node: &str, instance: Option<&weft_core::instance::InstanceId>) -> Vec<weft_core::RunId> {
        let mut run_ids: Vec<weft_core::RunId> = self
            .ops
            .iter()
            .filter(|op| op.node.as_deref() == Some(node) && op.copies.admits(instance))
            .filter_map(|op| op.setup)
            .collect();
        run_ids.sort();
        run_ids.dedup();
        run_ids
    }

    /// Every copy with no row that a start is bringing up, as
    /// `(place, instance)`: what a reader lists beside the rows. A start
    /// always names its copy (an apply names one, a setup run its
    /// instance's places).
    fn starting_without_row(&self, rows: &[InfraNodeRow]) -> Vec<(String, Option<weft_core::instance::InstanceId>)> {
        let mut out: Vec<(String, Option<weft_core::instance::InstanceId>)> = Vec::new();
        for op in self.ops.iter().filter(|op| op.kind == PendingKind::Start) {
            let (Some(node), instance) = (&op.node, match &op.copies {
                weft_core::instance::Copies::Shared => None,
                weft_core::instance::Copies::Instance(m) => Some(m.clone()),
                weft_core::instance::Copies::Every => continue,
            }) else {
                continue;
            };
            let has_row = rows.iter().any(|r| &r.node_id == node && r.instance == instance);
            let copy = (node.clone(), instance);
            if !has_row && !out.contains(&copy) && self.starting(&copy.0, copy.1.as_ref()) {
                out.push(copy);
            }
        }
        out.sort();
        out
    }
}

/// Every copy of a project the way every reader shows it (see
/// [`PendingOps`]).
#[derive(Debug, Clone, Default)]
pub struct ObservedCopies {
    /// Each row, its `status` read through what is under way.
    pub rows: Vec<InfraNodeRow>,
    /// Copies with no row yet that a start is bringing up, as `(place,
    /// instance)`: they read `provisioning`.
    pub starting: Vec<(String, Option<weft_core::instance::InstanceId>)>,
    /// For each copy something is under way for (`(place, instance)`),
    /// when that change was asked for ([`PendingOps::change_asked_unix`]).
    pub change_asked_unix: BTreeMap<(String, Option<weft_core::instance::InstanceId>), i64>,
    /// The database's clock when this was read (unix seconds): the clock
    /// a row's and a command's stamps are on (a setup run's `started_at`
    /// is on the clock of whoever began it).
    pub as_of_unix: i64,
}

impl ObservedCopies {
    /// One copy's status, `None` when there is no copy and nothing
    /// starting one.
    pub fn status_of(&self, node: &str, instance: Option<&weft_core::instance::InstanceId>) -> Option<InfraNodeStatus> {
        if let Some(row) = self.rows.iter().find(|r| r.node_id == node && r.instance.as_ref() == instance) {
            return Some(row.status);
        }
        self.starting
            .iter()
            .any(|(n, m)| n == node && m.as_ref() == instance)
            .then_some(InfraNodeStatus::Provisioning)
    }

    /// How far the change of one copy got, while it reads
    /// `provisioning`, `stopping` or `terminating`: counted from when the
    /// change was asked for, or, for a start, from when the supervisor
    /// began the apply under way (`provisioning_since_unix`) when that
    /// came first (a start asked again while an earlier apply still
    /// runs), read as of [`Self::as_of_unix`]. `None` for a copy that is
    /// not changing, and for one no request or stamp dates (a stop whose
    /// command already completed while the row still reads `stopping`).
    pub fn progress_of(
        &self,
        node: &str,
        instance: Option<&weft_core::instance::InstanceId>,
    ) -> Option<weft_core::infra::wire::ChangeProgress> {
        let started = match self.status_of(node, instance)? {
            InfraNodeStatus::Provisioning => true,
            InfraNodeStatus::Stopping | InfraNodeStatus::Terminating => false,
            InfraNodeStatus::Running | InfraNodeStatus::Flaky | InfraNodeStatus::Failed | InfraNodeStatus::Stopped => {
                return None;
            }
        };
        let row = self.rows.iter().find(|r| r.node_id == node && r.instance.as_ref() == instance);
        let asked = self.change_asked_unix.get(&(node.to_string(), instance.cloned())).copied();
        let stamped = row.and_then(|r| r.provisioning_since_unix).filter(|_| started);
        let since_unix = [stamped, asked].into_iter().flatten().min()?;
        Some(weft_core::infra::wire::ChangeProgress {
            since_unix,
            as_of_unix: self.as_of_unix,
            waiting: row.and_then(|r| r.waiting.clone()),
        })
    }
}

/// Read every copy of `project_id` with what is under way applied: the one
/// read every status reader goes through.
pub async fn observe(
    pool: &Pool,
    project_id: uuid::Uuid,
    project: &weft_core::ProjectDefinition,
) -> Result<ObservedCopies> {
    Ok(observe_with(pool, project_id, project).await?.0)
}

/// [`observe`], with the operations under way it applied.
pub async fn observe_with(
    pool: &Pool,
    project_id: uuid::Uuid,
    project: &weft_core::ProjectDefinition,
) -> Result<(ObservedCopies, PendingOps)> {
    let as_of_unix: i64 = pool.scalar("SELECT EXTRACT(EPOCH FROM NOW())::BIGINT", &[]).await?;
    let mut rows = list_for_project(pool, project_id).await?;
    let pending = pending_ops(pool, project_id, project).await?;
    for row in &mut rows {
        if let Some(status) = pending.status_of(&row.node_id, row.instance.as_ref(), Some(row.status)) {
            read_through(row, status);
        }
    }
    let starting = pending.starting_without_row(&rows);
    let change_asked_unix = rows
        .iter()
        .map(|r| (r.node_id.clone(), r.instance.clone()))
        .chain(starting.iter().cloned())
        .filter_map(|copy| pending.change_asked_unix(&copy.0, copy.1.as_ref()).map(|asked| (copy, asked)))
        .collect();
    Ok((ObservedCopies { rows, starting, change_asked_unix, as_of_unix }, pending))
}

/// Give `row` the status what is under way makes it read. What the row
/// says its change waits on, and since when, is about the status it
/// holds: read as another (a stop queued over a copy still provisioning),
/// it belongs to the change that operation overrides, so it goes.
fn read_through(row: &mut InfraNodeRow, status: InfraNodeStatus) {
    if status != row.status {
        row.waiting = None;
        row.provisioning_since_unix = None;
    }
    row.status = status;
}

/// Read what is under way for `project_id`'s copies (see [`PendingOps`]).
/// `project` spells the places a setup run brings up.
pub async fn pending_ops(
    pool: &Pool,
    project_id: uuid::Uuid,
    project: &weft_core::ProjectDefinition,
) -> Result<PendingOps> {
    let mut ops = Vec::new();
    /// id, node_id, verb, instance_id, every_copy, issued_at_unix.
    type CommandRow = (i64, Option<String>, String, Option<String>, bool, i64);
    let commands: Vec<CommandRow> = pool
        .all(
            &format!(
                "SELECT id, node_id, verb, instance_id, every_copy, issued_at_unix FROM infra_lifecycle_command \
                 WHERE project_id = $1 AND completed_at_unix IS NULL AND verb IN ({verbs})",
                verbs = weft_broker_client::lifecycle_command::SUPERVISOR_VERBS_SQL,
            ),
            &[&project_id],
        )
        .await?;
    for (id, node, verb, instance, every, issued_at_unix) in commands {
        let kind = match crate::infra_lifecycle_command::InfraLifecycleVerb::parse(&verb) {
            Some(crate::infra_lifecycle_command::InfraLifecycleVerb::Apply) => PendingKind::Start,
            Some(crate::infra_lifecycle_command::InfraLifecycleVerb::Stop) => PendingKind::Stop,
            Some(crate::infra_lifecycle_command::InfraLifecycleVerb::Terminate) => PendingKind::Terminate,
            other => anyhow::bail!("infra_lifecycle_command {id} holds verb '{verb}' ({other:?}), which no supervisor carries out"),
        };
        let copies = weft_core::instance::Copies::from_columns(instance, every)
            .map_err(|e| anyhow::anyhow!("infra_lifecycle_command {id}: {e}"))?;
        ops.push(PendingOp { kind, node, copies, order: id, setup: None, asked_unix: issued_at_unix });
    }
    // A setup run that has not ended brings up the infra places its
    // program (its cut of the project) runs, for its instance.
    let infra = weft_core::project::infra_place_spellings(project);
    /// run_id, instance_id, started_at, the program it runs.
    type SetupRow = (weft_core::RunId, Option<String>, i64, Option<String>, Option<weft_core::stored::Version>);
    let setups: Vec<SetupRow> = pool
        .all(
            "SELECT r.run_id, r.instance_id, r.started_at, d.project_json, d.project_json_version FROM run r \
             LEFT JOIN project_definition d ON d.project_id = r.project_id AND d.definition_hash = r.definition_hash \
             WHERE r.project_id = $1 AND r.phase = 'infra_setup' AND r.state <> 'ended'",
            &[&project_id],
        )
        .await?;
    for (run_id, instance, started_at, program, version) in setups {
        let instance = instance
            .map(weft_core::instance::InstanceId::new)
            .transpose()
            .map_err(|e| anyhow::anyhow!("infra setup {run_id} instance: {e}"))?;
        let (Some(program), Some(version)) = (program, version) else {
            anyhow::bail!("infra setup {run_id} names a program its project does not keep; it cannot say what it brings up");
        };
        let program = weft_core::ProjectDefinition::STORED
            .decode(program.as_str(), version)
            .map_err(|e| e.at(format_args!("infra setup {run_id}'s program")))?;
        for place in weft_core::project::places::running_places(&program) {
            let spelled = weft_core::project::address_of(project, &place.id, &place.path);
            if infra.contains_key(&spelled) {
                ops.push(PendingOp {
                    kind: PendingKind::Start,
                    node: Some(spelled),
                    copies: weft_core::instance::Copies::of(instance.clone()),
                    order: i64::MAX,
                    setup: Some(run_id),
                    asked_unix: started_at,
                });
            }
        }
    }
    Ok(PendingOps::new(ops))
}

/// Decode one `infra_node` row. Every NOT-NULL column is required;
/// every nullable column is `Option<T>` and surfaces as such. A
/// decode failure on ANY column is schema drift (or a wrong-typed
/// JSON column) and propagates as `Err` rather than being coerced
/// to None / empty (which would let downstream observe a half-valid
/// row).
fn parse_row(row: db::Row) -> anyhow::Result<InfraNodeRow> {
    let project_id: uuid::Uuid = row.try_get("project_id")?;
    let node_id: String = row.try_get("node_id")?;
    let instance: Option<String> = row.try_get("instance_id")?;
    let instance = instance
        .map(weft_core::instance::InstanceId::new)
        .transpose()
        .map_err(|e| anyhow::anyhow!("infra_node.instance_id for project={project_id} node={node_id}: {e}"))?;
    let copy_id: String = row.try_get("copy_id")?;
    let status_str: String = row.try_get("status")?;
    let status = InfraNodeStatus::parse(&status_str).ok_or_else(|| {
        anyhow::anyhow!(
            "infra_node.status='{status_str}' for project={project_id} node={node_id} \
             is not a known InfraNodeStatus"
        )
    })?;
    let failure_stage_str: Option<String> = row.try_get("failure_stage")?;
    let failure_stage = match failure_stage_str.as_deref() {
        None => None,
        Some(s) => Some(FailureStage::parse(s).ok_or_else(|| {
            anyhow::anyhow!(
                "infra_node.failure_stage='{s}' for project={project_id} node={node_id} \
                 is not a known FailureStage"
            )
        })?),
    };
    let failure_message: Option<String> = row.try_get("failure_message")?;
    let applied_spec_hash: Option<String> = row.try_get("applied_spec_hash")?;
    let applied_at_unix: Option<i64> = row.try_get("applied_at_unix")?;
    let endpoints_json = row.try_get::<_, db::JsonText<Value>>("endpoints_json")?.0;
    let endpoints: BTreeMap<String, weft_core::infra::EndpointRecord> = serde_json::from_value(endpoints_json)
        .map_err(|e| {
            anyhow::anyhow!(
                "infra_node.endpoints_json for project={project_id} node={node_id} \
                 is not a map of endpoint names to where each answers: {e}"
            )
        })?;
    let public_paths_json = row.try_get::<_, db::JsonText<Value>>("public_paths_json")?.0;
    let public_paths: BTreeMap<String, String> = serde_json::from_value(public_paths_json)
        .map_err(|e| {
            anyhow::anyhow!(
                "infra_node.public_paths_json for project={project_id} node={node_id} \
                 is not a string-to-string map: {e}"
            )
        })?;
    let doors_json = row.try_get::<_, db::JsonText<Value>>("doors_json")?.0;
    let doors: BTreeMap<String, String> = serde_json::from_value(doors_json)
        .map_err(|e| {
            anyhow::anyhow!(
                "infra_node.doors_json for project={project_id} node={node_id} \
                 is not a string-to-string map: {e}"
            )
        })?;
    let keep_disks_json = row.try_get::<_, db::JsonText<Value>>("keep_disks_json")?.0;
    let keep_disks: Vec<String> = serde_json::from_value(keep_disks_json)
        .map_err(|e| {
            anyhow::anyhow!(
                "infra_node.keep_disks_json for project={project_id} node={node_id} \
                 is not a Vec<String>: {e}"
            )
        })?;
    let units = weft_broker_client::protocol::decode_units(row.try_get::<_, db::Json<Value>>("units")?.0, project_id, &node_id)?;
    let notes_json = row.try_get::<_, db::JsonText<Value>>("notes_json")?.0;
    let notes: Vec<String> = serde_json::from_value(notes_json).map_err(|e| {
        anyhow::anyhow!("infra_node.notes_json for project={project_id} node={node_id} is not a Vec<String>: {e}")
    })?;
    Ok(InfraNodeRow {
        project_id,
        node_id,
        instance,
        copy_id,
        status,
        failure_stage,
        failure_message,
        applied_spec_hash,
        applied_at_unix,
        endpoints,
        public_paths,
        doors,
        keep_disks,
        units,
        notes,
        waiting: row.try_get("waiting_on")?,
        provisioning_since_unix: row.try_get("provisioning_since_unix")?,
        source_hash: row.try_get("source_hash")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_round_trips() {
        for s in [
            InfraNodeStatus::Provisioning,
            InfraNodeStatus::Running,
            InfraNodeStatus::Stopped,
            InfraNodeStatus::Flaky,
            InfraNodeStatus::Failed,
            InfraNodeStatus::Stopping,
            InfraNodeStatus::Terminating,
        ] {
            assert_eq!(InfraNodeStatus::parse(s.as_str()), Some(s));
        }
    }

    #[test]
    fn status_parse_unknown_returns_none() {
        assert_eq!(InfraNodeStatus::parse("garbage"), None);
        assert_eq!(InfraNodeStatus::parse(""), None);
        // Casing matters; status strings are lowercase on the wire.
        assert_eq!(InfraNodeStatus::parse("Running"), None);
    }

    #[test]
    fn status_as_str_is_lowercase_snake() {
        // The supervisor + apply executor write these directly into
        // the row; the parse() round-trip above already proves them,
        // but pin exact wire bytes too so a casual rename doesn't
        // silently break the SSE protocol.
        assert_eq!(InfraNodeStatus::Provisioning.as_str(), "provisioning");
        assert_eq!(InfraNodeStatus::Running.as_str(), "running");
        assert_eq!(InfraNodeStatus::Stopped.as_str(), "stopped");
        assert_eq!(InfraNodeStatus::Flaky.as_str(), "flaky");
        assert_eq!(InfraNodeStatus::Failed.as_str(), "failed");
        assert_eq!(InfraNodeStatus::Stopping.as_str(), "stopping");
        assert_eq!(InfraNodeStatus::Terminating.as_str(), "terminating");
    }

    fn op(kind: PendingKind, node: Option<&str>, copies: weft_core::instance::Copies, order: i64) -> PendingOp {
        asked(kind, node, copies, order, 0)
    }

    fn asked(kind: PendingKind, node: Option<&str>, copies: weft_core::instance::Copies, order: i64, asked_unix: i64) -> PendingOp {
        PendingOp { kind, node: node.map(str::to_string), copies, order, setup: None, asked_unix }
    }

    fn ada() -> weft_core::instance::InstanceId {
        weft_core::instance::InstanceId::new("ada").unwrap()
    }

    /// With nothing under way the row answers, and no row is no copy.
    #[test]
    fn nothing_pending_reads_the_row() {
        let none = PendingOps::default();
        assert_eq!(none.status_of("db", None, Some(InfraNodeStatus::Stopped)), Some(InfraNodeStatus::Stopped));
        assert_eq!(none.status_of("db", None, None), None);
    }

    /// A start queued over a stopped row (an instance resumed after a pause)
    /// reads as starting at once, not as the old `stopped`; one over a
    /// copy that runs leaves it running.
    #[test]
    fn a_queued_start_reads_as_provisioning() {
        use weft_core::instance::Copies;
        let ops = PendingOps::new(vec![op(PendingKind::Start, Some("bridge"), Copies::Instance(ada()), i64::MAX)]);
        assert_eq!(ops.status_of("bridge", Some(&ada()), Some(InfraNodeStatus::Stopped)), Some(InfraNodeStatus::Provisioning));
        assert_eq!(ops.status_of("bridge", Some(&ada()), None), Some(InfraNodeStatus::Provisioning));
        assert_eq!(ops.status_of("bridge", Some(&ada()), Some(InfraNodeStatus::Running)), Some(InfraNodeStatus::Running));
        // Another instance's copy and the shared copy are not touched.
        let bob = weft_core::instance::InstanceId::new("bob").unwrap();
        assert_eq!(ops.status_of("bridge", Some(&bob), Some(InfraNodeStatus::Stopped)), Some(InfraNodeStatus::Stopped));
        assert_eq!(ops.status_of("bridge", None, None), None);
        assert!(ops.starting("bridge", Some(&ada())));
        assert!(!ops.starting("other", Some(&ada())));
    }

    /// A queued stop reads as stopping on a copy that is up, and leaves a
    /// copy that is down alone; a node-less command reaches every node of
    /// its copies.
    #[test]
    fn a_queued_stop_reads_as_stopping() {
        use weft_core::instance::Copies;
        let ops = PendingOps::new(vec![op(PendingKind::Stop, None, Copies::Shared, 4)]);
        assert_eq!(ops.status_of("db", None, Some(InfraNodeStatus::Running)), Some(InfraNodeStatus::Stopping));
        assert_eq!(ops.status_of("db", None, Some(InfraNodeStatus::Stopped)), Some(InfraNodeStatus::Stopped));
        assert_eq!(ops.status_of("db", None, None), None);
        let term = PendingOps::new(vec![op(PendingKind::Terminate, Some("db"), Copies::Every, 5)]);
        assert_eq!(term.status_of("db", Some(&ada()), Some(InfraNodeStatus::Stopped)), Some(InfraNodeStatus::Terminating));
    }

    /// The operation carried out last decides: a stop queued before a
    /// start (a pause, then a resume) ends up starting; a stop queued
    /// after a start's apply ends up stopping.
    #[test]
    fn the_last_operation_decides() {
        use weft_core::instance::Copies;
        let instance = Copies::Instance(ada());
        let resumed = PendingOps::new(vec![
            op(PendingKind::Stop, Some("bridge"), instance.clone(), 7),
            op(PendingKind::Start, Some("bridge"), instance.clone(), i64::MAX),
        ]);
        assert_eq!(resumed.status_of("bridge", Some(&ada()), Some(InfraNodeStatus::Running)), Some(InfraNodeStatus::Running));
        assert_eq!(resumed.status_of("bridge", Some(&ada()), Some(InfraNodeStatus::Stopping)), Some(InfraNodeStatus::Provisioning));
        let paused = PendingOps::new(vec![
            op(PendingKind::Start, Some("bridge"), instance.clone(), 8),
            op(PendingKind::Stop, Some("bridge"), instance, 9),
        ]);
        assert_eq!(paused.status_of("bridge", Some(&ada()), Some(InfraNodeStatus::Provisioning)), Some(InfraNodeStatus::Stopping));
    }

    /// A copy with no row that a start brings up is listed once.
    #[test]
    fn starting_copies_without_a_row_are_listed() {
        use weft_core::instance::Copies;
        let ops = PendingOps::new(vec![op(PendingKind::Start, Some("bridge"), Copies::Instance(ada()), i64::MAX)]);
        assert_eq!(ops.starting_without_row(&[]), vec![("bridge".to_string(), Some(ada()))]);
    }

    /// A change counts from when it was asked: a start from the earliest
    /// start carried out after the copy's last stop (a setup run asked
    /// before the apply it issued), never one a later stop overrode; a
    /// stop from the earliest stop or terminate carried out after the
    /// copy's last start.
    #[test]
    fn a_change_is_asked_when_its_earliest_live_request_was() {
        use weft_core::instance::Copies;
        let instance = Copies::Instance(ada());
        let resumed = PendingOps::new(vec![
            asked(PendingKind::Start, Some("bridge"), instance.clone(), 3, 50),
            asked(PendingKind::Stop, Some("bridge"), instance.clone(), 7, 60),
            asked(PendingKind::Start, Some("bridge"), instance.clone(), 9, 80),
            asked(PendingKind::Start, Some("bridge"), instance.clone(), i64::MAX, 70),
        ]);
        assert_eq!(resumed.change_asked_unix("bridge", Some(&ada())), Some(70), "the setup run, asked before its apply");
        assert_eq!(resumed.change_asked_unix("other", Some(&ada())), None, "nothing changes another place");
        let paused = PendingOps::new(vec![
            asked(PendingKind::Start, Some("bridge"), instance.clone(), 8, 50),
            asked(PendingKind::Stop, Some("bridge"), instance.clone(), 9, 60),
            asked(PendingKind::Terminate, Some("bridge"), instance, 10, 65),
        ]);
        assert_eq!(
            paused.change_asked_unix("bridge", Some(&ada())),
            Some(60),
            "the stop, which the terminate after it carries on, never the start it overrode"
        );
    }

    fn provisioning_row(since: Option<i64>, waiting: Option<&str>) -> InfraNodeRow {
        InfraNodeRow {
            project_id: uuid::Uuid::nil(),
            node_id: "db".into(),
            instance: None,
            copy_id: String::new(),
            status: InfraNodeStatus::Provisioning,
            failure_stage: None,
            failure_message: None,
            applied_spec_hash: None,
            applied_at_unix: None,
            endpoints: Default::default(),
            public_paths: Default::default(),
            doors: Default::default(),
            keep_disks: Vec::new(),
            units: Default::default(),
            notes: Vec::new(),
            waiting: waiting.map(str::to_string),
            provisioning_since_unix: since,
            source_hash: None,
        }
    }

    /// A copy being started again keeps where it last answered, which no
    /// status line shows as its address.
    #[test]
    fn a_copys_address_shows_only_while_it_answers() {
        let mut row = provisioning_row(None, None);
        row.endpoints = [("api".to_string(), weft_core::infra::EndpointRecord::Url("http://127.0.0.1:5000".into()))].into();
        for (status, shown) in [
            (InfraNodeStatus::Provisioning, None),
            (InfraNodeStatus::Stopped, None),
            (InfraNodeStatus::Running, Some("http://127.0.0.1:5000")),
            (InfraNodeStatus::Flaky, Some("http://127.0.0.1:5000")),
        ] {
            row.status = status;
            assert_eq!(row.shown_address().as_deref(), shown, "{status:?}");
        }
    }

    /// A copy being started counts from the request, row or no row: with
    /// no row yet it counts from the request alone, and over a row the
    /// supervisor stamped later it still counts from the request (which
    /// came first), keeping what the row says it waits on. Every answer
    /// carries the clock it was read on.
    #[test]
    fn a_starting_copy_counts_from_the_request() {
        let bob = weft_core::instance::InstanceId::new("bob").unwrap();
        let copies = ObservedCopies {
            rows: vec![provisioning_row(Some(120), Some("its machine's agent does not answer yet"))],
            starting: vec![("bridge".into(), Some(bob.clone()))],
            change_asked_unix: [(("db".to_string(), None), 100), (("bridge".to_string(), Some(bob.clone())), 90)].into(),
            as_of_unix: 130,
        };
        let db = copies.progress_of("db", None).expect("the row provisions");
        assert_eq!((db.since_unix, db.as_of_unix), (100, 130));
        assert_eq!(db.waiting.as_deref(), Some("its machine's agent does not answer yet"));
        let bridge = copies.progress_of("bridge", Some(&bob)).expect("a start with no row yet");
        assert_eq!((bridge.since_unix, bridge.as_of_unix, bridge.waiting), (90, 130, None));
        assert_eq!(copies.progress_of("cache", None), None, "nothing starts it");
    }

    /// A row the supervisor already stamped, with no request under way
    /// any more, counts from its own stamp; a copy that is up shows none.
    #[test]
    fn a_provisioning_row_alone_counts_from_its_stamp() {
        let copies = ObservedCopies { rows: vec![provisioning_row(Some(120), None)], as_of_unix: 130, ..Default::default() };
        assert_eq!(copies.progress_of("db", None).map(|p| p.since_unix), Some(120));
        let running = ObservedCopies {
            rows: vec![InfraNodeRow { status: InfraNodeStatus::Running, ..provisioning_row(Some(120), None) }],
            as_of_unix: 130,
            ..Default::default()
        };
        assert_eq!(running.progress_of("db", None), None);
    }

    /// A copy being stopped counts from the stop request and carries what
    /// the row says the stop waits on; the provisioning stamp a start left
    /// never dates it. Once it is down there is no progress.
    #[test]
    fn a_stopping_copy_counts_from_its_stop_request() {
        let stopping = InfraNodeRow {
            status: InfraNodeStatus::Stopping,
            ..provisioning_row(Some(20), Some("db: its host is taking it down"))
        };
        let copies = ObservedCopies {
            rows: vec![stopping.clone()],
            change_asked_unix: [(("db".to_string(), None), 100)].into(),
            as_of_unix: 170,
            ..Default::default()
        };
        let db = copies.progress_of("db", None).expect("the stop is under way");
        assert_eq!((db.since_unix, db.as_of_unix), (100, 170));
        assert_eq!(db.waiting.as_deref(), Some("db: its host is taking it down"));
        let terminating = ObservedCopies {
            rows: vec![InfraNodeRow { status: InfraNodeStatus::Terminating, ..stopping.clone() }],
            ..copies.clone()
        };
        assert_eq!(terminating.progress_of("db", None).map(|p| p.since_unix), Some(100));
        let undated = ObservedCopies { change_asked_unix: BTreeMap::new(), ..copies.clone() };
        assert_eq!(undated.progress_of("db", None), None, "no request dates it");
        let stopped = ObservedCopies { rows: vec![InfraNodeRow { status: InfraNodeStatus::Stopped, ..stopping }], ..copies };
        assert_eq!(stopped.progress_of("db", None), None);
    }

    /// A row read through an operation that changes its status loses what
    /// it said the earlier change waited on, and since when; read as the
    /// status it holds, it keeps both.
    #[test]
    fn a_rows_progress_belongs_to_the_status_it_holds() {
        let mut overridden = provisioning_row(Some(120), Some("db: its machine's agent does not answer yet"));
        read_through(&mut overridden, InfraNodeStatus::Stopping);
        assert_eq!(
            (overridden.status, overridden.waiting, overridden.provisioning_since_unix),
            (InfraNodeStatus::Stopping, None, None)
        );
        let mut same = provisioning_row(Some(120), Some("db: its machine's agent does not answer yet"));
        read_through(&mut same, InfraNodeStatus::Provisioning);
        assert_eq!(same.waiting.as_deref(), Some("db: its machine's agent does not answer yet"));
        assert_eq!(same.provisioning_since_unix, Some(120));
    }

    #[test]
    fn failure_stage_as_str() {
        assert_eq!(FailureStage::Provision.as_str(), "provision");
        assert_eq!(FailureStage::Apply.as_str(), "apply");
        assert_eq!(FailureStage::Run.as_str(), "run");
        assert_eq!(FailureStage::ApplyLifecycle.as_str(), "apply_lifecycle");
    }
}
