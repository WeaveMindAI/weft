//! Shared SQL contract for claiming `infra_lifecycle_command` rows.
//!
//! Two consumers claim rows from this table, by DIFFERENT authorities:
//!   - the dispatcher's `lifecycle_claimer` loop (dispatcher verbs:
//!     deactivate / reactivate / upgrade) serializes via the per-command
//!     `claimed_by_replica` claim lease (`claimable_predicate`), because the
//!     dispatcher has no per-project ownership lease of its own;
//!   - the broker's `supervisor_claim_command` handler
//!     (`lifecycle_writes::next_command`; supervisor
//!     verbs: apply / stop / terminate) serializes via the EXCLUSIVE
//!     `infra_owner` lease (`owns_project_predicate`): a supervisor runs
//!     a project's command, and writes its `infra_node` state, only
//!     while it owns the project. This is the supervisor's single-actor
//!     authority. Its claim also writes `claimed_by_replica` on the row,
//!     with no expiry of its own: it says the command is under way (so a
//!     cancel flags it instead of completing it, and a second pass skips
//!     it), and it holds only while the claimer holds the project's lease
//!     (`supervisor_claimable`), so a command whose runner died goes to
//!     the next owner with the lease, never on a clock that could hand a
//!     long command to a sibling mid-flight.
//!
//! The claim SQL is not 100% shared: each caller's RETURNING column list
//! and its serialization predicate differ. The CLAIM_LEASE_TTL constant
//! and `claimable_predicate` belong to the dispatcher path;
//! `owns_project_predicate` and `supervisor_claimable` belong to the
//! supervisor path.

use std::time::Duration;

/// How long a DISPATCHER command claim stays exclusive before being
/// reclaimable. (Supervisor verbs do not use this lease; their authority
/// is `owns_project_predicate`.)
///
/// A live claimer renews its claim every [`CLAIM_RENEW_INTERVAL`] for as
/// long as the verb runs (an upgrade waits on a drain and a setup run,
/// for hours if the person asked to wait), so the TTL only bounds how
/// long a DEAD claimer's command waits to be taken over. A dispatcher
/// process that gets `SIGTERM` mid-verb drops its claim implicitly (the row
/// sits with `claimed_by_replica = <old>` until the lease expires).
pub const CLAIM_LEASE_TTL: Duration = Duration::from_secs(300);

/// How often a live dispatcher claimer renews its command's claim: a
/// fifth of [`CLAIM_LEASE_TTL`], so a few missed renewals (a database
/// briefly out of reach) never lose it.
pub const CLAIM_RENEW_INTERVAL: Duration = Duration::from_secs(60);

/// TTL on a supervisor's EXCLUSIVE `infra_owner` lease over a project.
/// The supervisor renews every owned project's lease on each ownership
/// tick (well inside this window), so a live supervisor holds its
/// projects indefinitely; the TTL only bounds how long a DEAD
/// supervisor's projects stay un-adopted before a live one claims them.
/// Kept short relative to `CLAIM_LEASE_TTL` so a crashed supervisor's
/// infra is re-owned quickly (health monitoring resumes), but well above
/// the supervisor's ownership-tick interval so a slow tick never drops a
/// lease it still wants. 45 seconds in real time, at this install's
/// pace (`weft_core::time_scale`).
pub fn infra_owner_lease_secs() -> i64 {
    weft_core::time_scale::scaled_secs(45)
}

/// Max projects a supervisor claims in ONE ownership tick, so one tick's
/// claim stays one short statement however many projects wait; the rest
/// are claimed by the next ticks.
pub const SUPERVISOR_CLAIM_BATCH: i64 = 16;

/// SQL predicate that identifies "claimable" rows. Use inside the
/// inner SELECT of an UPDATE / FOR UPDATE SKIP LOCKED claim:
///
/// ```ignore
/// "UPDATE infra_lifecycle_command \
///  SET claimed_by_replica = $1, claimed_at_unix = EXTRACT(EPOCH FROM NOW())::BIGINT \
///  WHERE id = ( \
///     SELECT id FROM infra_lifecycle_command \
///     WHERE <caller's tenant/verb filter> AND <CLAIMABLE_PREDICATE> \
///     ORDER BY id ASC FOR UPDATE SKIP LOCKED LIMIT 1 \
///  ) \
///  RETURNING <caller's columns>"
/// ```
///
/// The predicate covers two cases:
///   - "not yet claimed" (the original happy path);
///   - "claimed by a dead process whose lease expired" (the recovery
///     path). The lease bound is the SQL fragment
///     `NOW() - INTERVAL 'CLAIM_LEASE_TTL_SECS seconds'` rendered
///     by `claimable_predicate()`.
pub fn claimable_predicate() -> String {
    format!(
        "(claimed_by_replica IS NULL \
          OR claimed_at_unix < EXTRACT(EPOCH FROM NOW() - INTERVAL '{secs} seconds')::BIGINT) \
         AND completed_at_unix IS NULL",
        secs = CLAIM_LEASE_TTL.as_secs()
    )
}

/// SQL `EXISTS (...)` fragment that is true iff `$replica_param` currently
/// holds a LIVE `infra_owner` lease over the project named by
/// `project_col`. This is the supervisor's ONE single-actor authority:
/// a supervisor may run a project's lifecycle command, and write its
/// `infra_node` state, only while it owns the project. The moment a
/// drain / lease-takeover moves ownership to another process, every write
/// from the old process is rejected and the command flows to the new owner.
///
/// Unlike the dispatcher's `claimed_by_replica` claim lease (which serializes
/// the dispatcher's own verbs and is the right tool there), the
/// supervisor needs no per-command claim lease of its own (its claim
/// mark holds only as long as this lease, `supervisor_claimable`): `infra_owner` is
/// exclusive (one process per project) and continuously renewed on each
/// ownership tick, and the owner runs one project's commands in order,
/// so two supervisors can never change one project's infrastructure. The
/// supervisor's platform calls are declarative (apply manifests, scale-to-N, delete-by-
/// label), so even the bounded window of one in-flight call from a
/// just-displaced owner converges rather than corrupts: it is the SAME
/// command's desired state, re-applied.
///
/// `$replica_param` is the 1-based bind index of the process name (e.g. `"$1"`);
/// `project_col` is the SQL expression yielding the project id to check
/// (a column reference like `"c.project_id"` or a bind like `"$2"`). All
/// time comes from the DB clock so a skewed app host can't mis-judge the
/// lease.
///
/// The value bound at `$replica_param` is the supervisor's replica id (the
/// key stored in `infra_owner.supervisor_replica`).
// SYNC: supervisor replica (the infra_owner lease key compared here) <-> crates/weft-broker-client/src/protocol.rs (Supervisor*Request.replica), crates/weft-infra-supervisor/src/lib.rs (SupervisorState.replica)
pub fn owns_project_predicate(replica_param: &str, project_col: &str) -> String {
    live_lease_exists(Some(replica_param), project_col)
}

/// SQL condition that is true iff the supervisor command aliased
/// `command_alias` is one the supervisor bound at `replica_param` may
/// take: nobody claimed it; it claimed it itself and does not run it any
/// more (not among the ids bound at `busy_param`: its run stopped when
/// ownership moved, and the lease came back); or whoever claimed it no
/// longer holds the project's lease (it died, or lost the project
/// mid-command), whose work the new owner runs again from the start.
/// A dispatcher's claim on a take-down it drained counts as the last
/// case: a dispatcher holds no project's lease.
pub fn supervisor_claimable(command_alias: &str, replica_param: &str, busy_param: &str) -> String {
    format!(
        "({c}.claimed_by_replica IS NULL \
          OR ({c}.claimed_by_replica = {replica_param} AND NOT {c}.id = ANY({busy_param})) \
          OR NOT {held})",
        c = command_alias,
        held = owns_project_predicate(&format!("{command_alias}.claimed_by_replica"), &format!("{command_alias}.project_id")),
    )
}

/// SQL `EXISTS (...)` fragment that is true iff a LIVE `infra_owner`
/// lease covers the project named by `project_col`: held by the process
/// bound at `replica_param` when one is given (that is
/// [`owns_project_predicate`]), by any supervisor otherwise. Time comes
/// from the DB clock.
pub fn live_lease_exists(replica_param: Option<&str>, project_col: &str) -> String {
    let replica = replica_param
        .map(|p| format!("AND io.supervisor_replica = {p} "))
        .unwrap_or_default();
    format!(
        "EXISTS ( \
            SELECT 1 FROM infra_owner io \
            WHERE io.project_id = {project_col} \
              {replica}AND io.leased_until_unix >= EXTRACT(EPOCH FROM NOW())::BIGINT \
         )"
    )
}

/// SQL condition that is true iff the `project` row aliased
/// `project_alias` is one a supervisor may own. The ownership tick
/// claims AND renews through this one condition, and a supervisor's
/// owned set is exactly its live leases, so it never reports a project
/// lost while it still holds the lease, and a lease over a project with
/// nothing left to own lapses on its own. A project is ownable while:
///   - it declares infra, or still has infra nodes to tear down;
///   - the host holds a copy of it (the bind `held_param`, a uuid
///     array), which the gone-copy sweep judges only under its lease,
///     and which a program that declares no infra any more can still
///     leave behind as kept disks;
///   - a supervisor command waits on it. Only an owner runs a command
///     and completes it, so without this a command on a project with no
///     infra and nothing on the host (a Terminate the orphan reap issued
///     for the last `infra_node` row, once that row is gone) would never
///     find an owner, and the owner running it would lose its lease
///     mid-command.
pub fn ownable_project(project_alias: &str, held_param: &str) -> String {
    format!(
        "({p}.has_infra OR {p}.id = ANY({held_param}) OR {nodes} OR {work})",
        p = project_alias,
        nodes = has_infra_nodes(project_alias),
        work = supervisor_work(project_alias)
    )
}

/// SQL condition that is true iff the `project` row aliased
/// `project_alias` has infra copies (`infra_node` rows), whatever their
/// status: copies a supervisor may still have to take down.
pub fn has_infra_nodes(project_alias: &str) -> String {
    format!("EXISTS (SELECT 1 FROM infra_node own_n WHERE own_n.project_id = {project_alias}.id)")
}

/// SQL condition that is true iff the `project` row aliased
/// `project_alias` has infra copies expected to run: what a supervisor
/// watches the health of, and is woken for when one of them changes.
// SYNC: the statuses <-> weft_core::infra::InfraNodeStatus::expects_running_units
pub fn runs_infra(project_alias: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM infra_node run_n WHERE run_n.project_id = {project_alias}.id \
                 AND run_n.status IN ('running', 'flaky'))"
    )
}

/// SQL condition that is true iff the `project` row aliased
/// `project_alias` gives its owner something to do now that nothing
/// else will announce: a supervisor command waiting. A project whose
/// infra runs is ownable ([`ownable_project`]) but gives a supervisor
/// that scales to zero nothing to look at on a clock: a command being
/// issued, a machine saying how its unit stands changed
/// ([`LOOK_WAKE`]) and the cloud saying a machine went away each wake it,
/// and its health keeps it looking only while it is not settled.
pub fn supervisor_work(project_alias: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM infra_lifecycle_command work_c \
                 WHERE work_c.project_id = {p}.id AND {pending})",
        p = project_alias,
        pending = pending_supervisor_command("work_c"),
    )
}

/// The verbs a supervisor claims, as the SQL list inside `verb IN (...)`.
/// A macro so a partial index's DDL (a `&'static str` that cannot call a
/// function) splices the same text in with `concat!`; every other query
/// uses [`SUPERVISOR_VERBS_SQL`].
// SYNC: the supervisor verbs <-> crates/weft-broker-client/src/protocol.rs
//       (InfraLifecycleVerb Apply / Stop / Terminate)
#[macro_export]
macro_rules! supervisor_verbs_sql {
    () => {
        "'apply', 'stop', 'terminate'"
    };
}

/// [`supervisor_verbs_sql!`] as a constant.
pub const SUPERVISOR_VERBS_SQL: &str = supervisor_verbs_sql!();

/// The verbs the dispatcher's `lifecycle_claimer` claims, as the SQL
/// list inside `verb IN (...)`. A macro for the same reason as
/// [`supervisor_verbs_sql!`]: its partial index splices it in.
// SYNC: the dispatcher verbs <-> crates/weft-broker-client/src/protocol.rs
//       (InfraLifecycleVerb Deactivate / Reactivate / Upgrade)
#[macro_export]
macro_rules! dispatcher_verbs_sql {
    () => {
        "'deactivate', 'reactivate', 'upgrade'"
    };
}

/// [`dispatcher_verbs_sql!`] as a constant.
pub const DISPATCHER_VERBS_SQL: &str = dispatcher_verbs_sql!();

/// SQL condition that is true iff the `infra_lifecycle_command` row
/// aliased `command_alias` still waits on a supervisor: not completed,
/// of a supervisor verb (apply / stop / terminate; deactivate and
/// reactivate are the dispatcher's). Such a command makes its project
/// [`ownable_project`], so it always finds an owner. A cancel-flagged
/// row still counts: only a supervisor running it (and hitting the
/// cancel check) completes it.
pub fn pending_supervisor_command(command_alias: &str) -> String {
    format!(
        "{c}.verb IN ({verbs}) AND {c}.completed_at_unix IS NULL",
        c = command_alias,
        verbs = SUPERVISOR_VERBS_SQL,
    )
}

/// SQL condition that is true iff the `infra_lifecycle_command` row
/// aliased `command_alias` acts on the infra copy `(node_expr,
/// instance_expr)`: it names that node or the whole project (`node_id IS
/// NULL`), and its copies (`weft_core::instance::Copies`) admit that
/// instance: every copy, or exactly that owner (the shared copy is the
/// NULL instance).
// SYNC: command_reaches_copy <-> crates/weft-core/src/instance.rs (Copies::admits), crates/weft-broker-client/src/protocol.rs (InFlightCommand::reaches)
pub fn command_reaches_copy(command_alias: &str, node_expr: &str, instance_expr: &str) -> String {
    format!(
        "({c}.node_id = {node_expr} OR {c}.node_id IS NULL) \
         AND ({c}.every_copy OR {c}.instance_id IS NOT DISTINCT FROM {instance_expr})",
        c = command_alias,
    )
}

/// SQL condition that is true iff the `infra_lifecycle_command` rows
/// aliased `a` and `b` reach a copy in common: their nodes meet (the same
/// node, or either names the whole project) and so do their copies.
// SYNC: commands_overlap <-> crates/weft-core/src/instance.rs (Copies::overlaps), crates/weft-broker-client/src/protocol.rs (SupervisorCommandRow::overlaps)
pub fn commands_overlap(a: &str, b: &str) -> String {
    format!(
        "({a}.node_id IS NULL OR {b}.node_id IS NULL OR {a}.node_id = {b}.node_id) \
         AND ({a}.every_copy OR {b}.every_copy OR {a}.instance_id IS NOT DISTINCT FROM {b}.instance_id)"
    )
}

/// The channel an `infra_lifecycle_command` row notifies on, and the
/// payload asking the supervisor for a look: kept beside the code that
/// asks (`weft_task_store::infra_command::ask_for_look`). The claimers
/// wake on a command issued, whoever waits on a command's outcome on its
/// completion.
pub use weft_task_wire::infra_command::{look_payload, INFRA_COMMAND_CHANNEL};

/// The loop the broker books a supervisor's next pass under
/// (`role_loop_due`, role `supervisor`), as it answers the supervisor's
/// ownership sync. A supervisor that scales to zero runs one whole pass
/// whatever a wake names.
pub const SUPERVISOR_PASS_LOOP: &str = "pass";

/// What an [`INFRA_COMMAND_CHANNEL`] notification says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InfraCommandSignal<'a> {
    /// A command was issued for this project (`issued:<project_id>`).
    Issued { project_id: &'a str },
    /// This command completed (`done:<id>`).
    Done { id: i64 },
    /// Something running this project's infra changed how it stands, so
    /// its health is looked at now (`look:<project_id>`).
    Look { project_id: &'a str },
    /// A person asked to cancel this command (`cancel:<id>`), sent when
    /// its `cancel_requested` flag is set. It wakes no claimer: only
    /// whoever is running that command reacts to it.
    Cancel { id: i64 },
}

impl<'a> InfraCommandSignal<'a> {
    /// Read a notification's payload; `None` for one this build does
    /// not know, which concerns nobody here.
    // SYNC: the payload shapes <-> the `infra_command_notify` function in
    //       crates/weft-dispatcher/src/infra_lifecycle_command.rs (GROUP),
    //       and weft_task_wire::infra_command::look_payload
    pub fn parse(payload: &'a str) -> Option<Self> {
        if let Some(project_id) = payload.strip_prefix("issued:") {
            return Some(Self::Issued { project_id });
        }
        if let Some(project_id) = payload.strip_prefix("look:") {
            return Some(Self::Look { project_id });
        }
        if let Some(id) = payload.strip_prefix("cancel:") {
            return id.parse().ok().map(|id| Self::Cancel { id });
        }
        payload.strip_prefix("done:")?.parse().ok().map(|id| Self::Done { id })
    }
}

/// What wakes whoever claims lifecycle commands (a supervisor, the
/// dispatcher's claimer): a command being issued anywhere. A command's end
/// concerns only whoever waits on that one command. The broker's held
/// claim, the dispatcher's claimer and the waker that rings a sleeping
/// supervisor all wait on this.
pub const ISSUED_WAKE: weft_task_wire::wake::WakeOn = weft_task_wire::wake::WakeOn {
    channel: INFRA_COMMAND_CHANNEL,
    concerns: |payload| matches!(InfraCommandSignal::parse(payload), Some(InfraCommandSignal::Issued { .. })),
};

/// What wakes a supervisor that scales to zero to look at a project's
/// health: something running its infra said how it stands changed. Its
/// health is otherwise looked at only while something is not settled, so
/// infra that runs fine costs no look at all.
pub const LOOK_WAKE: weft_task_wire::wake::WakeOn = weft_task_wire::wake::WakeOn {
    channel: INFRA_COMMAND_CHANNEL,
    concerns: |payload| matches!(InfraCommandSignal::parse(payload), Some(InfraCommandSignal::Look { .. })),
};


#[cfg(test)]
mod verb_tests {
    use crate::protocol::InfraLifecycleVerb;

    /// The literal list names exactly the supervisor's verbs.
    #[test]
    fn the_supervisor_verb_list_names_the_supervisor_verbs() {
        let want = [InfraLifecycleVerb::Apply, InfraLifecycleVerb::Stop, InfraLifecycleVerb::Terminate]
            .map(|v| format!("'{}'", v.as_str()))
            .join(", ");
        assert_eq!(super::SUPERVISOR_VERBS_SQL, want);
    }

    /// The literal list names exactly the dispatcher's verbs.
    #[test]
    fn the_dispatcher_verb_list_names_the_dispatcher_verbs() {
        let want = [InfraLifecycleVerb::Deactivate, InfraLifecycleVerb::Reactivate, InfraLifecycleVerb::Upgrade]
            .map(|v| format!("'{}'", v.as_str()))
            .join(", ");
        assert_eq!(super::DISPATCHER_VERBS_SQL, want);
    }
}

#[cfg(test)]
mod signal_tests {
    use super::InfraCommandSignal;

    #[test]
    fn both_payloads_read_back() {
        assert_eq!(
            InfraCommandSignal::parse("issued:00000000-0000-0000-0000-000000000001"),
            Some(InfraCommandSignal::Issued { project_id: "00000000-0000-0000-0000-000000000001" }),
        );
        assert_eq!(InfraCommandSignal::parse("done:42"), Some(InfraCommandSignal::Done { id: 42 }));
    }

    /// A cancel reads back, and wakes no claimer: only the held claim
    /// running that command reacts to it.
    #[test]
    fn a_cancel_reads_back_and_wakes_no_claimer() {
        assert_eq!(InfraCommandSignal::parse("cancel:7"), Some(InfraCommandSignal::Cancel { id: 7 }));
        assert_eq!(InfraCommandSignal::parse("cancel:x"), None);
        assert!(!(super::ISSUED_WAKE.concerns)("cancel:7"));
        assert!(!(super::LOOK_WAKE.concerns)("cancel:7"));
        assert!((super::ISSUED_WAKE.concerns)("issued:00000000-0000-0000-0000-000000000001"));
    }

    #[test]
    fn an_unknown_payload_concerns_nobody() {
        assert_eq!(InfraCommandSignal::parse("done:x"), None);
        assert_eq!(InfraCommandSignal::parse("started:1"), None);
    }
}
