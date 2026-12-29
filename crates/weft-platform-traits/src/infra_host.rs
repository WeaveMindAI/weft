//! Where a project's infrastructure runs.
//!
//! The supervisor decides WHAT should run (which copy of which node, at
//! which version, started or stopped) and keeps the rows that say so. The
//! host only does it: runs a resolved unit, stops it, removes it, and says
//! how each unit is doing. Locally a unit is a group of containers on the
//! Docker daemon; on a cloud it is a machine of its own running the same
//! containers (the only place a GPU is attached).

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use weft_core::infra::wire::{LogStream, LogsFrom};
use weft_core::infra::{NodeRef, ResolvedNode};
/// Why a container stopped on its own: weft-core's, which the unit's row
/// and the status answer carry too.
pub use weft_core::infra::RestartCause;

/// How one unit is doing, as the host sees it right now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UnitRunState {
    /// Being created or started; not ready yet. `step` says what is
    /// happening now (the machine being made, the images downloading),
    /// which is what a person watching a slow start reads.
    Starting { step: String },
    /// Running and every readiness check passes.
    Ready,
    /// Running, but a readiness check fails (or has not passed yet).
    NotReady { why: String },
    /// Stopped on purpose; disks kept.
    Stopped,
    /// Exited or could not start; `why` is what the host saw.
    Failed { why: String },
}

impl UnitRunState {
    /// Which state it is, without what it says about it: what a watcher
    /// compares between two looks, since the words of one state may
    /// change from one look to the next.
    pub fn kind(&self) -> &'static str {
        match self {
            UnitRunState::Starting { .. } => "starting",
            UnitRunState::Ready => "ready",
            UnitRunState::NotReady { .. } => "not_ready",
            UnitRunState::Stopped => "stopped",
            UnitRunState::Failed { .. } => "failed",
        }
    }
}

/// One unit the host runs for a project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitObservation {
    pub copy_id: String,
    pub unit: String,
    /// The hash of the resolved unit it runs (`ResolvedUnit::hash`).
    pub hash: String,
    pub state: UnitRunState,
    /// The latest time one of its containers stopped on its own and was
    /// brought back (or is being brought back) by the host, or had a
    /// process inside it killed for memory while it ran on (a Postgres
    /// whose backend was killed restarts them in place), since weft last
    /// started it; `None` when none was. The same at every look
    /// until another one happens. Always on the wire, `null` when none:
    /// a reply without it is from an older weft's agent, and fails to
    /// read rather than reading as no restart.
    #[serde(deserialize_with = "present")]
    pub restart: Option<UnitRestart>,
}

/// Read an `Option` field that must be on the wire (`null` for none):
/// serde reads a missing `Option` as `None` unless it is read with a
/// function of its own.
fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}

/// One container of a unit stopping on its own and being brought back,
/// or a process inside it killed for memory while it ran on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitRestart {
    /// The container, by its name in the unit.
    pub container: String,
    /// When it stopped, or the process inside it was killed (unix
    /// seconds): what names this restart, so a watcher tells a new one
    /// from one it already saw.
    pub stopped_at_unix: i64,
    pub cause: RestartCause,
    /// How many times the host has brought it back since weft last
    /// started it.
    pub count: u32,
}


/// One thing a host holds for a copy, under the name its platform knows
/// it by: what a person reads before deciding whether the copy goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holding {
    /// What it is, in the platform's word (`machine`, `disk`, `container`).
    pub kind: &'static str,
    pub name: String,
    /// Whether it keeps data nothing else has (a disk): removing it loses
    /// that data.
    pub holds_data: bool,
    /// The command a person deletes it with by hand, on this platform.
    pub delete_by_hand: String,
}

#[cfg(test)]
mod wire_tests {
    use super::*;

    /// The restart is always written, `null` when none, and a reply
    /// without it (an older agent's) does not read as "no restart".
    #[test]
    fn an_observations_restart_round_trips_and_must_be_there() {
        let seen = UnitObservation {
            copy_id: "c".into(),
            unit: "db".into(),
            hash: "h".into(),
            state: UnitRunState::Ready,
            restart: Some(UnitRestart { container: "pg".into(), stopped_at_unix: 7, cause: RestartCause::OutOfMemory, count: 2 }),
        };
        let wire = serde_json::to_value(&seen).unwrap();
        assert_eq!(wire["restart"]["cause"], serde_json::json!({ "kind": "out_of_memory" }));
        assert_eq!(serde_json::from_value::<UnitObservation>(wire).unwrap(), seen);
        let none = UnitObservation { restart: None, ..seen };
        let wire = serde_json::to_value(&none).unwrap();
        assert!(wire["restart"].is_null());
        assert_eq!(serde_json::from_value::<UnitObservation>(wire.clone()).unwrap(), none);
        let mut old = wire;
        old.as_object_mut().unwrap().remove("restart");
        let err = serde_json::from_value::<UnitObservation>(old).unwrap_err();
        assert!(err.to_string().contains("restart"), "{err}");
    }
}

#[async_trait]
pub trait InfraHost: Send + Sync {
    /// Refuse, before anything starts, a node this host cannot run (a
    /// GPU on a machine that has none, a machine shape the platform
    /// cannot give), naming what to change.
    fn check(&self, node: &ResolvedNode) -> Result<(), String>;

    /// What this host gives `node` other than what its spec asks, one
    /// plain sentence each (a GPU kind it cannot choose); empty when it
    /// runs the node as asked. Told to the person starting the node, never
    /// a refusal: what this host cannot run at all, [`InfraHost::check`]
    /// refuses.
    fn notes(&self, _node: &ResolvedNode) -> Vec<String> {
        Vec::new()
    }

    /// Bring `unit` of `node` up as resolved: its disks created if
    /// missing, the running copy replaced when its hash differs, started
    /// when stopped. Returns once started; readiness is read with
    /// [`InfraHost::observe`].
    async fn apply_unit(&self, node: &ResolvedNode, unit: &str) -> anyhow::Result<()>;

    /// Stop `unit`, keeping its disks. Stopping a stopped or absent unit
    /// is not an error.
    async fn stop_unit(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()>;

    /// Remove `unit` (a unit the spec no longer declares), keeping every
    /// disk. Idempotent.
    async fn remove_unit(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()>;

    /// Remove everything the copy runs and owns, disks included except
    /// those named in `keep_disks`. The caller decides what to keep: a
    /// terminate of a copy that may come back keeps what its node listed
    /// in `keepOnTerminate`, and the sweep of a copy gone for good keeps
    /// nothing. Idempotent.
    async fn terminate(&self, node: &NodeRef, keep_disks: &[String]) -> anyhow::Result<()>;

    /// [`InfraHost::terminate`] keeping no disk, for a caller that showed
    /// a person `listed` (what [`InfraHost::holdings`] answered then) and
    /// got their yes for exactly that: when the copy now holds anything
    /// that is not in `listed`, nothing is removed and the error names
    /// it. A host that can decide and remove from one listing overrides
    /// this, which reads the listing a second time.
    async fn terminate_listed(&self, node: &NodeRef, listed: &[Holding]) -> anyhow::Result<()> {
        refuse_unlisted(node, &self.holdings(node).await?, listed)?;
        self.terminate(node, &[]).await
    }

    /// Mark everything this host holds for the copy `node` as kept by a
    /// person through a database reset: [`InfraHost::copies`] hands the
    /// copy back as kept from then on, so nothing sweeps it, until an
    /// apply of the copy takes it back. The mark is on the things
    /// themselves, since the database that knew them is wiped.
    /// Idempotent. A host that has no such mark refuses.
    async fn keep(&self, node: &NodeRef) -> anyhow::Result<()> {
        anyhow::bail!("this platform cannot mark the copy {} of infra node '{}' as kept through a database reset", node.copy_id, node.node)
    }

    /// Every unit this host runs for `project`, whatever its state.
    async fn observe(&self, tenant: &str, project: uuid::Uuid) -> anyhow::Result<Vec<UnitObservation>>;

    /// Every copy this host holds anything for, whatever its project's
    /// fate, a copy that holds only the disks a terminate kept included:
    /// what the supervisor sweeps for copies that are gone for good. What
    /// carries this install's mark but cannot be read as part of a copy
    /// comes back beside them ([`HeldCopies::unread`]): the caller
    /// decides what a thing nobody can place means for it.
    async fn copies(&self) -> anyhow::Result<HeldCopies>;

    /// Everything this host holds for the copy `node`, by name: exactly
    /// what [`InfraHost::terminate`] removes when it keeps no disk.
    async fn holdings(&self, node: &NodeRef) -> anyhow::Result<Vec<Holding>>;

    /// Where `endpoint` of `node` answers for the project's workers and
    /// weft's own roles (a URL, or `tcp://host:port`), and for a
    /// `SameNetwork` endpoint the
    /// address on the install's network.
    async fn endpoint(&self, node: &ResolvedNode, endpoint: &str) -> anyhow::Result<EndpointAt>;

    /// What `unit`'s containers wrote, one stream per container in the
    /// order written: the last lines of each (`LogsFrom::Tail`), or
    /// exactly the lines after a follower's marks (`LogsFrom::After`).
    /// Each stream carries the mark a follower resumes from, made here
    /// because only the host reads the clock that stamps the lines.
    async fn logs(&self, node: &NodeRef, unit: &str, from: &LogsFrom) -> anyhow::Result<Vec<LogStream>>;
}

/// Fail, naming them, when `now` (what the copy `node` holds) has
/// anything `listed` lacks: [`InfraHost::terminate_listed`]'s rule.
pub fn refuse_unlisted(node: &NodeRef, now: &[Holding], listed: &[Holding]) -> anyhow::Result<()> {
    let unlisted: Vec<String> = now
        .iter()
        .filter(|h| !listed.contains(h))
        .map(|h| format!("{} {}{}", h.kind, h.name, if h.holds_data { " (HOLDS DATA)" } else { "" }))
        .collect();
    anyhow::ensure!(
        unlisted.is_empty(),
        "the copy {} of infra node '{}' now holds what was not on the list it was shown with, so nothing of it was removed: {}",
        node.copy_id,
        node.node,
        unlisted.join(", ")
    );
    Ok(())
}

/// What a host holds: [`InfraHost::copies`]'s answer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeldCopies {
    pub copies: Vec<NodeRef>,
    /// The copies a person kept through a database reset
    /// ([`InfraHost::keep`]): theirs to delete, never weft's.
    pub kept: Vec<NodeRef>,
    /// What is this install's and names no copy that can be read.
    pub unread: Vec<Unread>,
}

/// One thing a host holds for this install that it cannot read as part of
/// a copy, so nothing can be decided about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unread {
    /// What it is, in the platform's word (`machine`, `disk`...).
    pub kind: &'static str,
    /// The platform's name for it.
    pub name: String,
    pub why: String,
}

/// Where one endpoint answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointAt {
    /// For the project's own workers and for weft's own roles.
    pub url: String,
    /// For callers on the install's network, for a `SameNetwork` endpoint.
    pub same_network: Option<String>,
}

#[cfg(any(test, feature = "test-helpers"))]
pub mod fake {
    use super::*;
    use parking_lot::Mutex;
    use std::collections::BTreeMap;

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum HostCall {
        Apply { copy_id: String, unit: String, hash: String },
        Stop { copy_id: String, unit: String },
        Remove { copy_id: String, unit: String },
        Terminate { copy_id: String, keep: Vec<String> },
        Keep { copy_id: String },
    }

    /// Records every call and keeps a plain map of what "runs". An apply
    /// lands a unit `Ready`; a test sets another state with
    /// [`FakeInfraHost::set_state`].
    #[derive(Default)]
    pub struct FakeInfraHost {
        calls: Mutex<Vec<HostCall>>,
        units: Mutex<BTreeMap<(uuid::Uuid, String, String), UnitObservation>>,
        /// The copy each applied copy id belongs to, kept after a
        /// terminate that kept disks (the copy still holds them).
        copies: Mutex<BTreeMap<String, NodeRef>>,
        /// The disks each terminated copy still holds.
        kept: Mutex<BTreeMap<String, Vec<String>>>,
        refuse: Mutex<Option<String>>,
        fail_apply: Mutex<Option<String>>,
        /// What `notes` says of every node.
        notes: Mutex<Vec<String>>,
        /// Copies whose terminate fails (recorded, nothing removed).
        fail_terminate: Mutex<std::collections::BTreeSet<String>>,
        /// Why `copies` fails, when set.
        fail_copies: Mutex<Option<String>>,
        /// What `copies` says it cannot read.
        unread: Mutex<Vec<Unread>>,
        /// The copies marked as kept through a reset.
        marked_kept: Mutex<std::collections::BTreeSet<String>>,
        fail_keep: Mutex<std::collections::BTreeSet<String>>,
        /// Disks a copy gains later: each is held once `holdings` was
        /// asked of its copy that many times.
        growing: Mutex<Vec<(u32, String, String)>>,
        asked_holdings: Mutex<BTreeMap<String, u32>>,
    }

    impl FakeInfraHost {
        pub fn new() -> Self {
            Self::default()
        }
        pub fn calls(&self) -> Vec<HostCall> {
            self.calls.lock().clone()
        }
        /// Set how a unit is doing, as if it ran already (it is added
        /// when absent: a unit the supervisor applied before this fake
        /// existed, from a seeded row).
        pub fn set_state(&self, node: &NodeRef, unit: &str, state: UnitRunState) {
            self.copies.lock().insert(node.copy_id.clone(), node.clone());
            let mut units = self.units.lock();
            let o = units.entry((node.project, node.copy_id.clone(), unit.to_string())).or_insert_with(|| {
                UnitObservation { copy_id:node.copy_id.clone(), unit: unit.into(), hash: String::new(), state: UnitRunState::Ready, restart: None }
            });
            o.state = state;
        }
        /// Forget everything the fake runs for `project`, recording
        /// nothing: a test resetting what the host reports.
        pub fn clear_project(&self, project: uuid::Uuid) {
            self.units.lock().retain(|(p, _, _), _| *p != project);
            self.copies.lock().retain(|_, c| c.project != project);
        }
        /// The disks a terminate left the copy `copy_id` holding.
        pub fn kept_disks(&self, copy_id: &str) -> Vec<String> {
            self.kept.lock().get(copy_id).cloned().unwrap_or_default()
        }
        /// Make the next applies fail with `why`.
        pub fn fail_applies_with(&self, why: Option<&str>) {
            *self.fail_apply.lock() = why.map(str::to_string);
        }
        /// Make the copy `node` hold `disks` and nothing running, as one a
        /// terminate left its disks.
        pub fn hold_disks(&self, node: &NodeRef, disks: &[&str]) {
            self.copies.lock().insert(node.copy_id.clone(), node.clone());
            self.kept.lock().insert(node.copy_id.clone(), disks.iter().map(|d| d.to_string()).collect());
        }
        /// Make every `copies` fail with `why`.
        pub fn fail_copies_with(&self, why: &str) {
            *self.fail_copies.lock() = Some(why.to_string());
        }
        /// Make the copy `node` hold one more disk, `disk`, once
        /// `holdings` was asked of it `listings` times: a disk something
        /// else makes meanwhile.
        pub fn hold_disk_after(&self, listings: u32, node: &NodeRef, disk: &str) {
            self.growing.lock().push((listings, node.copy_id.clone(), disk.to_string()));
        }
        /// Make `copies` say it holds a `kind` named `name` that it cannot
        /// read as part of a copy.
        pub fn hold_unread(&self, kind: &'static str, name: &str, why: &str) {
            self.unread.lock().push(Unread { kind, name: name.to_string(), why: why.to_string() });
        }
        /// Make every terminate of the copy `copy_id` fail.
        pub fn fail_terminates_of(&self, copy_id: &str) {
            self.fail_terminate.lock().insert(copy_id.to_string());
        }
        pub fn fail_keeps_of(&self, copy_id: &str) {
            self.fail_keep.lock().insert(copy_id.to_string());
        }
        /// Make `notes` say `notes` of every node, as a host running
        /// nodes differently from what they ask.
        pub fn note(&self, notes: &[&str]) {
            *self.notes.lock() = notes.iter().map(|n| n.to_string()).collect();
        }
    }

    #[async_trait]
    impl InfraHost for FakeInfraHost {
        fn check(&self, _node: &ResolvedNode) -> Result<(), String> {
            match self.refuse.lock().clone() {
                Some(why) => Err(why),
                None => Ok(()),
            }
        }
        fn notes(&self, _node: &ResolvedNode) -> Vec<String> {
            self.notes.lock().clone()
        }
        async fn apply_unit(&self, node: &ResolvedNode, unit: &str) -> anyhow::Result<()> {
            let hash = node.unit(unit).map(|u| u.hash.clone()).unwrap_or_default();
            self.calls.lock().push(HostCall::Apply { copy_id:node.node.copy_id.clone(), unit: unit.into(), hash: hash.clone() });
            if let Some(why) = self.fail_apply.lock().clone() {
                anyhow::bail!(why);
            }
            self.copies.lock().insert(node.node.copy_id.clone(), node.node.clone());
            // An apply takes a kept copy back.
            self.marked_kept.lock().remove(&node.node.copy_id);
            self.units.lock().insert(
                (node.node.project, node.node.copy_id.clone(), unit.to_string()),
                UnitObservation { copy_id:node.node.copy_id.clone(), unit: unit.into(), hash, state: UnitRunState::Ready, restart: None },
            );
            Ok(())
        }
        async fn stop_unit(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
            self.calls.lock().push(HostCall::Stop { copy_id:node.copy_id.clone(), unit: unit.into() });
            if let Some(o) = self.units.lock().get_mut(&(node.project, node.copy_id.clone(), unit.to_string())) {
                o.state = UnitRunState::Stopped;
            }
            Ok(())
        }
        async fn remove_unit(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
            self.calls.lock().push(HostCall::Remove { copy_id:node.copy_id.clone(), unit: unit.into() });
            self.units.lock().remove(&(node.project, node.copy_id.clone(), unit.to_string()));
            Ok(())
        }
        async fn terminate(&self, node: &NodeRef, keep_disks: &[String]) -> anyhow::Result<()> {
            self.calls.lock().push(HostCall::Terminate { copy_id:node.copy_id.clone(), keep: keep_disks.to_vec() });
            if self.fail_terminate.lock().contains(&node.copy_id) {
                anyhow::bail!("terminating {} failed", node.copy_id);
            }
            self.units.lock().retain(|(p, i, _), _| !(*p == node.project && *i == node.copy_id));
            // A copy that held something keeps the disks it is told to,
            // and with them its place in `copies`.
            let held = self.copies.lock().contains_key(&node.copy_id);
            if keep_disks.is_empty() || !held {
                self.copies.lock().remove(&node.copy_id);
                self.kept.lock().remove(&node.copy_id);
                self.marked_kept.lock().remove(&node.copy_id);
            } else {
                self.kept.lock().insert(node.copy_id.clone(), keep_disks.to_vec());
            }
            Ok(())
        }
        async fn observe(&self, _tenant: &str, project: uuid::Uuid) -> anyhow::Result<Vec<UnitObservation>> {
            Ok(self.units.lock().iter().filter(|((p, _, _), _)| *p == project).map(|(_, o)| o.clone()).collect())
        }
        async fn copies(&self) -> anyhow::Result<HeldCopies> {
            if let Some(why) = self.fail_copies.lock().clone() {
                anyhow::bail!(why);
            }
            let marked = self.marked_kept.lock();
            let (kept, copies) = self.copies.lock().values().cloned().partition(|c: &NodeRef| marked.contains(&c.copy_id));
            Ok(HeldCopies { copies, kept, unread: self.unread.lock().clone() })
        }
        async fn keep(&self, node: &NodeRef) -> anyhow::Result<()> {
            self.calls.lock().push(HostCall::Keep { copy_id: node.copy_id.clone() });
            if self.fail_keep.lock().contains(&node.copy_id) {
                anyhow::bail!("marking {} as kept failed", node.copy_id);
            }
            self.marked_kept.lock().insert(node.copy_id.clone());
            Ok(())
        }
        async fn holdings(&self, node: &NodeRef) -> anyhow::Result<Vec<Holding>> {
            let asked = {
                let mut all = self.asked_holdings.lock();
                let asked = all.entry(node.copy_id.clone()).or_insert(0);
                *asked += 1;
                *asked - 1
            };
            {
                let mut growing = self.growing.lock();
                let mut kept = self.kept.lock();
                for (_, copy, disk) in growing.iter().filter(|(after, copy, _)| *after <= asked && *copy == node.copy_id) {
                    kept.entry(copy.clone()).or_default().push(disk.clone());
                }
                growing.retain(|(after, copy, _)| !(*after <= asked && *copy == node.copy_id));
            }
            let units = self.units.lock();
            let machines = units
                .keys()
                .filter(|(p, c, _)| *p == node.project && *c == node.copy_id)
                .map(|(_, c, u)| Holding { kind: "machine", name: format!("{c}-{u}"), holds_data: false, delete_by_hand: format!("delete-machine {c}-{u}") });
            let kept = self.kept.lock();
            let disks = kept.get(&node.copy_id).into_iter().flatten().map(|d| Holding {
                kind: "disk",
                name: format!("{}-d-{d}", node.copy_id),
                holds_data: true,
                delete_by_hand: format!("delete-disk {}-d-{d}", node.copy_id),
            });
            Ok(machines.chain(disks).collect())
        }
        async fn endpoint(&self, node: &ResolvedNode, endpoint: &str) -> anyhow::Result<EndpointAt> {
            Ok(EndpointAt {
                url: format!("http://{}.{endpoint}.fake", node.node.copy_id),
                same_network: Some(format!("{}.{endpoint}.fake:1", node.node.copy_id)),
            })
        }
        async fn logs(&self, node: &NodeRef, unit: &str, _from: &LogsFrom) -> anyhow::Result<Vec<LogStream>> {
            Ok(vec![LogStream {
                source: "app".into(),
                lines: vec![weft_core::infra::wire::LogLine {
                    at: Default::default(),
                    pipe: weft_core::infra::wire::Pipe::Stdout,
                    text: format!("logs of {} {unit}", node.copy_id),
                }],
                mark: weft_core::infra::wire::LogMark { at: Default::default(), stdout_seen: 1, stderr_seen: 0 },
            }])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unit_state_round_trips() {
        for s in [
            UnitRunState::Starting { step: "pulling".into() },
            UnitRunState::Ready,
            UnitRunState::NotReady { why: "probe".into() },
            UnitRunState::Stopped,
            UnitRunState::Failed { why: "exit 1".into() },
        ] {
            let v = serde_json::to_value(&s).unwrap();
            assert_eq!(serde_json::from_value::<UnitRunState>(v).unwrap(), s);
        }
    }
}
