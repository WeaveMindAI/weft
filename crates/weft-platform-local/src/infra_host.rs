//! Infra units on the local Docker daemon. A unit that runs a process
//! instead of containers is `process_units`'; a local install's host
//! routes each unit to the one that runs it (`machine_host`).
//!
//! A unit is a small group of containers sharing one network, the way
//! they would share one machine. The network belongs to the unit's agent
//! (`weft-runtime unit-agent`, see `weft_platform_traits::unit_agent`),
//! which starts first and holds it; every container of the unit joins it,
//! so they reach each other on `127.0.0.1`, and the agent answers the
//! unit's readiness checks from inside it. The agent's container is on
//! the install's Docker network under the unit's name, which is how
//! another unit reaches the unit's ports; a project's worker, a process on
//! the machine, reaches them where the agent publishes them (`Publish`):
//! on a laptop, at the host port the install keeps for each
//! (`kept_ports`), so a container made again, or brought back by Docker,
//! answers where it did.
//!
//! Every name carries the install on a laptop, where installs share one
//! Docker daemon (`infra_names`).
//!
//! Disks are Docker volumes named after the copy, kept across stop and
//! upgrade and removed by terminate (except those the node keeps on
//! terminate, which carry the copy's labels, so the copy still shows in
//! `copies` until the sweep of copies gone for good deletes them). Starting a unit that is not running
//! builds it again from its spec (containers are disposable; only disks
//! carry state), which is also what empties its scratch space.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use weft_core::infra::{
    Container, EndpointTarget, Expose, Image, NodeRef, ProbeKind, ResolvedNode, ResolvedUnit, VolumeKind,
};
use weft_core::infra::wire::{LogLine, LogMark, LogStream, LogsFrom, Pipe};
use weft_platform_traits::unit_agent::{ProbeAnswer, ProbeRequest, PROBE_PATH};
use weft_core::ports::UNIT_AGENT;
use weft_platform_traits::{EndpointAt, HeldCopies, Holding, InfraHost, RestartCause, UnitObservation, UnitRestart, UnitRunState, Unread};

use crate::docker::{self, labels, roles, ContainerRow, Docker};
use crate::infra_names::{self, DiskLook, DiskPlan};
use crate::kept_ports::{KeptPorts, UnitPort};

/// Which part of a unit a container is.
const PART: &str = "weft.part";
const PART_AGENT: &str = "agent";
const PART_APP: &str = "app";
/// The short-lived container that hands a unit's volumes to its group
/// before anything else starts (`own_args`).
const PART_OWN: &str = "own";
/// On a volume: its name in the spec, and whether it is a disk.
const VOLUME: &str = "weft.volume";
const VOLUME_KIND: &str = "weft.volume-kind";

#[derive(Clone)]
pub struct LocalInfraHostConfig {
    /// The image the unit agent runs from (the install's `weft-runtime`).
    pub agent_image: String,
    /// Where an environment file is written for the moment it takes to
    /// start a container (values stay off the command line).
    pub scratch_dir: PathBuf,
    /// How this machine hands a container its GPUs, if it has any.
    pub gpu: GpuAccess,
    /// What backs a unit's disks.
    pub disks: DiskBacking,
    /// Which of a unit's ports are published on the machine.
    pub publish: Publish,
    /// The install these units belong to.
    pub install: weft_core::infra::Install,
    /// Whether other installs share this Docker daemon, and so whether
    /// every name carries the install (`infra_names::Names`).
    pub names: infra_names::Names,
    /// How each unit's agent reaches the broker, to pass on what the
    /// unit's containers push (`weft_platform_traits::unit_agent::VALUES_PATH`).
    pub agent_broker: AgentBroker,
}

/// Where a unit's agent reaches the broker, and as whom.
#[derive(Clone)]
pub struct AgentBroker {
    /// The broker's address as a container sees it.
    pub url: String,
    pub identity: AgentIdentity,
}

/// Who a unit's agent is to the broker: always its own copy
/// (`Principal::InfraCopy`), proven one of two ways.
#[derive(Clone)]
pub enum AgentIdentity {
    /// The install's key signs each agent a token naming its copy (a
    /// laptop).
    Minted(std::sync::Arc<crate::LocalIdentity>),
    /// The agent asks the machine it runs on, whose token names the
    /// machine and so the copy it runs (a cloud machine).
    Machine,
}

/// A unit agent's broker token never expires on its own: the agent's
/// container is the credential's life, like a local worker's process.
const AGENT_TOKEN_LIFE_SECS: i64 = 100 * 365 * 24 * 3600;

impl AgentBroker {
    /// What the agent of a unit of `node` is started with.
    fn env(&self, node: &NodeRef) -> Vec<(&'static str, String)> {
        use weft_platform_traits::unit_agent::{AGENT_BROKER_URL_ENV, AGENT_IDENTITY_ENV};
        let identity = match &self.identity {
            AgentIdentity::Minted(key) => {
                let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("system clock past UNIX_EPOCH").as_secs() as i64;
                let principal = weft_process::Principal::InfraCopy { tenant: node.tenant.clone(), project: node.project, copy_id: node.copy_id.clone() };
                weft_process::ProcessIdentity::Token(key.mint(principal, now + AGENT_TOKEN_LIFE_SECS)).to_env()
            }
            AgentIdentity::Machine => weft_process::ProcessIdentity::GcpMetadata.to_env(),
        };
        vec![(AGENT_BROKER_URL_ENV, self.url.clone()), (AGENT_IDENTITY_ENV, identity)]
    }
}

/// How a container reaches the machine's GPUs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GpuAccess {
    /// The machine has none.
    None,
    /// Docker's NVIDIA runtime (`--gpus all`).
    DockerGpus,
    /// The driver Container-Optimized OS installs (`cos-extensions install
    /// gpu`): its libraries and device nodes are handed in by hand.
    CosDriver,
}

/// What a unit's disks are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiskBacking {
    /// Docker volumes named after the copy (a laptop).
    Volumes,
    /// Directories under this one, one per disk, each a disk the machine
    /// mounted there (a cloud machine with persistent disks attached).
    MountedUnder(PathBuf),
}

/// Which ports of a unit the machine publishes.
#[derive(Clone, Debug)]
pub enum Publish {
    /// Every port, on loopback at the port the install keeps for it (a
    /// laptop): weft's runtime and the project's workers are processes on
    /// the machine, off the Docker network, and they reach the unit here.
    /// Another program of this machine's can reach a loopback port too,
    /// which is why a unit's own credentials (a database password) guard
    /// it.
    Loopback(Arc<KeptPorts>),
    /// Every port of every container, on every interface at the same
    /// number (a cloud machine running one unit: the workers and the
    /// install's network reach the unit at the machine's address, and the
    /// network's firewall keeps the internet out).
    AllPorts,
}

pub struct LocalInfraHost {
    docker: Arc<dyn Docker>,
    http: reqwest::Client,
    cfg: LocalInfraHostConfig,
    /// What this host keeps about each app container between looks, by
    /// container name. An entry goes when a look at its project no longer
    /// finds its container.
    kept: parking_lot::Mutex<HashMap<String, Kept>>,
}

/// What [`LocalInfraHost`] keeps about one app container between looks.
#[derive(Debug, Clone)]
struct Kept {
    /// The project whose looks list it: only a look at that project can
    /// tell the container is gone.
    project: uuid::Uuid,
    /// Consecutive failed liveness checks.
    liveness_failures: u32,
    /// Why it last stopped, by when it stopped: read once
    /// (`docker::stop_cause`, or the container's own state while it waits
    /// to restart) and kept, since Docker forgets it once the container
    /// runs again.
    stop: Option<(chrono::DateTime<chrono::Utc>, RestartCause)>,
    /// The latest out-of-memory kill of a process inside it while it ran
    /// on: Docker's `oom` events forget, so it is kept.
    kill: Option<KillInside>,
}

impl Kept {
    fn of(project: uuid::Uuid) -> Self {
        Self { project, liveness_failures: 0, stop: None, kill: None }
    }
}

/// A process inside a container killed for memory while the container
/// itself ran on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KillInside {
    /// When the container's run it happened in started: a new run is a
    /// new count.
    run_started: chrono::DateTime<chrono::Utc>,
    at: chrono::DateTime<chrono::Utc>,
}

impl LocalInfraHost {
    /// Whether every container of `unit` (its agent and each of its own)
    /// runs, all of them the version `node` asks for: the unit is up as
    /// asked, so applying it again changes nothing. A unit half built (an
    /// apply that failed after its agent started) is not.
    pub async fn runs_whole(&self, node: &ResolvedNode, unit: &str) -> anyhow::Result<bool> {
        let resolved = Self::unit(node, unit)?;
        let rows = self.unit_containers(&node.node, unit).await?;
        Ok(rows.len() == resolved.unit.containers.len() + 1
            && !under_old_names(&self.cfg, &rows)
            && rows.iter().all(|c| c.label(labels::UNIT_HASH) == Some(resolved.hash.as_str()) && c.state == "running"))
    }

    pub fn new(docker: Arc<dyn Docker>, cfg: LocalInfraHostConfig) -> Self {
        Self {
            docker,
            http: weft_core::net::http_client().build().expect("reqwest client"),
            cfg,
            kept: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    /// `DockerGpus` when this machine's Docker offers the NVIDIA runtime,
    /// `None` otherwise.
    pub async fn detect_gpu(docker: &dyn Docker) -> anyhow::Result<GpuAccess> {
        let out = docker::run(docker, vec!["info".into(), "--format".into(), "{{json .Runtimes}}".into()]).await?;
        Ok(if out.contains("\"nvidia\"") { GpuAccess::DockerGpus } else { GpuAccess::None })
    }

    /// Refuse, before anything starts, a unit this host cannot run: a
    /// container's memory cap it cannot read, a GPU this machine's Docker
    /// has none of, or a process (`weft_core::infra::Process`), which runs
    /// on the machine weft runs on and never in a container: on a local
    /// install `ProcessUnits` runs it, and a cloud machine, whose units
    /// this host runs too, has none.
    pub fn check_unit(&self, node: &ResolvedNode, u: &ResolvedUnit) -> Result<(), String> {
        if u.unit.process.is_some() {
            return Err(format!(
                "unit '{}' of '{}' runs a process, which runs on the machine weft runs on and never in a container; \
                 only a local install runs one",
                u.unit.name, node.node.node
            ));
        }
        for c in u.unit.init_containers.iter().chain(&u.unit.containers) {
            memory_cap(c).map_err(|why| format!("unit '{}' of '{}': {why}", u.unit.name, node.node.node))?;
        }
        if u.unit.machine.gpu.is_some() && self.cfg.gpu == GpuAccess::None {
            return Err(format!(
                "unit '{}' of '{}' asks for a GPU, and this machine's Docker has none (no NVIDIA runtime); \
                 install the NVIDIA container toolkit and restart weft (`weft daemon restart`; weft \
                 looks for the runtime when it starts), or remove the unit's machine.gpu",
                u.unit.name, node.node.node
            ));
        }
        Ok(())
    }

    fn unit<'a>(node: &'a ResolvedNode, unit: &str) -> anyhow::Result<&'a ResolvedUnit> {
        node.unit(unit).ok_or_else(|| anyhow::anyhow!("node '{}' declares no unit '{unit}'", node.node.node))
    }

    async fn unit_containers(&self, node: &NodeRef, unit: &str) -> anyhow::Result<Vec<ContainerRow>> {
        docker::containers(
            self.docker.as_ref(),
            self.cfg.install.label_value(),
            &[(labels::ROLE, roles::INFRA), (labels::COPY, &node.copy_id), (labels::UNIT, unit)],
        )
        .await
    }

    /// Every container this install runs for the copy `node`, by name.
    async fn copy_containers(&self, node: &NodeRef) -> anyhow::Result<Vec<String>> {
        Ok(docker::containers(self.docker.as_ref(), self.cfg.install.label_value(), &[(labels::ROLE, roles::INFRA), (labels::COPY, &node.copy_id)])
            .await?
            .into_iter()
            .map(|c| c.name)
            .collect())
    }

    /// Every volume this install holds for the copy `node`, with its
    /// labels.
    async fn copy_volumes(&self, node: &NodeRef) -> anyhow::Result<Vec<(String, BTreeMap<String, String>)>> {
        self.volumes(&[(labels::COPY, &node.copy_id)]).await
    }

    async fn remove_unit_containers(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
        let names: Vec<String> = self.unit_containers(node, unit).await?.into_iter().map(|c| c.name).collect();
        docker::remove_containers(self.docker.as_ref(), &names).await
    }

    async fn volumes(&self, filter: &[(&str, &str)]) -> anyhow::Result<Vec<(String, BTreeMap<String, String>)>> {
        let mut ours = vec![(labels::INSTALL, self.cfg.install.label_value())];
        ours.extend_from_slice(filter);
        docker::everyones_volumes(self.docker.as_ref(), &ours).await
    }

    async fn remove_volumes(&self, names: &[String]) -> anyhow::Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let mut args = vec!["volume".to_string(), "rm".into(), "--force".into()];
        args.extend(names.iter().cloned());
        docker::run(self.docker.as_ref(), args).await.map(|_| ())
    }

    /// Build the unit from its spec: disks, fresh scratch space, the
    /// agent, the init containers one after another, then the containers.
    async fn create(&self, node: &ResolvedNode, unit: &ResolvedUnit) -> anyhow::Result<()> {
        let r = &node.node;
        let name = &unit.unit.name;
        docker::ensure_network(self.docker.as_ref()).await?;

        let mounted = mounted_volumes(unit);
        let mut scratch = Vec::new();
        let mut disks = Vec::new();
        for v in node.spec.volumes.iter().filter(|v| mounted.contains(v.name.as_str())) {
            match &v.kind {
                VolumeKind::Disk { .. } => match &self.cfg.disks {
                    // Planned before this install's containers go: the
                    // ones from before names carried the install are what
                    // says this install ran the copy on an old disk.
                    DiskBacking::Volumes => disks.push((v.name.as_str(), self.plan_disk(r, &v.name).await?)),
                    DiskBacking::MountedUnder(root) => {
                        let at = root.join(&v.name);
                        anyhow::ensure!(at.is_dir(), "the disk '{}' of '{}' is not mounted at {}", v.name, r.node, at.display());
                    }
                },
                VolumeKind::Scratch { .. } => scratch.push(scratch_volume(&self.cfg, r, name, &v.name)),
            }
        }
        self.remove_unit_containers(r, name).await?;
        for (volume, plan) in disks {
            self.make_disk(r, name, volume, plan).await?;
        }
        // A unit's scratch space is fresh on every start, and only the
        // unit's own containers ever mount it, all removed just above: a
        // container still holding it is a leftover of an earlier start,
        // and would keep it in use, failing this start and every next one.
        for volume in &scratch {
            let holders: Vec<String> = docker::containers_using(self.docker.as_ref(), volume).await?.into_iter().map(|c| c.name).collect();
            docker::remove_containers(self.docker.as_ref(), &holders).await?;
        }
        self.remove_volumes(&scratch).await?;
        for v in node.spec.volumes.iter().filter(|v| mounted.contains(v.name.as_str())) {
            if matches!(v.kind, VolumeKind::Scratch { .. }) {
                docker::run(self.docker.as_ref(), volume_create_args(&self.cfg, r, name, &v.name, false)).await?;
            }
        }
        if let Some(gid) = unit.unit.fs_group {
            let owned: Vec<String> = mounted.iter().map(|v| volume_name(&self.cfg, node, name, v)).collect();
            docker::run(self.docker.as_ref(), own_args(&self.cfg, r, name, gid, &owned)).await?;
        }

        let published = self.published(r, unit)?;
        let env_file = self.write_env_file(&format!("{}-agent", agent_name(&self.cfg, r, name)), &self.cfg.agent_broker.env(r))?;
        let args = agent_args(node, unit, &env_file, &self.cfg, &published);
        let started = self.docker.exec(&args).await;
        let _ = std::fs::remove_file(&env_file);
        let started = started.map_err(|e| e.context(format!("start the agent of unit '{name}' of '{}'", r.node)))?;
        if !started.success() {
            if let Some((port, host)) = taken_port(&started.stderr, &self.cfg.publish, &published) {
                anyhow::bail!("{}", crate::kept_ports::taken_by_another_program(r, name, &UnitPort::Container(port), host));
            }
            return Err(started.ok(&args).expect_err("a call that did not succeed is an error").context(format!("start the agent of unit '{name}' of '{}'", r.node)));
        }
        for c in &unit.unit.init_containers {
            let env_file = self.env_file(r, name, c)?;
            let args = container_args(node, unit, c, &env_file, ContainerRun::Init, &self.cfg);
            let out = match args {
                Ok(args) => self.docker.exec(&args).await,
                Err(e) => Err(e),
            };
            let _ = std::fs::remove_file(&env_file);
            let out = out?;
            if !out.success() {
                anyhow::bail!(
                    "unit '{name}' of '{}': init container '{}' failed ({}):\n{}{}",
                    r.node,
                    c.name,
                    out.code,
                    out.stdout,
                    out.stderr
                );
            }
        }
        for c in &unit.unit.containers {
            let env_file = self.env_file(r, name, c)?;
            let started = match container_args(node, unit, c, &env_file, ContainerRun::App, &self.cfg) {
                Ok(args) => docker::run(self.docker.as_ref(), args).await,
                Err(e) => Err(e),
            };
            let _ = std::fs::remove_file(&env_file);
            started.map_err(|e| e.context(format!("start container '{}' of unit '{name}' of '{}'", c.name, r.node)))?;
        }
        Ok(())
    }

    /// The host port the agent of `unit` of `node`'s copy publishes each
    /// of the unit's ports at, by its number in the unit: the port the
    /// install keeps for it on a laptop, the same number on a cloud
    /// machine.
    fn published(&self, node: &NodeRef, unit: &ResolvedUnit) -> anyhow::Result<BTreeMap<u16, u16>> {
        let ports = all_ports(unit);
        let Publish::Loopback(kept) = &self.cfg.publish else { return Ok(ports.into_iter().map(|p| (p, p)).collect()) };
        let wanted: Vec<UnitPort> = ports.into_iter().map(UnitPort::Container).collect();
        Ok(kept
            .keep(node, &unit.unit.name, &wanted)?
            .into_iter()
            .filter_map(|(port, host)| match port {
                UnitPort::Container(number) => Some((number, host)),
                UnitPort::Process(_) => None,
            })
            .collect())
    }

    /// What to do with the disk `volume` of `node`'s copy, from what the
    /// daemon shows (`infra_names::plan_disk`). Only a daemon other
    /// installs share has disks named before names carried the install.
    async fn plan_disk(&self, node: &NodeRef, volume: &str) -> anyhow::Result<DiskPlan> {
        let infra_names::Names::PerInstall { claims } = &self.cfg.names else { return Ok(DiskPlan::Fresh) };
        let d = self.docker.as_ref();
        let owner = |l: BTreeMap<String, String>| l.get(labels::INSTALL).cloned();
        let new_name = disk_volume(&self.cfg, node, volume);
        let old_name = infra_names::old_disk(node, volume);
        let copy = [(labels::COPY, node.copy_id.as_str())];
        let mut holders = std::collections::BTreeSet::new();
        let containers = docker::everyones_containers(d, &copy).await?.into_iter().map(|r| (r.name, r.labels));
        for (name, l) in containers.chain(docker::everyones_volumes(d, &copy).await?) {
            if name != old_name && infra_names::is_old_name(node, &name) {
                holders.extend(owner(l));
            }
        }
        let look = DiskLook {
            install: self.cfg.install.label_value().to_string(),
            new: docker::volume_labels(d, &new_name).await?.map(owner),
            old: docker::volume_labels(d, &old_name).await?.map(owner),
            holders,
            claimed_by: crate::disk_claims::claimed_by(claims, &old_name)?,
            new_name,
            old_name,
        };
        Ok(infra_names::plan_disk(&look))
    }

    /// Carry out `plan` for the disk `volume` of `node`'s copy, once the
    /// unit's own containers are gone.
    async fn make_disk(&self, node: &NodeRef, unit: &str, volume: &str, plan: DiskPlan) -> anyhow::Result<()> {
        let d = self.docker.as_ref();
        let create = volume_create_args(&self.cfg, node, unit, volume, true);
        match plan {
            DiskPlan::Fresh => docker::run(d, create).await.map(|_| ()),
            DiskPlan::Keep => Ok(()),
            DiskPlan::Refuse(why) => anyhow::bail!("disk '{volume}' of '{}': {why}", node.node),
            DiskPlan::CarryOver => {
                let old = infra_names::old_disk(node, volume);
                let new = disk_volume(&self.cfg, node, volume);
                // This unit's containers of this install are gone, but
                // another unit of this install, or another install that ran
                // the copy before a `take-disk` gave the disk to this one,
                // may still mount it: say whose, since only that install
                // can stop them.
                let users = docker::containers_using(d, &old).await?;
                if !users.is_empty() {
                    let mine = self.cfg.install.label_value();
                    let held: Vec<String> = users
                        .iter()
                        .map(|c| match c.label(labels::INSTALL) {
                            Some(install) if install == mine => format!("{} (this install: run `weft infra stop`, then `weft infra start`)", c.name),
                            Some(install) => format!("{} (install '{install}': run `WEFT_INSTALL={install} weft infra stop` there)", c.name),
                            None => format!("{} (no install: remove it with `docker rm -f {}`)", c.name, c.name),
                        })
                        .collect();
                    anyhow::bail!(
                        "disk '{volume}' of '{}': the volume {old} is still mounted, so it cannot be carried over to {new} \
                         yet. Stop what mounts it, then start this infra again: {}",
                        node.node,
                        held.join("; ")
                    );
                }
                // One there already is a carry-over cut short: start it over.
                self.remove_volumes(std::slice::from_ref(&new)).await?;
                docker::run(d, create).await?;
                let mut l = base_labels(&self.cfg.install, node, unit);
                l.insert(PART, PART_OWN.to_string());
                let mut copy = vec!["run".to_string(), "--rm".into(), "--name".into(), format!("{}.carry", agent_name(&self.cfg, node, unit))];
                copy.extend(docker::label_args(&l));
                copy.extend([
                    "--volume".into(),
                    format!("{old}:/from:ro"),
                    "--volume".into(),
                    format!("{new}:/to"),
                    "--entrypoint".into(),
                    "sh".into(),
                    self.cfg.agent_image.clone(),
                    "-c".into(),
                    "cp -a /from/. /to/".into(),
                ]);
                docker::run(d, copy)
                    .await
                    .map_err(|e| e.context(format!("copy the disk volume {old} into {new} (nothing was removed; starting the infra again tries again)")))?;
                self.remove_volumes(std::slice::from_ref(&old)).await?;
                let infra_names::Names::PerInstall { claims } = &self.cfg.names else { return Ok(()) };
                crate::disk_claims::release(claims, &old)
            }
        }
    }

    /// A container's environment: what its spec sets, and where it pushes
    /// the values that changed (`weft_core::infra::VALUES_URL_ENV`, the
    /// agent it shares a network with).
    fn env_file(&self, node: &NodeRef, unit: &str, c: &Container) -> anyhow::Result<PathBuf> {
        let mut vars: Vec<(&str, String)> = c.env.iter().map(|e| (e.name.as_str(), e.value.clone())).collect();
        vars.push((
            weft_core::infra::VALUES_URL_ENV,
            format!("http://127.0.0.1:{UNIT_AGENT}{}", weft_platform_traits::unit_agent::VALUES_PATH),
        ));
        self.write_env_file(&container_name(&self.cfg, node, unit, &c.name), &vars)
    }

    /// An environment file for the container `name`, readable by this
    /// process only.
    fn write_env_file(&self, name: &str, vars: &[(&str, String)]) -> anyhow::Result<PathBuf> {
        use std::io::Write as _;
        std::fs::create_dir_all(&self.cfg.scratch_dir)?;
        let path = self.cfg.scratch_dir.join(format!("{name}.env"));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        let mut file = opts.open(&path).map_err(|e| anyhow::anyhow!("write {}: {e}", path.display()))?;
        for (var, value) in vars {
            anyhow::ensure!(
                !value.contains('\n'),
                "the environment variable {var} of container '{name}' holds a line break, which Docker cannot pass"
            );
            writeln!(file, "{var}={value}")?;
        }
        Ok(path)
    }

    /// The agent's address, published on loopback.
    async fn agent_url(&self, agent: &str) -> anyhow::Result<String> {
        let printed = docker::run(self.docker.as_ref(), vec!["port".into(), agent.into(), format!("{UNIT_AGENT}/tcp")]).await?;
        loopback(&printed)
            .map(|a| format!("http://{a}"))
            .ok_or_else(|| anyhow::anyhow!("the agent {agent} publishes no loopback port: {printed:?}"))
    }

    /// Run one check of `container`: an exec inside it, or a network
    /// check through the unit's agent.
    async fn probe(&self, agent_url: &str, container: &str, probe: &weft_core::infra::Probe) -> anyhow::Result<ProbeAnswer> {
        match &probe.kind {
            ProbeKind::Exec { command } => {
                let mut args = vec!["exec".to_string(), container.to_string()];
                args.extend(command.iter().cloned());
                let out = self.docker.exec(&args).await?;
                Ok(ProbeAnswer {
                    ok: out.success(),
                    why: (!out.success()).then(|| format!("`{}` exited {}", command.join(" "), out.code)),
                })
            }
            kind => {
                let req = ProbeRequest { probe: kind.clone(), timeout_seconds: probe.timeout_seconds };
                let resp = self
                    .http
                    .post(format!("{agent_url}{PROBE_PATH}"))
                    .timeout(Duration::from_secs(u64::from(probe.timeout_seconds) + 5))
                    .json(&req)
                    .send()
                    .await?
                    .error_for_status()?;
                Ok(resp.json().await?)
            }
        }
    }

    /// How one unit is doing; `probes` are its containers' checks, by
    /// container.
    async fn unit_state(&self, project: uuid::Uuid, probes: &HashMap<String, Probes>, rows: &[ContainerRow]) -> anyhow::Result<UnitRunState> {
        let agent = rows.iter().find(|c| c.label(PART) == Some(PART_AGENT));
        let apps: Vec<&ContainerRow> = rows.iter().filter(|c| c.label(PART) == Some(PART_APP)).collect();
        let Some(agent) = agent else {
            return Ok(UnitRunState::Failed { why: "its agent container is gone".into() });
        };
        if agent.state != "running" {
            return Ok(UnitRunState::Stopped);
        }
        if let Some(c) = apps.iter().find(|c| c.state == "restarting") {
            return Ok(UnitRunState::NotReady { why: format!("container {} keeps restarting", container_short(c)) });
        }
        if let Some(c) = apps.iter().find(|c| c.state != "running") {
            return Ok(match c.state.as_str() {
                "created" => UnitRunState::Starting { step: format!("container {} is starting", container_short(c)) },
                other => UnitRunState::Failed { why: format!("container {} is {other}", container_short(c)) },
            });
        }
        let agent_url = self.agent_url(&agent.name).await?;
        for c in &apps {
            let short = container_short(c);
            let Some((readiness, liveness)) = probes.get(short) else { continue };
            if let Some(live) = liveness {
                let answer = self.probe(&agent_url, &c.name, live).await?;
                let restart = {
                    let mut kept = self.kept.lock();
                    let n = &mut kept.entry(c.name.clone()).or_insert_with(|| Kept::of(project)).liveness_failures;
                    *n = if answer.ok { 0 } else { *n + 1 };
                    let due = *n >= live.failure_threshold.max(1);
                    if due {
                        *n = 0;
                    }
                    due
                };
                if restart {
                    tracing::warn!(target: "weft_platform_local::infra", container = %c.name, "liveness check keeps failing; restarting it");
                    docker::run(self.docker.as_ref(), vec!["restart".into(), c.name.clone()]).await?;
                    return Ok(UnitRunState::NotReady { why: format!("container {short} failed its liveness check and was restarted") });
                }
            }
            if let Some(ready) = readiness {
                let answer = self.probe(&agent_url, &c.name, ready).await?;
                if !answer.ok {
                    let started = docker::started_at(self.docker.as_ref(), &c.name).await?;
                    let now = docker::daemon_now(self.docker.as_ref()).await?;
                    let why = answer.why.unwrap_or_else(|| "not ready".into());
                    return Ok(readiness_failed(short, &why, now.signed_duration_since(started), ready));
                }
            }
        }
        Ok(UnitRunState::Ready)
    }
}

/// On an app container: its checks (`encode_probes`), so an observation
/// after a restart of this process still knows them.
const PROBES: &str = "weft.probes";

/// How long after it starts a container may fail its readiness check
/// and still count as starting: the wait its probe asks before the first
/// check, then one period per failure it tolerates.
fn startup_window(probe: &weft_core::infra::Probe) -> chrono::TimeDelta {
    let seconds = u64::from(probe.initial_delay_seconds) + u64::from(probe.period_seconds) * u64::from(probe.failure_threshold.max(1));
    // Two u32 settings multiplied can pass what a duration holds; a
    // window that long is a container never declared stuck, so it is
    // the longest duration rather than a panic.
    i64::try_from(seconds).ok().and_then(chrono::TimeDelta::try_seconds).unwrap_or(chrono::TimeDelta::MAX)
}

/// What a running container whose readiness check failed with `why` is
/// doing, `up` after it started: still starting inside its
/// [`startup_window`], otherwise not ready, with why.
fn readiness_failed(short: &str, why: &str, up: chrono::TimeDelta, probe: &weft_core::infra::Probe) -> UnitRunState {
    if up < startup_window(probe) {
        UnitRunState::Starting { step: format!("container {short} has not answered its health check yet") }
    } else {
        UnitRunState::NotReady { why: format!("container {short}: {why}") }
    }
}

impl LocalInfraHost {
    /// The latest restart of the unit of `project` whose containers are
    /// `rows`, from how its app containers last stopped (`stops`, any
    /// unit's) and from the processes inside them killed for memory while
    /// they ran on (`kills`, any unit's, see [`Self::kills_inside`]).
    async fn restart(
        &self,
        project: uuid::Uuid,
        rows: &[ContainerRow],
        stops: &[docker::ContainerStop],
        kills: &HashMap<String, chrono::DateTime<chrono::Utc>>,
    ) -> anyhow::Result<Option<UnitRestart>> {
        let ours: Vec<(&str, &docker::ContainerStop)> = stops
            .iter()
            .filter_map(|s| {
                let row = rows.iter().find(|r| r.name == s.name && r.label(PART) == Some(PART_APP))?;
                Some((container_short(row), s))
            })
            .collect();
        let mut latest: Option<(chrono::DateTime<chrono::Utc>, UnitRestart)> = None;
        if let Some((short, stop, at)) = latest_restart(ours.iter().copied()) {
            let known = self.kept.lock().get(&stop.name).and_then(|k| k.stop.clone()).filter(|(when, _)| *when == at).map(|(_, cause)| cause);
            let cause = match (known, cause_in_state(stop)) {
                (Some(cause), _) | (None, Some(cause)) => cause,
                (None, None) => docker::stop_cause(self.docker.as_ref(), &stop.name, at).await?,
            };
            self.kept.lock().entry(stop.name.clone()).or_insert_with(|| Kept::of(project)).stop = Some((at, cause.clone()));
            latest = Some((at, UnitRestart { container: short.to_string(), stopped_at_unix: at.timestamp(), cause, count: stop.restart_count }));
        }
        // A process inside a container killed for memory while the
        // container ran on (Postgres restarting its backends in place, every
        // connection dropped) is a restart too, and the one a capped
        // container meets most: the kernel kills the largest process, rarely
        // the container's first.
        for (short, stop) in ours {
            let Some(&at) = kills.get(&stop.name) else { continue };
            if latest.as_ref().is_none_or(|(when, _)| at > *when) {
                let cause = RestartCause::OutOfMemory;
                latest = Some((at, UnitRestart { container: short.to_string(), stopped_at_unix: at.timestamp(), cause, count: stop.restart_count }));
            }
        }
        Ok(latest.map(|(_, r)| r))
    }

    /// For each container of `stops` a process inside which was killed for
    /// memory while the container ran on, in its current run, when the
    /// latest such kill happened. Docker's own state says only whether one
    /// was (its `OOMKilled`, true for the rest of the run after the first
    /// kill, with no count or time), so a second kill in the same run shows
    /// only in Docker's events. While any container of the project is so
    /// flagged, each look therefore costs two more local Docker calls for
    /// the whole project, however many containers are flagged: one
    /// `docker info` (the daemon's clock) and one `docker events` read from
    /// the earliest kill not yet seen. A look at a project none of whose
    /// containers is flagged makes neither.
    async fn kills_inside(&self, project: uuid::Uuid, stops: &[docker::ContainerStop]) -> anyhow::Result<HashMap<String, chrono::DateTime<chrono::Utc>>> {
        let mut flagged = Vec::new();
        for stop in stops {
            let Some(run_started) = kill_inside_run(stop)? else { continue };
            let kept = self.kept.lock().get(&stop.name).and_then(|k| k.kill).filter(|k| k.run_started == run_started);
            let since = kept.map_or(run_started, |k| k.at + chrono::TimeDelta::nanoseconds(1));
            flagged.push((stop.name.as_str(), run_started, kept, since));
        }
        let Some(since) = flagged.iter().map(|(_, _, _, since)| *since).min() else { return Ok(HashMap::new()) };
        let now = docker::daemon_now(self.docker.as_ref()).await?;
        let names: Vec<&str> = flagged.iter().map(|(name, ..)| *name).collect();
        let found = docker::oom_kills(self.docker.as_ref(), &names, since, now).await?;
        let mut out = HashMap::with_capacity(flagged.len());
        for (name, run_started, kept, since) in flagged {
            // The read began at the earliest container's mark: a kill of
            // this one before its own mark is one already kept.
            let latest = found.iter().filter(|(n, at)| n == name && *at >= since).map(|(_, at)| *at).max();
            // A kill Docker's events no longer hold (it keeps only its
            // latest, daemon-wide), before this host saw it, is not
            // reported: named by when the host looked, it would read as a
            // new kill after every restart of this host.
            let Some(at) = latest.or(kept.map(|k| k.at)) else { continue };
            self.kept.lock().entry(name.to_string()).or_insert_with(|| Kept::of(project)).kill = Some(KillInside { run_started, at });
            out.insert(name.to_string(), at);
        }
        Ok(out)
    }

    /// Forget what is kept about the containers of `project` a look no
    /// longer lists (`listed`, every container of it the look found).
    fn forget_gone(&self, project: uuid::Uuid, listed: &HashSet<&str>) {
        self.kept.lock().retain(|name, k| k.project != project || listed.contains(name.as_str()));
    }
}

/// The run `stop`'s container is in when a process inside it was killed
/// for memory during that run while the container ran on: Docker's
/// `OOMKilled` on a running container, which a new start clears.
fn kill_inside_run(stop: &docker::ContainerStop) -> anyhow::Result<Option<chrono::DateTime<chrono::Utc>>> {
    if stop.status != "running" || !stop.oom_killed {
        return Ok(None);
    }
    stop.started_at
        .map(Some)
        .ok_or_else(|| anyhow::anyhow!("`docker inspect` says container '{}' runs but never started", stop.name))
}

/// Of a unit's app containers (each by its name in the unit), the one
/// Docker brought back (or is bringing back) whose stop is the latest,
/// and when it stopped. One that is down and stays down (weft stopped it,
/// keeping the count Docker had) was not brought back.
fn latest_restart<'a>(
    containers: impl Iterator<Item = (&'a str, &'a docker::ContainerStop)>,
) -> Option<(&'a str, &'a docker::ContainerStop, chrono::DateTime<chrono::Utc>)> {
    containers
        .filter(|(_, s)| s.restart_count > 0 && matches!(s.status.as_str(), "running" | "restarting"))
        .filter_map(|(short, s)| Some((short, s, s.finished_at?)))
        .max_by_key(|(_, _, at)| *at)
}

/// Why `stop` happened, while the container's own state still says:
/// between the stop and the restart. Once it runs again Docker has
/// cleared it, and only its events tell (`docker::stop_cause`). Killed
/// for memory only when its main process was killed outright: `OOMKilled`
/// alone also says a process inside it was killed earlier in the run.
fn cause_in_state(stop: &docker::ContainerStop) -> Option<RestartCause> {
    match stop.status.as_str() {
        "running" => None,
        _ if stop.oom_killed && stop.exit_code == docker::KILLED => Some(RestartCause::OutOfMemory),
        _ => Some(RestartCause::Exited { code: stop.exit_code }),
    }
}

fn container_short(c: &ContainerRow) -> &str {
    c.label("weft.container").unwrap_or(&c.name)
}

/// `docker logs --timestamps` output, the container's stdout and stderr
/// merged back into the order they were written (docker hands them back
/// on its own two streams), each line tagged with its pipe. Every line
/// starts with its RFC 3339 instant; one that does not is a docker we do
/// not understand, and says so.
fn timestamped_lines(stdout: &str, stderr: &str) -> anyhow::Result<Vec<LogLine>> {
    let mut lines = Vec::new();
    for (pipe, raw) in stdout.lines().map(|l| (Pipe::Stdout, l)).chain(stderr.lines().map(|l| (Pipe::Stderr, l))) {
        let (at, text) = raw.split_once(' ').unwrap_or((raw, ""));
        let at = chrono::DateTime::parse_from_rfc3339(at)
            .map_err(|e| anyhow::anyhow!("docker logs printed a line with no timestamp ({e}): {raw}"))?;
        lines.push(LogLine { at: at.to_utc(), pipe, text: text.to_string() });
    }
    // Stable: lines of one stream keep their order at a shared instant.
    lines.sort_by_key(|l| l.at);
    Ok(lines)
}

#[async_trait]
impl InfraHost for LocalInfraHost {
    fn check(&self, node: &ResolvedNode) -> Result<(), String> {
        node.units.iter().try_for_each(|u| self.check_unit(node, u))
    }

    fn notes(&self, node: &ResolvedNode) -> Vec<String> {
        // Docker's NVIDIA runtime cannot pick a GPU by kind, so a unit
        // asking for one gets every GPU the machine has (`--gpus all`,
        // see `container_args`). A Container-Optimized OS machine was
        // made with the kind asked, so it has nothing to say.
        if self.cfg.gpu != GpuAccess::DockerGpus {
            return Vec::new();
        }
        node.units
            .iter()
            .filter_map(|u| u.unit.machine.gpu.as_ref().map(|gpu| (u, gpu)))
            .map(|(u, gpu)| {
                format!(
                    "unit '{}' of '{}' asked for {} x {}; a local install cannot choose a GPU by kind, \
                     so it hands the container every GPU on this machine",
                    u.unit.name, node.node.node, gpu.count, gpu.kind
                )
            })
            .collect()
    }

    async fn apply_unit(&self, node: &ResolvedNode, unit: &str) -> anyhow::Result<()> {
        if self.runs_whole(node, unit).await? {
            return Ok(());
        }
        self.create(node, Self::unit(node, unit)?).await
    }

    async fn stop_unit(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
        let rows = self.unit_containers(node, unit).await?;
        let mut order: Vec<String> = rows.iter().filter(|c| c.label(PART) == Some(PART_APP)).map(|c| c.name.clone()).collect();
        order.extend(rows.iter().filter(|c| c.label(PART) == Some(PART_AGENT)).map(|c| c.name.clone()));
        if order.is_empty() {
            return Ok(());
        }
        let mut args = vec!["stop".to_string()];
        args.extend(order);
        docker::run(self.docker.as_ref(), args).await.map(|_| ())
    }

    async fn remove_unit(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
        self.remove_unit_containers(node, unit).await?;
        let scratch: Vec<String> = self
            .volumes(&[(labels::COPY, &node.copy_id), (labels::UNIT, unit), (VOLUME_KIND, "scratch")])
            .await?
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        self.remove_volumes(&scratch).await?;
        match &self.cfg.publish {
            Publish::Loopback(kept) => kept.release_unit(node, unit),
            Publish::AllPorts => Ok(()),
        }
    }

    async fn terminate(&self, node: &NodeRef, keep_disks: &[String]) -> anyhow::Result<()> {
        docker::remove_containers(self.docker.as_ref(), &self.copy_containers(node).await?).await?;
        let gone: Vec<String> = self
            .copy_volumes(node)
            .await?
            .into_iter()
            .filter(|(_, l)| !(l.get(VOLUME_KIND).map(String::as_str) == Some("disk") && l.get(VOLUME).is_some_and(|v| keep_disks.contains(v))))
            .map(|(name, _)| name)
            .collect();
        self.remove_volumes(&gone).await?;
        match &self.cfg.publish {
            Publish::Loopback(kept) => kept.release_copy(node),
            Publish::AllPorts => Ok(()),
        }
    }

    async fn observe(&self, _tenant: &str, project: uuid::Uuid) -> anyhow::Result<Vec<UnitObservation>> {
        let project_label = project.to_string();
        let rows = docker::containers(self.docker.as_ref(), self.cfg.install.label_value(), &[(labels::ROLE, roles::INFRA), (labels::PROJECT, &project_label)]).await?;
        let mut by_unit: BTreeMap<(String, String), Vec<ContainerRow>> = BTreeMap::new();
        for r in rows {
            // The helper that hands a starting unit its volumes says nothing
            // about the unit's state: seen alone while it runs, it would
            // read as a unit whose agent is gone.
            if r.label(PART) == Some(PART_OWN) {
                continue;
            }
            let (Some(c), Some(u)) = (r.label(labels::COPY), r.label(labels::UNIT)) else { continue };
            by_unit.entry((c.to_string(), u.to_string())).or_default().push(r);
        }
        // How every app container last stopped, in one call for the
        // whole project.
        let apps: Vec<String> = by_unit.values().flatten().filter(|r| r.label(PART) == Some(PART_APP)).map(|r| r.name.clone()).collect();
        let stops = docker::container_stops(self.docker.as_ref(), &apps).await?;
        self.forget_gone(project, &by_unit.values().flatten().map(|r| r.name.as_str()).collect());
        let kills = self.kills_inside(project, &stops).await?;
        let mut out = Vec::with_capacity(by_unit.len());
        for ((copy_id, unit), rows) in by_unit {
            let hash = rows.iter().find_map(|r| r.label(labels::UNIT_HASH)).unwrap_or_default().to_string();
            let looked = async {
                let mut probes = HashMap::new();
                for r in &rows {
                    if let Some(raw) = r.label(PROBES) {
                        probes.insert(container_short(r).to_string(), decode_probes(raw)?);
                    }
                }
                let state = self.unit_state(project, &probes, &rows).await?;
                let restart = self.restart(project, &rows, &stops, &kills).await?;
                anyhow::Ok((state, restart))
            };
            // One unit that cannot be looked at (checks labelled by another
            // weft, a call about one of its containers that fails) is that
            // unit failed, never every unit of the project unseen.
            let (state, restart) = match looked.await {
                Ok(looked) => looked,
                Err(e) => (UnitRunState::Failed { why: format!("{e:#}") }, None),
            };
            out.push(UnitObservation { copy_id, unit, hash, state, restart });
        }
        Ok(out)
    }

    async fn holdings(&self, node: &NodeRef) -> anyhow::Result<Vec<Holding>> {
        let containers = self.copy_containers(node).await?.into_iter().map(|name| Holding { kind: "container", delete_by_hand: format!("docker rm --force {name}"), name, holds_data: false });
        let volumes = self.copy_volumes(node).await?.into_iter().map(|(name, l)| Holding {
            kind: "volume",
            delete_by_hand: format!("docker volume rm {name}"),
            name,
            holds_data: l.get(VOLUME_KIND).map(String::as_str) == Some("disk"),
        });
        Ok(containers.chain(volumes).collect())
    }

    async fn copies(&self) -> anyhow::Result<HeldCopies> {
        // A running or stopped copy shows by its agents; a terminated one
        // that kept disks shows only by those disks.
        let agents = docker::containers(self.docker.as_ref(), self.cfg.install.label_value(), &[(labels::ROLE, roles::INFRA), (PART, PART_AGENT)])
            .await?
            .into_iter()
            .map(|r| ("container", r.name, r.labels));
        let disks = self.volumes(&[(labels::ROLE, roles::INFRA), (VOLUME_KIND, "disk")]).await?.into_iter().map(|(name, l)| ("volume", name, l));
        let mut seen = BTreeSet::new();
        let mut held = HeldCopies::default();
        for (kind, name, l) in agents.chain(disks) {
            let (Some(tenant), Some(project), Some(node), Some(copy_id)) = (
                l.get(labels::TENANT),
                l.get(labels::PROJECT).and_then(|p| p.parse::<uuid::Uuid>().ok()),
                l.get(labels::NODE),
                l.get(labels::COPY),
            ) else {
                held.unread.push(Unread { kind, name, why: "its labels do not name a tenant, a project, a node and a copy".to_string() });
                continue;
            };
            if seen.insert(copy_id.clone()) {
                held.copies.push(NodeRef { tenant: tenant.clone(), project, node: node.clone(), copy_id: copy_id.clone() });
            }
        }
        Ok(held)
    }

    async fn endpoint(&self, node: &ResolvedNode, endpoint: &str) -> anyhow::Result<EndpointAt> {
        let ep = node
            .spec
            .endpoints
            .iter()
            .find(|e| e.name == endpoint)
            .ok_or_else(|| anyhow::anyhow!("node '{}' declares no endpoint '{endpoint}'", node.node.node))?;
        match &ep.target {
            EndpointTarget::External { url } => Ok(EndpointAt {
                url: url.clone(),
                same_network: matches!(ep.expose, Expose::SameNetwork).then(|| host_port(url).to_string()),
            }),
            EndpointTarget::Unit { unit, container, port } => {
                let port = port_number(node, unit, container, port)?;
                let agent = agent_name(&self.cfg, &node.node, unit);
                let (url, on_machine) = match &self.cfg.publish {
                    // On a laptop the workers and weft's runtime are
                    // processes on the machine, so they reach the unit on
                    // loopback, where its agent publishes the port.
                    Publish::Loopback(kept) => {
                        let host = kept.kept(&node.node, unit, &UnitPort::Container(port))?.ok_or_else(|| {
                            // A container a weft from before kept ports
                            // made: Docker picked its port, and only making
                            // it again gives it a kept one.
                            anyhow::anyhow!(
                                "unit '{unit}' of '{}' keeps no port for its port {port} (it was started by a weft that did \
                                 not keep ports); run `weft infra stop` then `weft infra start` once to give it one",
                                node.node.node
                            )
                        })?;
                        let on_machine = format!("127.0.0.1:{host}");
                        (format!("http://{on_machine}"), on_machine)
                    }
                    Publish::AllPorts => (format!("http://{agent}:{port}"), format!("{agent}:{port}")),
                };
                let same_network = matches!(ep.expose, Expose::SameNetwork).then_some(on_machine);
                Ok(EndpointAt { url, same_network })
            }
            // Never a host's: every lookup follows it to the endpoint it
            // lives inside (`weft_core::infra::EndpointRecord`).
            EndpointTarget::Within { .. } => anyhow::bail!("endpoint '{endpoint}' of '{}' lives inside another node's endpoint, which no host serves", node.node.node),
            // Refused by `check` before anything starts.
            EndpointTarget::Process { unit, .. } => {
                anyhow::bail!("endpoint '{endpoint}' of '{}' is a port of the process of unit '{unit}', which no container serves", node.node.node)
            }
        }
    }

    async fn logs(&self, node: &NodeRef, unit: &str, from: &LogsFrom) -> anyhow::Result<Vec<LogStream>> {
        let rows = self.unit_containers(node, unit).await?;
        let mut out = Vec::new();
        for r in rows.iter().filter(|c| c.label(PART) == Some(PART_APP)) {
            let source = container_short(r).to_string();
            let mark = match from {
                LogsFrom::Tail(_) => None,
                LogsFrom::After(marks) => marks.get(&source).copied(),
            };
            // Taken before the read, on the daemon's clock: a line written
            // while the read runs is at or after it, so an empty read's
            // mark misses none. A marked container resumes from its mark.
            let start = match mark {
                Some(mark) => mark,
                None => LogMark::start(docker::daemon_now(self.docker.as_ref()).await?),
            };
            let mut args = vec!["logs".to_string(), "--timestamps".into()];
            match (from, &mark) {
                (LogsFrom::Tail(n), _) => args.extend(["--tail".into(), n.to_string()]),
                // Inclusive of the mark's instant: `LogMark::unseen` drops
                // what was already delivered there.
                (LogsFrom::After(_), Some(mark)) => {
                    args.extend(["--since".into(), mark.at.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)])
                }
                // No mark: a container that appeared since the follow
                // started (every read marks each stream it returned), so
                // all it wrote is new.
                (LogsFrom::After(_), None) => {}
            }
            args.push(r.name.clone());
            let logs = self.docker.exec(&args).await?;
            if !logs.success() {
                return Err(logs.ok(&args).expect_err("a call that did not succeed is an error"));
            }
            let lines = timestamped_lines(&logs.stdout, &logs.stderr)?;
            let lines = match mark {
                Some(mark) => mark.unseen(lines),
                None => lines,
            };
            let mark = start.advance(&lines);
            out.push(LogStream { source, lines, mark });
        }
        Ok(out)
    }
}

// ---------- names (`infra_names`) ----------

fn base(cfg: &LocalInfraHostConfig, node: &NodeRef) -> String {
    infra_names::base(&cfg.names, &cfg.install, node)
}

fn agent_name(cfg: &LocalInfraHostConfig, node: &NodeRef, unit: &str) -> String {
    infra_names::agent(&base(cfg, node), unit)
}

fn own_name(cfg: &LocalInfraHostConfig, node: &NodeRef, unit: &str) -> String {
    infra_names::own(&base(cfg, node), unit)
}

fn container_name(cfg: &LocalInfraHostConfig, node: &NodeRef, unit: &str, container: &str) -> String {
    infra_names::container(&base(cfg, node), unit, container)
}

fn disk_volume(cfg: &LocalInfraHostConfig, node: &NodeRef, volume: &str) -> String {
    infra_names::disk(&base(cfg, node), volume)
}

fn scratch_volume(cfg: &LocalInfraHostConfig, node: &NodeRef, unit: &str, volume: &str) -> String {
    infra_names::scratch(&base(cfg, node), unit, volume)
}

/// What `docker --volume` names for `volume`: a Docker volume, or the
/// directory a mounted disk is at.
fn volume_name(cfg: &LocalInfraHostConfig, node: &ResolvedNode, unit: &str, volume: &str) -> String {
    let is_disk = node.spec.volumes.iter().any(|v| v.name == volume && matches!(v.kind, VolumeKind::Disk { .. }));
    match (is_disk, &cfg.disks) {
        (true, DiskBacking::Volumes) => disk_volume(cfg, &node.node, volume),
        (true, DiskBacking::MountedUnder(root)) => root.join(volume).display().to_string(),
        (false, _) => scratch_volume(cfg, &node.node, unit, volume),
    }
}

/// Whether any of `rows` (one unit's containers) has a name from before
/// names carried the install: such a unit runs on as it was, its doors
/// unreachable under this weft's names, until it starts again.
fn under_old_names(cfg: &LocalInfraHostConfig, rows: &[ContainerRow]) -> bool {
    matches!(cfg.names, infra_names::Names::PerInstall { .. })
        && rows.iter().any(|r| node_of(&r.labels).is_some_and(|node| infra_names::is_old_name(&node, &r.name)))
}

/// The copy a container or volume of weft's belongs to, from its labels.
fn node_of(l: &BTreeMap<String, String>) -> Option<NodeRef> {
    Some(NodeRef {
        tenant: l.get(labels::TENANT)?.clone(),
        project: l.get(labels::PROJECT)?.parse().ok()?,
        node: l.get(labels::NODE)?.clone(),
        copy_id: l.get(labels::COPY)?.clone(),
    })
}

/// The copy whose disk the volume `name` (with `labels`) is, when it is a
/// disk named before names carried the install; `None` for anything else.
pub fn old_disk_copy(name: &str, labels: &BTreeMap<String, String>) -> Option<NodeRef> {
    let node = node_of(labels)?;
    (labels.get(VOLUME_KIND).map(String::as_str) == Some("disk")
        && labels.get(VOLUME).is_some_and(|volume| infra_names::old_disk(&node, volume) == name))
    .then_some(node)
}

// ---------- pure translators ----------

fn mounted_volumes(unit: &ResolvedUnit) -> BTreeSet<&str> {
    unit.unit
        .containers
        .iter()
        .chain(unit.unit.init_containers.iter())
        .flat_map(|c| c.mounts.iter().map(|m| m.volume.as_str()))
        .collect()
}

fn base_labels(install: &weft_core::infra::Install, node: &NodeRef, unit: &str) -> BTreeMap<&'static str, String> {
    let mut l = BTreeMap::new();
    l.insert(labels::INSTALL, install.label_value().to_string());
    l.insert(labels::ROLE, roles::INFRA.to_string());
    l.insert(labels::TENANT, node.tenant.clone());
    l.insert(labels::PROJECT, node.project.to_string());
    l.insert(labels::NODE, node.node.clone());
    l.insert(labels::COPY, node.copy_id.clone());
    l.insert(labels::UNIT, unit.to_string());
    l
}

fn volume_create_args(cfg: &LocalInfraHostConfig, node: &NodeRef, unit: &str, volume: &str, disk: bool) -> Vec<String> {
    let mut l = base_labels(&cfg.install, node, unit);
    l.insert(VOLUME, volume.to_string());
    l.insert(VOLUME_KIND, if disk { "disk" } else { "scratch" }.to_string());
    if disk {
        // A disk belongs to the copy, not to the unit that mounts it now.
        l.remove(labels::UNIT);
    }
    let name = if disk { disk_volume(cfg, node, volume) } else { scratch_volume(cfg, node, unit, volume) };
    let mut args = vec!["volume".to_string(), "create".into()];
    args.extend(docker::label_args(&l));
    args.push(name);
    args
}

/// Hand every mounted volume to group `gid` (a unit's `fsGroup`).
///
/// Named and labelled as one of the unit's containers, so a helper a start
/// was interrupted around (created, never run, its `--rm` never reached)
/// is removed with the unit's other containers: by the next start before
/// it touches the volumes, and by a stop's removal or a terminate. An
/// unnamed one was found by nothing, and kept the unit's scratch volume in
/// use, so every later start failed removing it.
fn own_args(cfg: &LocalInfraHostConfig, node: &NodeRef, unit: &str, gid: u32, volumes: &[String]) -> Vec<String> {
    let mut l = base_labels(&cfg.install, node, unit);
    l.insert(PART, PART_OWN.to_string());
    let mut args = vec!["run".to_string(), "--rm".into(), "--name".into(), own_name(cfg, node, unit)];
    args.extend(docker::label_args(&l));
    let mut paths = Vec::new();
    for (i, v) in volumes.iter().enumerate() {
        let path = format!("/weft-own/{i}");
        args.extend(["--volume".into(), format!("{v}:{path}")]);
        paths.push(path);
    }
    args.extend([cfg.agent_image.clone(), "unit-agent".into(), "own".into(), gid.to_string()]);
    args.extend(paths);
    args
}

fn port_number(node: &ResolvedNode, unit: &str, container: &str, port: &str) -> anyhow::Result<u16> {
    node.unit(unit)
        .and_then(|u| u.unit.containers.iter().find(|c| c.name == container))
        .and_then(|c| c.ports.iter().find(|p| p.name == port))
        .map(|p| p.port)
        .ok_or_else(|| anyhow::anyhow!("node '{}': no port '{port}' on container '{container}' of unit '{unit}'", node.node.node))
}

/// Every port of every container of `unit`.
fn all_ports(unit: &ResolvedUnit) -> Vec<u16> {
    let mut ports: Vec<u16> = unit.unit.containers.iter().flat_map(|c| c.ports.iter().map(|p| p.port)).collect();
    ports.sort_unstable();
    ports.dedup();
    ports
}

/// `docker run` for the unit's agent: it owns the unit's network, joins
/// the install's under the unit's name, and publishes its own port on
/// loopback (at a port Docker picks: only this host reads it, afresh at
/// every look) and each of the unit's ports at its host port in
/// `published` ([`LocalInfraHost::published`]), on loopback on a laptop.
fn agent_args(node: &ResolvedNode, unit: &ResolvedUnit, env_file: &std::path::Path, cfg: &LocalInfraHostConfig, published: &BTreeMap<u16, u16>) -> Vec<String> {
    let name = agent_name(cfg, &node.node, &unit.unit.name);
    let mut l = base_labels(&cfg.install, &node.node, &unit.unit.name);
    l.insert(labels::UNIT_HASH, unit.hash.clone());
    l.insert(PART, PART_AGENT.to_string());
    let mut args = vec![
        "run".to_string(),
        "--detach".into(),
        "--name".into(),
        name.clone(),
        "--network".into(),
        docker::NETWORK.into(),
        "--network-alias".into(),
        name,
    ];
    // The agent forwards what the unit pushes to the broker, on the
    // machine's internal port.
    args.extend(docker::host_gateway_args());
    args.extend([
        "--restart".into(),
        "unless-stopped".into(),
        "--publish".into(),
        format!("127.0.0.1::{UNIT_AGENT}"),
    ]);
    let on = match cfg.publish {
        Publish::Loopback(_) => "127.0.0.1:",
        Publish::AllPorts => "",
    };
    for (port, host) in published {
        args.extend(["--publish".into(), format!("{on}{host}:{port}")]);
    }
    args.extend(docker::label_args(&l));
    args.extend(["--env-file".into(), env_file.display().to_string()]);
    args.extend([cfg.agent_image.clone(), "unit-agent".into(), "serve".into()]);
    args
}

enum ContainerRun {
    Init,
    App,
}

/// `docker run` for one container of the unit, on the agent's network.
fn container_args(
    node: &ResolvedNode,
    unit: &ResolvedUnit,
    c: &Container,
    env_file: &std::path::Path,
    run: ContainerRun,
    cfg: &LocalInfraHostConfig,
) -> anyhow::Result<Vec<String>> {
    let unit_name = &unit.unit.name;
    let mut l = base_labels(&cfg.install, &node.node, unit_name);
    l.insert(labels::UNIT_HASH, unit.hash.clone());
    l.insert("weft.container", c.name.clone());
    let mut args = vec!["run".to_string()];
    match run {
        ContainerRun::Init => args.push("--rm".into()),
        ContainerRun::App => {
            l.insert(PART, PART_APP.to_string());
            if c.readiness.is_some() || c.liveness.is_some() {
                l.insert(PROBES, encode_probes(c.readiness.as_ref(), c.liveness.as_ref()));
            }
            args.extend(["--detach".into(), "--restart".into(), "unless-stopped".into()]);
        }
    }
    args.extend([
        "--name".into(),
        container_name(cfg, &node.node, unit_name, &c.name),
        "--network".into(),
        format!("container:{}", agent_name(cfg, &node.node, unit_name)),
        "--env-file".into(),
        env_file.display().to_string(),
    ]);
    // Its memory limit is a cap, here and on a cloud machine (which runs
    // its unit through this same code): a container past it is killed
    // and brought back, and Docker records why, which is what tells
    // the person to raise it (`restart`). The same for swap, so a
    // machine that has some does not let it run past its limit slowly
    // instead. No CPU cap: it would only slow the container down.
    if let Some(mib) = memory_cap(c).map_err(anyhow::Error::msg)? {
        args.extend(["--memory".into(), format!("{mib}m"), "--memory-swap".into(), format!("{mib}m")]);
    }
    if let Some(user) = &c.run_as {
        args.extend(["--user".into(), user.clone()]);
    }
    // The unit's shared group: every container is in it, whatever user
    // it runs as, so what one writes to a shared disk the others read.
    if let Some(gid) = unit.unit.fs_group {
        args.extend(["--group-add".into(), gid.to_string()]);
    }
    if let Some(gpu) = &unit.unit.machine.gpu {
        match cfg.gpu {
            GpuAccess::DockerGpus => args.extend(["--gpus".into(), "all".into()]),
            GpuAccess::CosDriver => {
                // As Container-Optimized OS documents it: the driver's
                // libraries and tools, and the device nodes.
                args.extend([
                    "--volume".into(),
                    "/var/lib/nvidia/lib64:/usr/local/nvidia/lib64".into(),
                    "--volume".into(),
                    "/var/lib/nvidia/bin:/usr/local/nvidia/bin".into(),
                    "--device".into(),
                    "/dev/nvidia-uvm:/dev/nvidia-uvm".into(),
                    "--device".into(),
                    "/dev/nvidiactl:/dev/nvidiactl".into(),
                ]);
                for i in 0..gpu.count {
                    args.extend(["--device".into(), format!("/dev/nvidia{i}:/dev/nvidia{i}")]);
                }
            }
            // Refused by `check` before anything starts.
            GpuAccess::None => {}
        }
    }
    for m in &c.mounts {
        args.extend(["--mount".into(), mount_arg(cfg, node, unit_name, m)]);
    }
    if let Some(first) = c.command.as_ref().and_then(|cmd| cmd.first()) {
        args.extend(["--entrypoint".into(), first.clone()]);
    }
    args.extend(docker::label_args(&l));
    let Image::Upstream { reference } = &c.image else {
        unreachable!("a resolved unit's images are all upstream refs (weft_core::infra::resolve)")
    };
    args.push(reference.clone());
    if let Some(cmd) = &c.command {
        args.extend(cmd.iter().skip(1).cloned());
    }
    args.extend(c.args.iter().cloned());
    Ok(args)
}

/// The memory cap `docker run` gives `c`: its limit in whole MiB, rounded
/// down so it never gets more than it asked; `None` when it sets none.
fn memory_cap(c: &Container) -> Result<Option<u64>, String> {
    let Some(raw) = &c.limits.memory else { return Ok(None) };
    match weft_core::infra::memory_mib(raw).map(f64::floor) {
        Some(mib) if mib >= 1.0 => Ok(Some(mib as u64)),
        Some(_) => Err(format!("container '{}' limits its memory to '{}', less than 1Mi; raise its limits.memory", c.name, raw.trim())),
        None => Err(format!("container '{}' limits its memory to '{}', which is not a size; write it like 512Mi or 4Gi", c.name, raw.trim())),
    }
}

/// `docker --mount` for one mount: a Docker volume (a sub-directory of it
/// through `volume-subpath`), or a mounted disk's directory.
fn mount_arg(cfg: &LocalInfraHostConfig, node: &ResolvedNode, unit: &str, m: &weft_core::infra::Mount) -> String {
    let source = volume_name(cfg, node, unit, &m.volume);
    let is_bind = source.starts_with('/');
    let mut arg = match (is_bind, &m.sub_path) {
        (true, Some(sub)) => format!("type=bind,source={source}/{sub},target={}", m.path),
        (true, None) => format!("type=bind,source={source},target={}", m.path),
        (false, Some(sub)) => format!("type=volume,source={source},target={},volume-subpath={sub}", m.path),
        (false, None) => format!("type=volume,source={source},target={}", m.path),
    };
    if m.read_only {
        arg.push_str(",readonly");
    }
    arg
}

/// A container's readiness and liveness checks, as a label value.
fn encode_probes(readiness: Option<&weft_core::infra::Probe>, liveness: Option<&weft_core::infra::Probe>) -> String {
    // Hex: a label value cannot hold the commas `docker ps` separates
    // labels with.
    hex::encode(serde_json::to_vec(&(readiness, liveness)).expect("a probe serializes"))
}

type Probes = (Option<weft_core::infra::Probe>, Option<weft_core::infra::Probe>);

fn decode_probes(raw: &str) -> anyhow::Result<Probes> {
    let bytes = hex::decode(raw).map_err(|e| anyhow::anyhow!("a unit's probe label is not hex: {e}"))?;
    Ok(serde_json::from_slice(&bytes)?)
}

/// Of `published` (each unit port and the host port the install keeps for
/// it), the one Docker refused to publish because something else holds its
/// host port, from what a failed `docker run` printed (`stderr`): Docker
/// says "Bind for 127.0.0.1:<port> failed: port is already allocated" when
/// a container holds it, and "... 127.0.0.1:<port>: bind: address already
/// in use" when another program does.
fn taken_port(stderr: &str, publish: &Publish, published: &BTreeMap<u16, u16>) -> Option<(u16, u16)> {
    if !matches!(publish, Publish::Loopback(_)) || !(stderr.contains("already allocated") || stderr.contains("already in use")) {
        return None;
    }
    published.iter().map(|(port, host)| (*port, *host)).find(|(_, host)| {
        let at = format!("127.0.0.1:{host}");
        stderr.match_indices(&at).any(|(i, _)| !stderr[i + at.len()..].starts_with(|c: char| c.is_ascii_digit()))
    })
}

/// `127.0.0.1:<port>` from what `docker port` printed.
fn loopback(printed: &str) -> Option<&str> {
    printed.lines().map(str::trim).find(|l| l.starts_with("127.0.0.1:"))
}

fn host_port(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    rest.split('/').next().unwrap_or(rest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::docker::fake::FakeDocker;

    #[test]
    fn docker_logs_merge_back_into_written_order() {
        let out = "2024-01-01T00:00:00.000000001Z first\n2024-01-01T00:00:00.000000003Z third\n";
        let err = "2024-01-01T00:00:00.000000002Z second line\n";
        let lines = timestamped_lines(out, err).unwrap();
        assert_eq!(lines.iter().map(|l| l.text.as_str()).collect::<Vec<_>>(), ["first", "second line", "third"]);
        assert_eq!(lines.iter().map(|l| l.pipe).collect::<Vec<_>>(), [Pipe::Stdout, Pipe::Stderr, Pipe::Stdout]);
        assert!(timestamped_lines("no stamp here\n", "").is_err());
    }
    use weft_core::infra::{
        resolve, ContainerPort, Endpoint, EnvEntry, InfraSpec, MachineShape, Mount, Probe, Protocol, Unit, Volume,
    };

    fn node_ref() -> NodeRef {
        NodeRef { tenant: "local".into(), project: uuid::Uuid::from_u128(5), node: "db".into(), copy_id: "wn-1".into() }
    }

    fn spec() -> InfraSpec {
        InfraSpec {
            units: vec![Unit {
                name: "main".into(),
                containers: vec![Container::new("pg", Image::Upstream { reference: "postgres:18".into() })
                    .with_command(vec!["docker-entrypoint.sh".into(), "postgres".into()])
                    .with_args(vec!["-c".into(), "fsync=off".into()])
                    .with_env(vec![EnvEntry::new("POSTGRES_PASSWORD", "s3cret")])
                    .with_ports(vec![ContainerPort { name: "sql".into(), port: 5432, protocol: Protocol::Tcp }])
                    .with_mounts(vec![Mount::new("data", "/var/lib/postgresql")])
                    .with_readiness(Probe::exec(vec!["pg_isready".into(), "-d".into(), "postgres".into()]))],
                init_containers: vec![Container::new("init", Image::Upstream { reference: "busybox:1".into() })],
                machine: MachineShape { memory: Some("1Gi".into()), ..Default::default() },
                ..Default::default()
            }],
            volumes: vec![Volume { name: "data".into(), kind: VolumeKind::Disk { size: "10Gi".into(), class: None } }],
            endpoints: vec![Endpoint {
                name: "sql".into(),
                target: EndpointTarget::Unit { unit: "main".into(), container: "pg".into(), port: "sql".into() },
                expose: Expose::SameNetwork,
            }],
            keep_on_terminate: vec!["data".into()],
            health_rules: None,
            notes: Vec::new(),
        }
    }

    fn resolved() -> ResolvedNode {
        resolve(&spec(), &node_ref(), &BTreeMap::new()).unwrap()
    }

    /// The first host port a test's kept ports hand out.
    const FIRST_KEPT: u16 = 20000;

    fn cfg(gpu: GpuAccess) -> LocalInfraHostConfig {
        let dir = std::env::temp_dir().join(format!("weft-infra-test-{}", uuid::Uuid::new_v4().simple()));
        LocalInfraHostConfig {
            agent_image: "weft-runtime:t".into(),
            gpu,
            disks: DiskBacking::Volumes,
            publish: Publish::Loopback(crate::kept_ports::fake::counting_in(&dir, FIRST_KEPT)),
            install: weft_core::infra::Install::default_install(),
            names: infra_names::Names::PerInstall { claims: dir.join("claims") },
            scratch_dir: dir,
            agent_broker: AgentBroker { url: "http://broker".into(), identity: AgentIdentity::Machine },
        }
    }

    /// A host on `docker`, where a volume nothing scripted is not there.
    /// Scripted answers go in before it, since the first rule that fits
    /// answers.
    fn host(docker: Arc<FakeDocker>, gpu: bool) -> LocalInfraHost {
        docker.fail(&["volume", "inspect"], "Error response from daemon: get x: no such volume");
        LocalInfraHost::new(docker, cfg(if gpu { GpuAccess::DockerGpus } else { GpuAccess::None }))
    }

    /// The agent forwards a unit's pushes to the broker on the machine's
    /// internal port, which a Linux engine only names through the host
    /// gateway.
    #[test]
    fn the_agent_reaches_the_machine_by_name() {
        let node = resolved();
        let args = agent_args(&node, node.unit("main").unwrap(), std::path::Path::new("/tmp/e.env"), &cfg(GpuAccess::None), &BTreeMap::new());
        assert!(args.windows(2).any(|w| w == crate::docker::host_gateway_args()), "{args:?}");
    }

    #[test]
    fn a_container_runs_on_its_agents_network_with_its_command_and_disks_and_no_cap_unless_it_limits_its_memory() {
        let node = resolved();
        let unit = node.unit("main").unwrap();
        let c = &unit.unit.containers[0];
        let args = container_args(&node, unit, c, std::path::Path::new("/tmp/e.env"), ContainerRun::App, &cfg(GpuAccess::None)).unwrap();
        let agent = agent_name(&cfg(GpuAccess::None), &node.node, "main");
        assert!(args.windows(2).any(|w| w == ["--network".to_string(), format!("container:{agent}")]));
        assert!(args.windows(2).any(|w| w == ["--entrypoint", "docker-entrypoint.sh"]));
        assert!(!args.iter().any(|a| a == "--memory" || a == "--memory-swap" || a == "--cpus"), "no limit, no cap: {args:?}");
        assert!(args.windows(2).any(|w| w == ["--mount".to_string(), format!("type=volume,source={},target=/var/lib/postgresql", disk_volume(&cfg(GpuAccess::None), &node.node, "data"))]));
        let at = args.iter().position(|a| a == "postgres:18").unwrap();
        assert_eq!(args[at + 1..], ["postgres", "-c", "fsync=off"], "the command's rest, then the args");
        assert!(!args.iter().any(|a| a.contains("s3cret")), "values stay off the command line");
    }

    /// A memory limit is a cap in whole MiB, rounded down, on every
    /// machine; a CPU limit never is; a limit that is not a size is
    /// refused before anything starts.
    #[test]
    fn a_containers_memory_limit_is_its_cap_and_its_cpu_limit_is_not() {
        let mut s = spec();
        s.units[0].containers[0].limits = weft_core::infra::Limits { cpu: Some("2".into()), memory: Some("1G".into()) };
        let node = resolve(&s, &node_ref(), &BTreeMap::new()).unwrap();
        let unit = node.unit("main").unwrap();
        let machine = LocalInfraHostConfig { gpu: GpuAccess::CosDriver, disks: DiskBacking::MountedUnder("/mnt/disks".into()), names: infra_names::Names::Machine, ..cfg(GpuAccess::None) };
        for on in [cfg(GpuAccess::None), machine] {
            let args = container_args(&node, unit, &unit.unit.containers[0], std::path::Path::new("/e"), ContainerRun::App, &on).unwrap();
            // 10^9 bytes is 953.67 MiB.
            assert!(args.windows(2).any(|w| w == ["--memory", "953m"]), "{args:?}");
            assert!(args.windows(2).any(|w| w == ["--memory-swap", "953m"]), "no swap past it: {args:?}");
            assert!(!args.iter().any(|a| a == "--cpus"), "{args:?}");
        }
        assert!(host(Arc::new(FakeDocker::new()), false).check(&node).is_ok());

        s.units[0].containers[0].limits.memory = Some("lots".into());
        let bad = resolve(&s, &node_ref(), &BTreeMap::new()).unwrap();
        let err = host(Arc::new(FakeDocker::new()), false).check(&bad).unwrap_err();
        assert!(err.contains("'lots'") && err.contains("512Mi"), "{err}");
        s.units[0].containers[0].limits.memory = Some("0.5Mi".into());
        let tiny = resolve(&s, &node_ref(), &BTreeMap::new()).unwrap();
        assert!(host(Arc::new(FakeDocker::new()), false).check(&tiny).is_err());
    }

    #[test]
    fn every_container_of_a_unit_with_a_shared_group_runs_in_it() {
        let mut s = spec();
        s.units[0].fs_group = Some(70);
        let node = resolve(&s, &node_ref(), &BTreeMap::new()).unwrap();
        let unit = node.unit("main").unwrap();
        for (c, run) in [(&unit.unit.containers[0], ContainerRun::App), (&unit.unit.init_containers[0], ContainerRun::Init)] {
            let args = container_args(&node, unit, c, std::path::Path::new("/e"), run, &cfg(GpuAccess::None)).unwrap();
            assert!(args.windows(2).any(|w| w == ["--group-add", "70"]), "{}", c.name);
        }
        let plain = container_args(&resolved(), resolved().unit("main").unwrap(), &unit.unit.containers[0], std::path::Path::new("/e"), ContainerRun::App, &cfg(GpuAccess::None)).unwrap();
        assert!(!plain.iter().any(|a| a == "--group-add"));
    }

    #[test]
    fn the_agent_publishes_its_port_and_the_units_on_loopback_or_as_is_on_a_cloud_machine() {
        let node = resolved();
        let laptop = host(Arc::new(FakeDocker::new()), false);
        let kept = laptop.published(&node.node, node.unit("main").unwrap()).unwrap();
        assert_eq!(kept, BTreeMap::from([(5432, FIRST_KEPT)]), "the port the install keeps for it");
        let args = agent_args(&node, node.unit("main").unwrap(), std::path::Path::new("/e"), &laptop.cfg, &kept);
        let published: Vec<&String> = args.windows(2).filter(|w| w[0] == "--publish").map(|w| &w[1]).collect();
        assert_eq!(published, [&format!("127.0.0.1::{UNIT_AGENT}"), &format!("127.0.0.1:{FIRST_KEPT}:5432")]);
        assert_eq!(args[args.len() - 3..], ["weft-runtime:t", "unit-agent", "serve"]);

        let machine = LocalInfraHostConfig { publish: Publish::AllPorts, names: infra_names::Names::Machine, ..cfg(GpuAccess::None) };
        let cloud = LocalInfraHost::new(Arc::new(FakeDocker::new()), machine.clone());
        let as_is = cloud.published(&node.node, node.unit("main").unwrap()).unwrap();
        let args = agent_args(&node, node.unit("main").unwrap(), std::path::Path::new("/e"), &machine, &as_is);
        let published: Vec<&String> = args.windows(2).filter(|w| w[0] == "--publish").map(|w| &w[1]).collect();
        assert_eq!(published, [&format!("127.0.0.1::{UNIT_AGENT}"), &"5432:5432".to_string()], "a cloud machine publishes every port as is");
    }

    #[tokio::test]
    async fn an_agent_is_its_own_copy_to_the_broker() {
        use weft_platform_traits::unit_agent::{AGENT_BROKER_URL_ENV, AGENT_IDENTITY_ENV};
        let key = std::sync::Arc::new(crate::LocalIdentity::from_hex(&"ab".repeat(32)).unwrap());
        let broker = AgentBroker { url: "http://broker".into(), identity: AgentIdentity::Minted(key.clone()) };
        let env: BTreeMap<_, _> = broker.env(&node_ref()).into_iter().collect();
        assert_eq!(env[AGENT_BROKER_URL_ENV], "http://broker");
        let token = env[AGENT_IDENTITY_ENV].strip_prefix("token:").unwrap();
        let node = node_ref();
        assert_eq!(
            weft_process::CallerIdentity::verify(key.as_ref(), token, &[]).await.unwrap(),
            weft_process::Principal::InfraCopy { tenant: node.tenant, project: node.project, copy_id: node.copy_id }
        );
        let machine = AgentBroker { url: "http://broker".into(), identity: AgentIdentity::Machine };
        assert_eq!(machine.env(&node_ref())[1].1, "gcp-metadata");
    }

    #[test]
    fn a_gpu_this_machine_lacks_is_refused_before_anything_starts() {
        let mut s = spec();
        s.units[0].machine.gpu = Some(weft_core::infra::Gpu { kind: "nvidia-l4".into(), count: 1 });
        let node = resolve(&s, &node_ref(), &BTreeMap::new()).unwrap();
        let err = host(Arc::new(FakeDocker::new()), false).check(&node).unwrap_err();
        assert!(err.contains("machine.gpu"), "{err}");
        assert!(host(Arc::new(FakeDocker::new()), true).check(&node).is_ok());
    }

    #[test]
    fn a_gpu_kind_asked_on_docker_says_every_gpu_is_handed_over() {
        let mut s = spec();
        s.units[0].machine.gpu = Some(weft_core::infra::Gpu { kind: "nvidia-l4".into(), count: 1 });
        let node = resolve(&s, &node_ref(), &BTreeMap::new()).unwrap();
        let notes = host(Arc::new(FakeDocker::new()), true).notes(&node);
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert!(notes[0].contains("nvidia-l4") && notes[0].contains("every GPU"), "{notes:?}");
        let cos = LocalInfraHost::new(Arc::new(FakeDocker::new()), cfg(GpuAccess::CosDriver));
        assert!(cos.notes(&node).is_empty(), "a machine made with the kind asked runs it as asked");
        assert!(host(Arc::new(FakeDocker::new()), true).notes(&resolve(&spec(), &node_ref(), &BTreeMap::new()).unwrap()).is_empty());

        // The container that asked for one is handed every GPU; one that
        // asked for none gets none.
        let unit = node.unit("main").unwrap();
        let docker_gpus = cfg(GpuAccess::DockerGpus);
        let args = container_args(&node, unit, &unit.unit.containers[0], std::path::Path::new("/e"), ContainerRun::App, &docker_gpus).unwrap();
        assert!(args.windows(2).any(|w| w == ["--gpus", "all"]), "{args:?}");
        let plain = resolved();
        let unit = plain.unit("main").unwrap();
        let args = container_args(&plain, unit, &unit.unit.containers[0], std::path::Path::new("/e"), ContainerRun::App, &docker_gpus).unwrap();
        assert!(!args.iter().any(|a| a == "--gpus"), "{args:?}");
    }

    #[test]
    fn a_cos_machine_hands_in_its_driver_and_one_device_per_gpu_and_a_mounted_disk_by_path() {
        let mut s = spec();
        s.units[0].machine.gpu = Some(weft_core::infra::Gpu { kind: "nvidia-l4".into(), count: 2 });
        let node = resolve(&s, &node_ref(), &BTreeMap::new()).unwrap();
        let unit = node.unit("main").unwrap();
        let machine = LocalInfraHostConfig { gpu: GpuAccess::CosDriver, disks: DiskBacking::MountedUnder("/mnt/disks".into()), names: infra_names::Names::Machine, ..cfg(GpuAccess::None) };
        let args = container_args(&node, unit, &unit.unit.containers[0], std::path::Path::new("/e"), ContainerRun::App, &machine).unwrap();
        assert!(args.windows(2).any(|w| w == ["--device", "/dev/nvidia1:/dev/nvidia1"]));
        assert!(!args.windows(2).any(|w| w == ["--device", "/dev/nvidia2:/dev/nvidia2"]));
        assert!(args.windows(2).any(|w| w == ["--volume", "/var/lib/nvidia/lib64:/usr/local/nvidia/lib64"]));
        assert!(args.windows(2).any(|w| w == ["--mount", "type=bind,source=/mnt/disks/data,target=/var/lib/postgresql"]));
    }

    #[tokio::test]
    async fn an_apply_builds_the_unit_in_order_and_skips_a_unit_already_running_as_asked() {
        let docker = Arc::new(FakeDocker::new());
        let h = host(docker.clone(), false);
        let node = resolved();
        h.apply_unit(&node, "main").await.unwrap();
        let runs: Vec<String> = docker.calls_to("run").iter().map(|c| c[c.iter().position(|a| a == "--name").unwrap() + 1].clone()).collect();
        assert_eq!(
            runs,
            [agent_name(&cfg(GpuAccess::None), &node.node, "main"), container_name(&cfg(GpuAccess::None), &node.node, "main", "init"), container_name(&cfg(GpuAccess::None), &node.node, "main", "pg")],
            "agent, then init containers, then the containers"
        );
        assert_eq!(docker.calls_to("volume").iter().filter(|c| c[1] == "create").count(), 1, "the disk");

        let hash = &node.unit("main").unwrap().hash;
        let row = |name: String, part: &str| {
            format!(r#"{{"Names":"{name}","State":"running","Labels":"weft.unit-hash={hash},weft.part={part}"}}"#)
        };
        docker.answer(
            &["ps"],
            &format!("{}\n{}\n", row(agent_name(&cfg(GpuAccess::None), &node.node, "main"), "agent"), row(container_name(&cfg(GpuAccess::None), &node.node, "main", "pg"), "app")),
        );
        let before = docker.calls_to("run").len();
        h.apply_unit(&node, "main").await.unwrap();
        assert_eq!(docker.calls_to("run").len(), before, "running as asked: nothing restarts");
    }

    /// The host ports `--publish` names for the unit's ports, from the
    /// agent's `docker run`.
    fn published_ports(docker: &FakeDocker, agent: &str) -> Vec<String> {
        let runs = docker.calls_to("run");
        let run = runs.iter().rev().find(|c| c.windows(2).any(|w| w == ["--name", agent])).expect("the agent ran");
        run.windows(2).filter(|w| w[0] == "--publish" && !w[1].ends_with(&format!(":{UNIT_AGENT}"))).map(|w| w[1].clone()).collect()
    }

    /// A unit's port is published at the host port the install keeps for
    /// it, which is the endpoint's address; the unit made again (a new
    /// version, a start after a stop) publishes it at the same one, so
    /// Docker bringing it back keeps it there too. A removed unit or a
    /// terminated copy lets go of it.
    #[tokio::test]
    async fn a_units_port_keeps_its_host_port_until_the_unit_is_removed() {
        let docker = Arc::new(FakeDocker::new());
        let h = host(docker.clone(), false);
        let node = resolved();
        let agent = agent_name(&h.cfg, &node.node, "main");
        let kept = format!("127.0.0.1:{FIRST_KEPT}");
        h.apply_unit(&node, "main").await.unwrap();
        assert_eq!(published_ports(&docker, &agent), [format!("{kept}:5432")]);
        let at = h.endpoint(&node, "sql").await.unwrap();
        assert_eq!(at, EndpointAt { url: format!("http://{kept}"), same_network: Some(kept.clone()) });
        assert!(docker.calls_to("port").is_empty(), "the address is the kept port, never Docker's say");

        h.apply_unit(&node, "main").await.unwrap();
        assert_eq!(docker.calls_to("run").iter().filter(|c| c.contains(&agent)).count(), 2, "made again");
        assert_eq!(published_ports(&docker, &agent), [format!("{kept}:5432")], "at the same port");

        let Publish::Loopback(ports) = &h.cfg.publish else { unreachable!() };
        let pg = UnitPort::Container(5432);
        for gone in ["remove", "terminate"] {
            h.apply_unit(&node, "main").await.unwrap();
            assert!(ports.kept(&node.node, "main", &pg).unwrap().is_some());
            match gone {
                "remove" => h.remove_unit(&node.node, "main").await.unwrap(),
                _ => h.terminate(&node.node, &[]).await.unwrap(),
            }
            assert_eq!(ports.kept(&node.node, "main", &pg).unwrap(), None, "{gone}");
            assert!(h.endpoint(&node, "sql").await.is_err(), "{gone}: no address until it starts again");
        }
    }

    /// A kept port another program took meanwhile fails the start, naming
    /// the port, the unit's port and the infra, and what to do; the port
    /// stays kept, never quietly swapped for another.
    #[tokio::test]
    async fn a_kept_port_taken_by_another_program_fails_the_start_saying_so() {
        let docker = Arc::new(FakeDocker::new());
        let node = resolved();
        let agent = agent_name(&cfg(GpuAccess::None), &node.node, "main");
        docker.fail(
            &["run", "--detach", "--name", &agent],
            &format!("docker: Error response from daemon: driver failed programming external connectivity on endpoint {agent}: Bind for 127.0.0.1:{FIRST_KEPT} failed: port is already allocated."),
        );
        let h = host(docker.clone(), false);
        let err = h.apply_unit(&node, "main").await.unwrap_err().to_string();
        assert!(err.contains(&format!("port {FIRST_KEPT} of this machine")) && err.contains("its port 5432") && err.contains("of 'db'"), "{err}");
        assert!(err.contains(&format!("lsof -i :{FIRST_KEPT}")) && err.contains("weft infra terminate"), "{err}");
        let Publish::Loopback(ports) = &h.cfg.publish else { unreachable!() };
        assert_eq!(ports.kept(&node.node, "main", &UnitPort::Container(5432)).unwrap(), Some(FIRST_KEPT));
    }

    #[test]
    fn a_taken_port_is_read_from_either_refusal_docker_prints() {
        let laptop = cfg(GpuAccess::None);
        // The port at 2000 is looked for first, and 20001 starts with it.
        let published = BTreeMap::from([(80, 2000), (5432, 20001)]);
        let allocated = "Bind for 127.0.0.1:20001 failed: port is already allocated";
        assert_eq!(taken_port(allocated, &laptop.publish, &published), Some((5432, 20001)), "never 2000 for 20001");
        let in_use = "Error starting userland proxy: listen tcp4 127.0.0.1:2000: bind: address already in use";
        assert_eq!(taken_port(in_use, &laptop.publish, &published), Some((80, 2000)));
        assert_eq!(taken_port("Bind for 127.0.0.1:20001 failed: no such image", &laptop.publish, &published), None);
        assert_eq!(taken_port(allocated, &Publish::AllPorts, &published), None, "a cloud machine keeps no port");
    }

    /// A disk an older weft named without the install, which only this
    /// install ran, is copied into this install's own volume before the
    /// unit starts, and the old one goes once the copy is whole.
    #[tokio::test]
    async fn an_old_disk_this_install_ran_is_carried_over_before_the_unit_starts() {
        let node = resolved();
        let laptop = cfg(GpuAccess::None);
        let old = infra_names::old_disk(&node.node, "data");
        let new = disk_volume(&laptop, &node.node, "data");
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["volume", "inspect", "--format", "{{json .Labels}}", &old], r#"{"weft-install":"default"}"#);
        host(docker.clone(), false).apply_unit(&node, "main").await.unwrap();

        let calls = docker.calls();
        let at = |call: &dyn Fn(&Vec<String>) -> bool, what: &str| calls.iter().position(call).unwrap_or_else(|| panic!("no {what} in {calls:?}"));
        let created = at(&|c| c[..2] == ["volume", "create"] && c.last() == Some(&new), "volume create of the new disk");
        let copied = at(&|c| c[0] == "run" && c.contains(&format!("{old}:/from:ro")) && c.contains(&format!("{new}:/to")), "copy");
        let removed = at(&|c| c[..3] == ["volume", "rm", "--force"] && c.contains(&old), "removal of the old disk");
        let agent = at(&|c| c[0] == "run" && c.contains(&agent_name(&laptop, &node.node, "main")), "agent start");
        assert!(created < copied && copied < removed && removed < agent, "{calls:?}");
    }

    /// A disk `take-disk` gave this install while another install's old
    /// container still mounts it: nothing is copied, and the refusal
    /// says which install has to stop it.
    #[tokio::test]
    async fn a_taken_disk_another_install_still_mounts_names_that_install() {
        let node = resolved();
        let old = infra_names::old_disk(&node.node, "data");
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["volume", "inspect", "--format", "{{json .Labels}}", &old], r#"{"weft-install":"default"}"#);
        docker.answer(
            &["ps", "--all", "--filter", &format!("volume={old}")],
            &format!("{}\n", r#"{"Names":"theirs","State":"running","Labels":"weft-install=other"}"#),
        );
        let h = host(docker.clone(), false);
        let infra_names::Names::PerInstall { claims } = &h.cfg.names else { unreachable!() };
        crate::disk_claims::claim(claims, &old, "default").unwrap();
        let err = h.apply_unit(&node, "main").await.unwrap_err().to_string();
        assert!(err.contains("theirs (install 'other': run `WEFT_INSTALL=other weft infra stop` there)"), "{err}");
        assert!(docker.calls_to("run").is_empty(), "nothing copied or started");
    }

    /// A volume under this install's name that some other install made is
    /// never started on.
    #[tokio::test]
    async fn a_volume_with_this_installs_name_but_not_its_own_stops_the_start() {
        let node = resolved();
        let new = disk_volume(&cfg(GpuAccess::None), &node.node, "data");
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["volume", "inspect", "--format", "{{json .Labels}}", &new], r#"{"weft-install":"other"}"#);
        let err = host(docker.clone(), false).apply_unit(&node, "main").await.unwrap_err().to_string();
        assert!(err.contains("belongs to install 'other'"), "{err}");
        assert!(docker.calls_to("run").is_empty(), "nothing started");
    }

    /// The helper that hands a unit's volumes to its group is one of the
    /// unit's containers by name and labels, so the unit's own cleanup finds
    /// it; and whatever still holds the unit's scratch space when it starts
    /// again is removed before that space is made afresh.
    #[tokio::test]
    async fn a_start_clears_whatever_still_holds_the_units_scratch_space() {
        let mut s = spec();
        s.units[0].fs_group = Some(70);
        s.units[0].containers[0].mounts.push(Mount::new("sock", "/var/run/postgresql"));
        s.volumes.push(Volume { name: "sock".into(), kind: VolumeKind::Scratch { size_limit: None } });
        let node = resolve(&s, &node_ref(), &BTreeMap::new()).unwrap();
        let scratch = scratch_volume(&cfg(GpuAccess::None), &node.node, "main", "sock");
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["ps", "--all", "--filter", &format!("volume={scratch}")], "{\"Names\":\"leftover\",\"State\":\"exited\",\"Labels\":\"\"}\n");
        host(docker.clone(), false).apply_unit(&node, "main").await.unwrap();

        let calls = docker.calls();
        let at = |call: &[&str]| calls.iter().position(|c| c.iter().map(String::as_str).eq(call.iter().copied())).unwrap_or_else(|| panic!("no call {call:?} in {calls:?}"));
        assert!(at(&["rm", "--force", "leftover"]) < at(&["volume", "rm", "--force", &scratch]), "the holder goes before its volume");

        let own = docker.calls_to("run").into_iter().next().expect("the helper runs first");
        assert!(own.windows(2).any(|w| w == ["--name".to_string(), own_name(&cfg(GpuAccess::None), &node.node, "main")]), "{own:?}");
        for label in [format!("{PART}={PART_OWN}"), format!("{}={}", labels::COPY, node.node.copy_id), format!("{}=main", labels::UNIT)] {
            assert!(own.windows(2).any(|w| w[0] == "--label" && w[1] == label), "{label} on {own:?}");
        }
    }

    /// An empty read marks its start on the daemon's clock, the one that
    /// stamps the lines, and a marked read resumes from its mark without
    /// asking the daemon's time.
    #[tokio::test]
    async fn an_empty_read_marks_the_daemons_time() {
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["ps"], r#"{"Names":"c-pg","State":"running","Labels":"weft.part=app,weft.container=pg"}"#);
        docker.answer(&["info"], "\"2024-01-01T00:00:05.000000007Z\"\n");
        let h = host(docker.clone(), false);
        let streams = h.logs(&node_ref(), "main", &LogsFrom::Tail(0)).await.unwrap();
        let daemon = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:05.000000007Z").unwrap().to_utc();
        assert_eq!(streams[0].mark, LogMark::start(daemon));

        let marks = std::collections::BTreeMap::from([("pg".to_string(), streams[0].mark)]);
        let before = docker.calls_to("info").len();
        let again = h.logs(&node_ref(), "main", &LogsFrom::After(marks)).await.unwrap();
        assert_eq!(again[0].mark, streams[0].mark, "nothing new: the mark stays");
        assert_eq!(docker.calls_to("info").len(), before, "a marked read needs no clock");
    }

    fn stop_line(status: &str, restarts: u32, oom: bool, code: i64, finished: &str) -> String {
        started_stop_line(status, restarts, oom, code, finished, "2026-10-27T12:00:00Z")
    }

    fn started_stop_line(status: &str, restarts: u32, oom: bool, code: i64, finished: &str, started: &str) -> String {
        format!(
            r#"{{"name":"/c-pg","restartCount":{restarts},"state":{{"Status":"{status}","OOMKilled":{oom},"ExitCode":{code},"StartedAt":"{started}","FinishedAt":"{finished}"}}}}"#
        )
    }

    /// The daemon's answers for one unit `main` of `wn-1`: its agent
    /// running, its app container `pg` in `app_state`, and how `pg` last
    /// stopped.
    fn unit_is(docker: &FakeDocker, app_state: &str, stop: &str) {
        docker.forget(&["ps"]);
        docker.forget(&["inspect"]);
        let agent = r#"{"Names":"c-agent","State":"running","Labels":"weft.part=agent,weft.copy=wn-1,weft.unit=main"}"#;
        let pg = format!(r#"{{"Names":"c-pg","State":"{app_state}","Labels":"weft.part=app,weft.container=pg,weft.copy=wn-1,weft.unit=main"}}"#);
        docker.answer(&["ps"], &format!("{agent}\n{pg}\n"));
        docker.answer(&["inspect"], stop);
    }

    async fn restart_seen(h: &LocalInfraHost) -> Option<UnitRestart> {
        let seen = h.observe("local", node_ref().project).await.unwrap();
        assert_eq!(seen.len(), 1, "{seen:?}");
        seen[0].restart.clone()
    }

    /// A container killed for memory reads as such while it waits to
    /// restart, and still once it runs again and Docker has cleared why;
    /// a later stop is read from Docker's events, once.
    #[tokio::test]
    async fn a_restart_keeps_its_cause_across_looks_and_asks_the_events_once() {
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["port"], "127.0.0.1:40000\n");
        docker.answer(&["info"], "\"2026-10-27T13:00:00Z\"\n");
        let h = host(docker.clone(), false);

        unit_is(&docker, "running", &stop_line("running", 0, false, 0, "0001-01-01T00:00:00Z"));
        assert_eq!(restart_seen(&h).await, None, "never brought back");

        let first = "2026-10-27T12:20:06.351466883Z";
        let first_unix = chrono::DateTime::parse_from_rfc3339(first).unwrap().timestamp();
        unit_is(&docker, "restarting", &stop_line("restarting", 1, true, 137, first));
        let oom = UnitRestart { container: "pg".into(), stopped_at_unix: first_unix, cause: RestartCause::OutOfMemory, count: 1 };
        assert_eq!(restart_seen(&h).await, Some(oom.clone()));

        unit_is(&docker, "running", &stop_line("running", 1, false, 0, first));
        assert_eq!(restart_seen(&h).await, Some(oom), "Docker cleared it; the host kept it");
        assert!(docker.calls_to("events").is_empty(), "the container's own state said why");

        let second = "2026-10-27T12:30:00.5Z";
        unit_is(&docker, "running", &stop_line("running", 2, false, 0, second));
        docker.answer(&["events"], "1793104200600000000 die 1\n");
        let crashed = restart_seen(&h).await.unwrap();
        assert_eq!((crashed.cause, crashed.count), (RestartCause::Exited { code: 1 }, 2));
        restart_seen(&h).await.unwrap();
        assert_eq!(docker.calls_to("events").len(), 1, "read once, then kept");
    }

    /// A service that crashes comes back without weft doing anything:
    /// every app container runs under Docker's `--restart unless-stopped`
    /// (an init container runs once and is removed), and while Docker
    /// brings one back the unit reads as not ready, saying it keeps
    /// restarting, then ready again once it runs.
    #[tokio::test]
    async fn a_crashed_container_is_brought_back_by_docker_and_reads_not_ready_meanwhile() {
        let node = resolved();
        let unit = node.unit("main").unwrap();
        let app = container_args(&node, unit, &unit.unit.containers[0], std::path::Path::new("/e"), ContainerRun::App, &cfg(GpuAccess::None)).unwrap();
        assert!(app.windows(2).any(|w| w == ["--restart", "unless-stopped"]), "{app:?}");
        let init = container_args(&node, unit, &unit.unit.init_containers[0], std::path::Path::new("/e"), ContainerRun::Init, &cfg(GpuAccess::None)).unwrap();
        assert!(init.iter().any(|a| a == "--rm") && !init.iter().any(|a| a == "--restart"), "{init:?}");

        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["port"], "127.0.0.1:40000\n");
        docker.answer(&["info"], "\"2026-10-27T13:00:00Z\"\n");
        let h = host(docker.clone(), false);
        let state = || async { h.observe("local", node_ref().project).await.unwrap()[0].state.clone() };
        let crashed = "2026-10-27T12:20:06Z";
        unit_is(&docker, "restarting", &stop_line("restarting", 1, false, 1, crashed));
        let UnitRunState::NotReady { why } = state().await else { panic!("a restarting container is not ready") };
        assert!(why.contains("pg keeps restarting"), "{why}");
        unit_is(&docker, "running", &stop_line("running", 1, false, 0, crashed));
        assert_eq!(state().await, UnitRunState::Ready);
    }

    /// The `--since` a look asked Docker's events from.
    fn events_since(docker: &FakeDocker, nth: usize) -> String {
        let call = &docker.calls_to("events")[nth];
        call[call.iter().position(|a| a == "--since").unwrap() + 1].clone()
    }

    /// A process inside a container killed for memory while the container
    /// runs on (Postgres restarting its backends in place) is a restart
    /// for memory, named by when Docker's events say it happened; the next
    /// look asks only for a later one, and a later one is a new restart.
    #[tokio::test]
    async fn a_process_killed_for_memory_inside_a_running_container_is_a_restart() {
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["port"], "127.0.0.1:40000\n");
        docker.answer(&["info"], "\"2026-10-27T13:00:00Z\"\n");
        let h = host(docker.clone(), false);
        let killed = started_stop_line("running", 0, true, 0, "0001-01-01T00:00:00Z", "2026-10-27T12:00:00Z");
        let oom = |at: i64| UnitRestart { container: "pg".into(), stopped_at_unix: at, cause: RestartCause::OutOfMemory, count: 0 };

        unit_is(&docker, "running", &killed);
        docker.answer(&["events"], "1793102700500000000 c-pg\n");
        assert_eq!(restart_seen(&h).await, Some(oom(1793102700)));
        assert_eq!(events_since(&docker, 0), "1793102400.000000000", "from the run's start");
        assert_eq!(restart_seen(&h).await, Some(oom(1793102700)), "the same kill");
        assert_eq!(events_since(&docker, 1), "1793102700.500000001", "only a later one");

        docker.forget(&["events"]);
        docker.answer(&["events"], "1793102760000000000 c-pg\n");
        assert_eq!(restart_seen(&h).await, Some(oom(1793102760)), "a new kill");

        // Docker's events forgot it before this host saw it: not reported,
        // never named by when the host looked.
        let fresh = host(docker.clone(), false);
        docker.forget(&["events"]);
        assert_eq!(restart_seen(&fresh).await, None);

        // A container whose state says no kill asks no events.
        let before = docker.calls_to("events").len();
        unit_is(&docker, "running", &stop_line("running", 0, false, 0, "0001-01-01T00:00:00Z"));
        assert_eq!(restart_seen(&host(docker.clone(), false)).await, None);
        assert_eq!(docker.calls_to("events").len(), before);
    }

    /// However many of a project's containers say a process inside them
    /// was killed for memory, a look reads the daemon's clock and Docker's
    /// events once, from the earliest kill not yet seen, and each
    /// container keeps only its own kills.
    #[tokio::test]
    async fn kills_inside_every_container_of_a_project_are_one_read_per_look() {
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["port"], "127.0.0.1:40000\n");
        docker.answer(&["info"], "\"2026-10-27T13:00:00Z\"\n");
        let h = host(docker.clone(), false);
        let row = |name: &str, unit: &str, part: &str| {
            format!(r#"{{"Names":"{name}","State":"running","Labels":"weft.part={part},weft.container={name},weft.copy=wn-1,weft.unit={unit}"}}"#)
        };
        let ps = [row("c-agent-a", "a", "agent"), row("c-a", "a", "app"), row("c-agent-b", "b", "agent"), row("c-b", "b", "app")].join("\n");
        docker.answer(&["ps"], &ps);
        let killed = |name: &str| {
            format!(
                r#"{{"name":"/{name}","restartCount":0,"state":{{"Status":"running","OOMKilled":true,"ExitCode":0,"StartedAt":"2026-10-27T12:00:00Z","FinishedAt":"0001-01-01T00:00:00Z"}}}}"#
            )
        };
        docker.answer(&["inspect"], &format!("{}\n{}\n", killed("c-a"), killed("c-b")));
        docker.answer(&["events"], "1793102700000000000 c-a\n1793102760000000000 c-b\n");

        let seen = h.observe("local", node_ref().project).await.unwrap();
        let at = |u: &str| seen.iter().find(|o| o.unit == u).unwrap().restart.as_ref().unwrap().stopped_at_unix;
        assert_eq!((at("a"), at("b")), (1793102700, 1793102760));
        assert_eq!((docker.calls_to("info").len(), docker.calls_to("events").len()), (1, 1));

        // The next look reads from the earlier of the two kills kept, and
        // the later kill of `b` is not taken for a new one of `a`.
        let seen = h.observe("local", node_ref().project).await.unwrap();
        let at = |u: &str| seen.iter().find(|o| o.unit == u).unwrap().restart.as_ref().unwrap().stopped_at_unix;
        assert_eq!((at("a"), at("b")), (1793102700, 1793102760));
        assert_eq!((docker.calls_to("info").len(), docker.calls_to("events").len()), (2, 2));
        let call = &docker.calls_to("events")[1];
        assert_eq!(call[call.iter().position(|a| a == "--since").unwrap() + 1], "1793102700.000000001");
    }

    /// One unit that cannot be looked at (checks labelled in a shape this
    /// weft cannot read) reads as failed, saying why, and the project's
    /// other units are still looked at.
    #[tokio::test]
    async fn one_unit_that_cannot_be_looked_at_fails_alone() {
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["port"], "127.0.0.1:40000\n");
        let h = host(docker.clone(), false);
        let row = |name: &str, unit: &str, part: &str, extra: &str| {
            format!(r#"{{"Names":"{name}","State":"running","Labels":"weft.part={part},weft.container={name},weft.copy=wn-1,weft.unit={unit}{extra}"}}"#)
        };
        let ps = [row("c-agent-a", "a", "agent", ""), row("c-a", "a", "app", ""), row("c-agent-b", "b", "agent", ""), row("c-b", "b", "app", ",weft.probes=zz")];
        docker.answer(&["ps"], &ps.join("\n"));
        let stop = |name: &str| {
            format!(
                r#"{{"name":"/{name}","restartCount":0,"state":{{"Status":"running","OOMKilled":false,"ExitCode":0,"StartedAt":"2026-10-27T12:00:00Z","FinishedAt":"0001-01-01T00:00:00Z"}}}}"#
            )
        };
        docker.answer(&["inspect"], &format!("{}\n{}\n", stop("c-a"), stop("c-b")));
        let seen = h.observe("local", node_ref().project).await.unwrap();
        let state = |u: &str| seen.iter().find(|o| o.unit == u).unwrap().state.clone();
        let UnitRunState::Failed { why } = state("b") else { panic!("{seen:?}") };
        assert!(why.contains("probe label is not hex"), "{why}");
        assert!(!matches!(state("a"), UnitRunState::Failed { .. }), "{seen:?}");
    }

    /// What the host keeps about a container goes once a look at its
    /// project no longer finds it; another project's stays.
    #[tokio::test]
    async fn what_is_kept_about_a_container_goes_with_it() {
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["port"], "127.0.0.1:40000\n");
        docker.answer(&["info"], "\"2026-10-27T13:00:00Z\"\n");
        docker.answer(&["events"], "1793102700500000000 c-pg\n");
        let h = host(docker.clone(), false);
        let other = uuid::Uuid::from_u128(7);
        h.kept.lock().insert("theirs".into(), Kept::of(other));
        unit_is(&docker, "running", &started_stop_line("running", 0, true, 0, "0001-01-01T00:00:00Z", "2026-10-27T12:00:00Z"));
        restart_seen(&h).await;
        assert!(h.kept.lock().contains_key("c-pg"));

        docker.forget(&["ps"]);
        docker.forget(&["inspect"]);
        assert!(h.observe("local", node_ref().project).await.unwrap().is_empty());
        let kept: Vec<String> = h.kept.lock().keys().cloned().collect();
        assert_eq!(kept, ["theirs"]);
    }

    #[test]
    fn the_latest_stop_of_a_container_brought_back_is_the_units_restart() {
        let stop = |name: &str, restarts: u32, finished: &str| {
            docker::ContainerStop {
                name: name.into(),
                restart_count: restarts,
                status: "running".into(),
                oom_killed: false,
                exit_code: 0,
                finished_at: Some(chrono::DateTime::parse_from_rfc3339(finished).unwrap().to_utc()),
                started_at: None,
            }
        };
        let a = stop("a", 1, "2026-01-01T00:00:01Z");
        let b = stop("b", 2, "2026-01-01T00:00:05Z");
        // Stopped later, but by hand (a restart count of 0): not a restart.
        let c = stop("c", 0, "2026-01-01T00:00:09Z");
        // Stopped by weft after a restart, and down since: its stop is not one.
        let d = docker::ContainerStop { status: "exited".into(), ..stop("d", 4, "2026-01-01T00:00:12Z") };
        let picked = latest_restart([("a", &a), ("b", &b), ("c", &c), ("d", &d)].into_iter()).unwrap();
        assert_eq!(picked.0, "b");
        assert!(latest_restart([("c", &c), ("d", &d)].into_iter()).is_none());
    }

    #[test]
    fn why_a_container_stopped_is_in_its_state_only_until_it_runs_again() {
        let stop = |status: &str, oom: bool, code: i64| docker::ContainerStop {
            name: "c".into(),
            restart_count: 1,
            status: status.into(),
            oom_killed: oom,
            exit_code: code,
            finished_at: None,
            started_at: None,
        };
        assert_eq!(cause_in_state(&stop("restarting", true, 137)), Some(RestartCause::OutOfMemory));
        assert_eq!(cause_in_state(&stop("restarting", false, 2)), Some(RestartCause::Exited { code: 2 }));
        assert_eq!(cause_in_state(&stop("restarting", true, 1)), Some(RestartCause::Exited { code: 1 }), "killed inside earlier, then crashed");
        assert_eq!(cause_in_state(&stop("running", false, 0)), None);
    }

    #[tokio::test]
    async fn terminate_keeps_only_the_disks_it_is_told_to() {
        let docker = Arc::new(FakeDocker::new());
        docker.answer(
            &["volume", "ls"],
            concat!(
                r#"{"Name":"v-data","Labels":"weft.volume=data,weft.volume-kind=disk"}"#, "\n",
                r#"{"Name":"v-cache","Labels":"weft.volume=cache,weft.volume-kind=disk"}"#, "\n",
                r#"{"Name":"v-tmp","Labels":"weft.volume=tmp,weft.volume-kind=scratch"}"#, "\n",
            ),
        );
        host(docker.clone(), false).terminate(&node_ref(), &["data".into()]).await.unwrap();
        let rm = docker.calls().into_iter().find(|c| c.starts_with(&["volume".into(), "rm".into()])).unwrap();
        assert_eq!(rm[3..], ["v-cache", "v-tmp"]);
    }

    #[tokio::test]
    async fn a_copy_s_holdings_name_what_a_terminate_removes_and_which_hold_data() {
        let docker = Arc::new(FakeDocker::new());
        docker.answer(&["ps"], r#"{"Names":"c-agent","State":"running","Labels":"weft.copy=i-api"}"#);
        docker.answer(
            &["volume", "ls"],
            concat!(
                r#"{"Name":"v-data","Labels":"weft.volume=data,weft.volume-kind=disk"}"#, "\n",
                r#"{"Name":"v-tmp","Labels":"weft.volume=tmp,weft.volume-kind=scratch"}"#, "\n",
            ),
        );
        let held = host(docker.clone(), false).holdings(&node_ref()).await.unwrap();
        assert_eq!(
            held,
            [
                Holding { kind: "container", name: "c-agent".into(), holds_data: false, delete_by_hand: "docker rm --force c-agent".into() },
                Holding { kind: "volume", name: "v-data".into(), holds_data: true, delete_by_hand: "docker volume rm v-data".into() },
                Holding { kind: "volume", name: "v-tmp".into(), holds_data: false, delete_by_hand: "docker volume rm v-tmp".into() },
            ]
        );
    }

    #[tokio::test]
    async fn a_copy_that_holds_only_kept_disks_is_still_listed() {
        let docker = Arc::new(FakeDocker::new());
        let p = uuid::Uuid::from_u128(1);
        docker.answer(
            &["ps"],
            &format!(r#"{{"Names":"a","State":"running","Labels":"weft.tenant=t,weft.project={p},weft.node=api,weft.copy=i-api"}}"#),
        );
        docker.answer(
            &["volume", "ls"],
            &format!(
                "{}\n{}\n",
                format_args!(r#"{{"Name":"v-api","Labels":"weft.tenant=t,weft.project={p},weft.node=api,weft.copy=i-api,weft.volume=data,weft.volume-kind=disk"}}"#),
                format_args!(r#"{{"Name":"v-db","Labels":"weft.tenant=t,weft.project={p},weft.node=db,weft.copy=i-db,weft.volume=data,weft.volume-kind=disk"}}"#),
            ),
        );
        let mut copies: Vec<(String, String)> =
            host(docker.clone(), false).copies().await.unwrap().copies.into_iter().map(|c| (c.node, c.copy_id)).collect();
        copies.sort();
        assert_eq!(copies, [("api".to_string(), "i-api".to_string()), ("db".to_string(), "i-db".to_string())], "each copy once, the disk-only one included");
    }

    #[test]
    fn probes_survive_the_label_round_trip() {
        let p = Probe::http("/health", 8080);
        let raw = encode_probes(Some(&p), None);
        assert!(!raw.contains(','));
        assert_eq!(decode_probes(&raw).unwrap(), (Some(p), None));
    }

    #[test]
    fn the_startup_window_is_the_probes_delay_then_a_period_per_tolerated_failure() {
        let mut p = Probe::http("/health", 8099);
        p.initial_delay_seconds = 5;
        p.period_seconds = 10;
        p.failure_threshold = 3;
        assert_eq!(startup_window(&p), chrono::TimeDelta::seconds(35));
        p.failure_threshold = 0;
        assert_eq!(startup_window(&p), chrono::TimeDelta::seconds(15), "a threshold of 0 still allows one failure, as liveness reads it");
    }

    #[test]
    fn a_failing_readiness_check_is_starting_inside_the_window_and_not_ready_after() {
        let mut p = Probe::http("/health", 8099);
        p.initial_delay_seconds = 0;
        p.period_seconds = 10;
        p.failure_threshold = 3;
        let why = "GET /health on 8099: error sending request";
        assert_eq!(
            readiness_failed("credential", why, chrono::TimeDelta::seconds(2), &p),
            UnitRunState::Starting { step: "container credential has not answered its health check yet".into() }
        );
        assert_eq!(
            readiness_failed("credential", why, chrono::TimeDelta::seconds(30), &p),
            UnitRunState::NotReady { why: format!("container credential: {why}") }
        );
    }
}
