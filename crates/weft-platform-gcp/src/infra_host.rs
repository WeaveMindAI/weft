//! Infra units on Compute Engine: one machine per unit.
//!
//! The machine runs Container-Optimized OS. Its startup script mounts the
//! unit's disks (persistent disks weft creates and attaches, formatted on
//! first use), installs the GPU driver when the unit has GPUs, and starts
//! the host agent (`weft-runtime unit-agent host`), which reads the unit
//! from the machine's metadata and runs it on the machine's Docker the
//! same way a laptop runs it. Weft asks the host agent how the unit is
//! doing and to apply a changed unit, signed as the install's core
//! account.
//!
//! The machine has no public address; the workers and the install reach
//! the unit's ports at the machine's address on the install's network,
//! and the network's firewall keeps the rest out. That address is a static
//! internal one weft reserves for the unit in the install's subnet, so it
//! outlives the machine: a new shape, disk or GPU makes a new machine at
//! the same address, and anything that copied it (a frontend's database
//! host) keeps working. It is released when the unit is removed or its
//! copy terminated, never when it is stopped.
//!
//! The machine runs as the project's own service account, never weft's:
//! what a unit's containers can ask the metadata server for is that
//! project's identity and nothing more.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Context as _;
use async_trait::async_trait;
use serde_json::{json, Value};
use weft_core::infra::wire::{LogStream, LogsFrom};
use weft_core::infra::{Container, EndpointTarget, Expose, Limits, NodeRef, ResolvedNode, ResolvedUnit, VolumeKind};
use weft_platform_traits::config::GcpPlatform;
use weft_platform_traits::unit_agent::{UnitAssignment, HOST_APPLY, HOST_LOGS, HOST_OBSERVE};
use weft_core::ports::UNIT_AGENT;
use weft_platform_traits::{EndpointAt, HeldCopies, Holding, InfraHost, UnitObservation, UnitRunState, Unread};

use crate::accounts::Access;
use crate::api::{Google, COMPUTE};
use crate::names;

/// The metadata keys the startup script and the host agent read.
// SYNC: metadata keys <-> crates/weft-runtime/src/unit_agent.rs (host)
pub const MD_UNIT: &str = "weft-unit";
pub const MD_DISKS: &str = "weft-disks";
pub const MD_GPU: &str = "weft-gpu";
pub const MD_RUNTIME_IMAGE: &str = "weft-runtime-image";
pub const MD_CORE_ACCOUNT: &str = "weft-core-account";
pub const MD_GCP_PROJECT: &str = "weft-gcp-project";
/// Where the machine's agent reaches the broker, to ask for a look at
/// its project's health when how its unit stands changes.
pub const MD_BROKER_URL: &str = "weft-broker-url";

/// The image the host agent's container was made from, handed to it by
/// the startup script that made it: fixed for the container's life, so
/// a container Docker brings back after the machine's metadata changed
/// still names the image it runs.
// SYNC: AGENT_IMAGE_ENV <-> STARTUP_SCRIPT's `docker run -e`
pub const AGENT_IMAGE_ENV: &str = "WEFT_AGENT_IMAGE";

/// The boot image of every infra machine.
const BOOT_IMAGE: &str = "projects/cos-cloud/global/images/family/cos-stable";

/// The boot disk of every infra machine, in GB.
const BOOT_DISK_GB: u64 = 20;

/// How long one call to a host agent may take.
const AGENT_CALL: Duration = Duration::from_secs(30);

const STARTUP_SCRIPT: &str = r#"#!/bin/bash
# Written by weft (crates/weft-platform-gcp/src/infra_host.rs). Runs on
# every boot: mount the unit's disks, install the GPU driver when asked,
# start the host agent.
set -eu
# Container-Optimized OS drops every incoming connection but ssh. The
# ports that may reach this machine are the network's firewall rules
# (deploy/terraform/gcp/network.tf), so the machine accepts what those
# let through: the host agent's port and the ports its units declare.
iptables -w -A INPUT -p tcp -j ACCEPT
iptables -w -A INPUT -p udp -j ACCEPT
md() { curl -sf -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1" || true; }
for disk in $(md weft-disks); do
  dev="/dev/disk/by-id/google-$disk"
  if ! blkid "$dev" >/dev/null 2>&1; then mkfs.ext4 -F -m 0 "$dev"; fi
  mkdir -p "/mnt/disks/$disk"
  mountpoint -q "/mnt/disks/$disk" || mount -o discard,defaults "$dev" "/mnt/disks/$disk"
done
if [ "$(md weft-gpu)" = "yes" ]; then
  cos-extensions install gpu
  mount --bind /var/lib/nvidia /var/lib/nvidia
  mount -o remount,exec /var/lib/nvidia
fi
image="$(md weft-runtime-image)"
export HOME=/var/lib/weft/home
mkdir -p "$HOME"
docker-credential-gcr configure-docker --registries="${image%%/*}"
docker rm -f weft-host-agent >/dev/null 2>&1 || true
docker run -d --name weft-host-agent --restart always --network host \
  -e WEFT_AGENT_IMAGE="$image" \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v /mnt/disks:/mnt/disks -v /var/lib/weft:/var/lib/weft \
  "$image" unit-agent host
"#;

/// How long a machine may take from starting to its agent answering. A
/// machine boots and starts its agent in about a minute; this leaves room
/// for a slow one.
const BOOT_WINDOW: chrono::TimeDelta = chrono::TimeDelta::minutes(10);

/// What a running machine whose agent does not answer is doing: still
/// booting while it started less than [`BOOT_WINDOW`] ago (`last_start`,
/// Compute Engine's `lastStartTimestamp`), otherwise not ready, with why.
fn agent_silent(last_start: Option<&str>, now: chrono::DateTime<chrono::Utc>, e: &anyhow::Error) -> UnitRunState {
    let silent = |also: String| UnitRunState::NotReady { why: format!("its machine's agent does not answer{also}: {e:#}") };
    let Some(at) = last_start else { return silent(String::new()) };
    match chrono::DateTime::parse_from_rfc3339(at) {
        Ok(at) if now.signed_duration_since(at) < BOOT_WINDOW => UnitRunState::Starting { step: "its machine is booting".into() },
        Ok(_) => silent(String::new()),
        Err(parse) => silent(format!(" (and when it started, '{at}', does not read: {parse})")),
    }
}

/// The label everything of a copy carries once a person kept the copy
/// through a database reset ([`InfraHost::keep`]): `copies` hands such a
/// copy back as kept, so the supervisor never sweeps it, and an apply of
/// the copy takes the label off again.
// SYNC: weft-kept <-> docs/src/running/cloud.md
const KEPT_LABEL: &str = "weft-kept";

/// What Compute Engine holds for one copy, as it listed each.
struct HeldForCopy {
    machines: Vec<Value>,
    addresses: Vec<Value>,
    disks: Vec<Value>,
}

impl HeldForCopy {
    /// Each by name, with the command that deletes it by hand.
    fn holdings(&self, gcp: &GcpPlatform) -> Vec<Holding> {
        let of = |kind: &'static str, noun: &'static str, place: String, holds_data: bool| {
            move |r: &Value| Holding {
                kind,
                name: name_of(r).to_string(),
                holds_data,
                delete_by_hand: format!("gcloud compute {noun} delete {} {place} --project {}", name_of(r), gcp.project),
            }
        };
        self.machines
            .iter()
            .map(of("machine", "instances", format!("--zone {}", gcp.zone), false))
            .chain(self.addresses.iter().map(of("address", "addresses", format!("--region {}", gcp.region), false)))
            .chain(self.disks.iter().map(of("disk", "disks", format!("--zone {}", gcp.zone), true)))
            .collect()
    }
}

pub struct ComputeInfraHost {
    google: Google,
    gcp: GcpPlatform,
    install: weft_core::infra::Install,
    /// Where a machine's agent reaches the broker ([`MD_BROKER_URL`]).
    broker_url: String,
    /// Compute Engine's API root ([`COMPUTE`], or a test's own server).
    api: String,
}

impl ComputeInfraHost {
    pub fn new(google: Google, gcp: GcpPlatform, install: weft_core::infra::Install, broker_url: String) -> Self {
        Self { google, gcp, install, broker_url, api: COMPUTE.to_string() }
    }

    fn zone_base(&self) -> String {
        format!("{}/projects/{}/zones/{}", self.api, self.gcp.project, self.gcp.zone)
    }

    /// Where the install's subnet is, and with it every unit's address.
    fn region_base(&self) -> String {
        format!("{}/projects/{}/regions/{}", self.api, self.gcp.project, self.gcp.region)
    }

    fn address_url(&self, name: &str) -> String {
        format!("{}/addresses/{name}", self.region_base())
    }

    fn instance_url(&self, name: &str) -> String {
        format!("{}/instances/{name}", self.zone_base())
    }

    async fn wait(&self, op: Value) -> anyhow::Result<Value> {
        self.google.wait(&self.zone_base(), op).await
    }

    /// Every machine of this install labeled with each of `labels`.
    async fn machines(&self, labels: &[(&str, &str)]) -> anyhow::Result<Vec<Value>> {
        let mut filter = vec![format!("labels.{}={}", weft_core::infra::INSTALL_LABEL, self.install.label_value())];
        filter.extend(labels.iter().map(|(k, v)| format!("labels.{k}={v}")));
        self.list(&self.zone_base(), "instances", &filter.join(" AND ")).await
    }

    /// Every `kind` under `base` (`instances` and `disks` in the zone,
    /// `addresses` in the region) matching `filter`, page after page.
    async fn list(&self, base: &str, kind: &str, filter: &str) -> anyhow::Result<Vec<Value>> {
        let mut out = Vec::new();
        let mut page: Option<String> = None;
        loop {
            let mut query = vec![("maxResults", "200".to_string()), ("filter", filter.to_string())];
            if let Some(token) = page.take() {
                query.push(("pageToken", token));
            }
            let listed = self.google.get_query(&format!("{base}/{kind}"), &query).await?;
            out.extend(listed.get("items").and_then(Value::as_array).into_iter().flatten().cloned());
            page = listed.get("nextPageToken").and_then(Value::as_str).map(str::to_string);
            if page.is_none() {
                return Ok(out);
            }
        }
    }

    /// Everything Compute Engine holds for the copy whose resource base is
    /// `copy`, by name: what a terminate removes, and what a person is
    /// shown before one.
    async fn held_for(&self, copy: &str) -> anyhow::Result<HeldForCopy> {
        // Only a copy's own things carry `weft-copy`.
        let labeled = format!("labels.weft-copy={copy}");
        Ok(HeldForCopy {
            machines: self.machines(&[("weft-copy", copy)]).await?,
            addresses: self.list(&self.region_base(), "addresses", &labeled).await?,
            disks: self.list(&self.zone_base(), "disks", &labeled).await?,
        })
    }

    /// Put [`KEPT_LABEL`] on `resource` (at `url`, under `base`), or take
    /// it off, when it is not so already.
    async fn mark_kept(&self, url: &str, base: &str, resource: &Value, kept: bool) -> anyhow::Result<()> {
        if label(resource, KEPT_LABEL).is_some() == kept {
            return Ok(());
        }
        let name = name_of(resource);
        let fingerprint = resource
            .get("labelFingerprint")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("'{name}' was read without its label fingerprint"))?;
        let mut labels = resource.get("labels").and_then(Value::as_object).cloned().unwrap_or_default();
        if kept {
            labels.insert(KEPT_LABEL.to_string(), json!("reset"));
        } else {
            labels.remove(KEPT_LABEL);
        }
        let op = self.google.post(&format!("{url}/setLabels"), &json!({ "labelFingerprint": fingerprint, "labels": labels })).await?;
        self.google.wait(base, op).await?;
        Ok(())
    }

    /// Remove `held`, everything Compute Engine holds for the copy whose
    /// resource base is `copy`, but the disks named in `keep_disks`.
    async fn remove_held(&self, copy: &str, held: HeldForCopy, keep_disks: &[String]) -> anyhow::Result<()> {
        for name in held.machines.iter().map(name_of) {
            if let Some(op) = self.google.delete(&self.instance_url(name)).await? {
                self.wait(op).await?;
            }
        }
        // Every unit's address, once no machine has it.
        for name in held.addresses.iter().map(name_of) {
            self.release(name).await?;
        }
        let keep: Vec<String> = keep_disks.iter().map(|d| names::unit_disk(copy, d)).collect();
        for name in held.disks.iter().map(name_of).filter(|name| !keep.iter().any(|k| k == name)) {
            if let Some(op) = self.google.delete(&format!("{}/disks/{name}", self.zone_base())).await? {
                self.wait(op).await?;
            }
        }
        Ok(())
    }

    async fn ensure_disks(&self, node: &ResolvedNode, unit: &ResolvedUnit) -> anyhow::Result<Vec<String>> {
        let base = node.node.resource_base();
        let mut attached = Vec::new();
        for v in &node.spec.volumes {
            let VolumeKind::Disk { size, class } = &v.kind else { continue };
            if !mounts(unit, &v.name) {
                continue;
            }
            let name = names::unit_disk(&base, &v.name);
            let url = format!("{}/disks/{name}", self.zone_base());
            // A disk a person kept through a reset is this copy's again.
            if let Some(disk) = self.google.get_opt(&url).await? {
                self.mark_kept(&url, &self.zone_base(), &disk, false).await?;
            } else {
                let body = json!({
                    "name": name,
                    "sizeGb": size_gb(size)?.to_string(),
                    "type": format!("zones/{}/diskTypes/{}", self.gcp.zone, class.as_deref().unwrap_or("pd-balanced")),
                    "labels": labels(&self.install, &node.node, &unit.unit.name, None),
                    // The copy the disk belongs to, whole: a label value
                    // cannot hold a node's spelling (`one.db`), and a
                    // disk a terminate kept is how `copies` still finds
                    // the copy once its machines are gone.
                    "description": serde_json::to_string(&node.node)?,
                });
                let op = self.google.post(&format!("{}/disks", self.zone_base()), &body).await?;
                self.wait(op).await?;
            }
            attached.push(v.name.clone());
        }
        Ok(attached)
    }

    /// The IP of `unit`'s reserved internal address, reserved first when
    /// it is not yet: found by its name, so a reservation an earlier apply
    /// made (one that stopped before its machine was made) is the one
    /// used, never a second. `in_use` is the address the unit's machine
    /// has now, for a machine made before weft reserved addresses:
    /// reserving that very address makes it static where it is, so the
    /// machine keeps it.
    async fn ensure_address(&self, node: &NodeRef, unit: &str, in_use: Option<&str>) -> anyhow::Result<String> {
        let name = names::unit_address(&node.resource_base(), unit);
        let url = self.address_url(&name);
        let address = match self.google.get_opt(&url).await? {
            Some(address) => {
                // One a person kept through a reset is this copy's again.
                self.mark_kept(&url, &self.region_base(), &address, false).await?;
                address
            }
            None => {
                let mut body = json!({
                    "name": name,
                    "addressType": "INTERNAL",
                    "purpose": "GCE_ENDPOINT",
                    "subnetwork": self.gcp.subnet,
                    "labels": labels(&self.install, node, unit, None),
                    // The copy the address belongs to, whole, as a disk
                    // carries it: how `copies` finds a copy whose address
                    // outlived the rest.
                    "description": serde_json::to_string(node)?,
                });
                if let Some(ip) = in_use {
                    body["address"] = json!(ip);
                }
                async {
                    let op = self.google.post(&format!("{}/addresses", self.region_base()), &body).await?;
                    self.google.wait(&self.region_base(), op).await
                }
                .await
                // Compute Engine's own refusal, kept underneath, says why
                // (the IP taken by another reservation, the subnet full, a
                // permission missing).
                .with_context(|| {
                    format!(
                        "could not reserve an internal address for unit '{unit}' of '{}' in the subnet {}",
                        node.node, self.gcp.subnet
                    )
                })?;
                self.google.get(&url).await?
            }
        };
        address
            .get("address")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| anyhow::anyhow!("the internal address '{name}' of unit '{unit}' holds no IP: {address}"))
    }

    /// Release `unit`'s reserved address. Its machine must be gone:
    /// Compute Engine refuses to release an address a machine still has.
    async fn release_address(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
        self.release(&names::unit_address(&node.resource_base(), unit)).await
    }

    async fn release(&self, name: &str) -> anyhow::Result<()> {
        if let Some(op) = self.google.delete(&self.address_url(name)).await? {
            self.google.wait(&self.region_base(), op).await?;
        }
        Ok(())
    }

    /// Every metadata item weft writes on a unit's machine: what the
    /// startup script and the host agent read. Written whole when the
    /// machine is made, and written again over a machine that exists each
    /// time weft applies its unit ([`Self::refresh_machine`]), so a
    /// machine an older weft made boots this install's agent from its
    /// next start on.
    fn machine_metadata(&self, node: &ResolvedNode, unit: &ResolvedUnit, disks: &[String], gpus: u32) -> anyhow::Result<Vec<(&'static str, String)>> {
        let assignment = serde_json::to_string(&UnitAssignment { node: node.clone(), unit: unit.unit.name.clone() })?;
        Ok(vec![
            ("startup-script", STARTUP_SCRIPT.to_string()),
            (MD_UNIT, assignment),
            (MD_DISKS, disks.join(" ")),
            (MD_GPU, String::from(if gpus > 0 { "yes" } else { "no" })),
            (MD_RUNTIME_IMAGE, self.gcp.runtime_image.clone()),
            (MD_CORE_ACCOUNT, self.gcp.core_service_account.clone()),
            (MD_GCP_PROJECT, self.gcp.project.clone()),
            (MD_BROKER_URL, self.broker_url.clone()),
        ])
    }

    fn instance_body(&self, node: &ResolvedNode, unit: &ResolvedUnit, disks: &[String], account: &str, ip: &str) -> anyhow::Result<Value> {
        let shape = machine_shape(&self.gcp.zone, unit)?;
        let base = node.node.resource_base();
        let metadata: Vec<Value> =
            self.machine_metadata(node, unit, disks, shape.gpus)?.into_iter().map(|(key, value)| json!({ "key": key, "value": value })).collect();
        let mut attached = vec![json!({
            "boot": true,
            "autoDelete": true,
            "initializeParams": { "sourceImage": BOOT_IMAGE, "diskSizeGb": BOOT_DISK_GB.to_string() },
        })];
        for d in disks {
            attached.push(json!({
                "source": format!("zones/{}/disks/{}", self.gcp.zone, names::unit_disk(&base, d)),
                "deviceName": d,
                // A disk outlives its machine: terminate deletes it.
                "autoDelete": false,
            }));
        }
        let mut body = json!({
            "name": names::unit_machine(&base, &unit.unit.name),
            "machineType": format!("zones/{}/machineTypes/{}", self.gcp.zone, shape.machine_type),
            "labels": labels(&self.install, &node.node, &unit.unit.name, Some(&unit.hash)),
            "disks": attached,
            "networkInterfaces": [{ "network": self.gcp.network, "subnetwork": self.gcp.subnet, "networkIP": ip }],
            "tags": { "items": [self.gcp.infra_network_tag] },
            "serviceAccounts": [{ "email": account, "scopes": ["https://www.googleapis.com/auth/cloud-platform"] }],
            "metadata": { "items": metadata },
        });
        if let Some(kind) = &shape.accelerator {
            body["guestAccelerators"] = json!([{ "acceleratorType": format!("zones/{}/acceleratorTypes/{kind}", self.gcp.zone), "acceleratorCount": shape.gpus }]);
        }
        if shape.gpus > 0 {
            // A machine with a GPU cannot move to another host live, whether
            // the GPU is attached (N1) or comes with the machine type (G2).
            body["scheduling"] = json!({ "onHostMaintenance": "TERMINATE", "automaticRestart": true });
        }
        Ok(body)
    }

    /// Create the machine for `unit` at `ip`, its reserved address. Right
    /// after its account is new, Compute Engine may not know the account
    /// yet; that is waited out.
    async fn create_machine(&self, node: &ResolvedNode, unit: &ResolvedUnit, disks: &[String], account: &str, ip: &str) -> anyhow::Result<()> {
        let body = self.instance_body(node, unit, disks, account, ip)?;
        let url = format!("{}/instances", self.zone_base());
        crate::accounts::until_account_is_known(|| async {
            let op = self.google.post(&url, &body).await?;
            self.wait(op).await
        })
        .await?;
        Ok(())
    }

    /// Call the host agent of a running machine, signed as weft.
    async fn agent(&self, machine: &Value, method: reqwest::Method, path: &str) -> anyhow::Result<reqwest::Response> {
        let ip = internal_ip(machine).ok_or_else(|| anyhow::anyhow!("the machine {} has no address yet", name_of(machine)))?;
        let base = format!("http://{ip}:{UNIT_AGENT}");
        let token = self.google.tokens().id_token(&base).await?;
        let resp = self
            .google
            .http()
            .request(method, format!("{base}{path}"))
            .bearer_auth(token)
            .timeout(AGENT_CALL)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            anyhow::bail!("the host agent of {} answered {status}: {}", name_of(machine), resp.text().await.unwrap_or_default());
        }
        Ok(resp)
    }

    async fn machine(&self, node: &NodeRef, unit: &str) -> anyhow::Result<Option<Value>> {
        self.google.get_opt(&self.instance_url(&names::unit_machine(&node.resource_base(), unit))).await
    }

    /// Wait until the unit's machine, which is stopping, is off (or gone).
    /// No deadline: a stop is a person's wait, and Compute Engine ends one
    /// by itself once the guest has had its time to shut down; a slow one
    /// says so in the log. A machine that is no longer stopping and not off
    /// was started again meanwhile (from the console, by its own restart
    /// policy), and that fails the stop, naming what it found.
    async fn until_off(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
        let started = tokio::time::Instant::now();
        let mut said = started;
        loop {
            let Some(machine) = self.machine(node, unit).await? else { return Ok(()) };
            let status = machine.get("status").and_then(Value::as_str).unwrap_or_default();
            if is_off(status) {
                return Ok(());
            }
            if !matches!(status, "STOPPING" | "SUSPENDING") {
                anyhow::bail!(
                    "machine '{}' was being stopped and is {status} now: something started it again meanwhile; stop it again once it is up",
                    name_of(&machine)
                );
            }
            if said.elapsed() >= STOP_BREADCRUMB {
                said = tokio::time::Instant::now();
                tracing::info!(
                    target: "weft_platform_gcp::infra_host",
                    machine = %name_of(&machine), %status, waited_secs = started.elapsed().as_secs(),
                    "still waiting for the machine to be off"
                );
            }
            tokio::time::sleep(STOP_POLL).await;
        }
    }

    /// Bring a machine that is kept for `unit` up to date: its metadata
    /// to [`Self::machine_metadata`] in one write (the unit it runs, and
    /// this install's agent image and startup script, which a machine an
    /// older weft made still names), and its hash label to the unit's.
    /// Each is written only when something in it differs, each once
    /// against the fingerprint `machine` was read with.
    async fn refresh_machine(&self, machine: &Value, node: &ResolvedNode, unit: &ResolvedUnit, disks: &[String], gpus: u32) -> anyhow::Result<()> {
        let name = name_of(machine);
        let items: &[Value] = machine.pointer("/metadata/items").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default();
        if let Some(items) = metadata_update(items, &self.machine_metadata(node, unit, disks, gpus)?) {
            let fingerprint = machine
                .pointer("/metadata/fingerprint")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("machine '{name}' was read without its metadata fingerprint"))?;
            let op = self
                .google
                .post(&format!("{}/setMetadata", self.instance_url(name)), &json!({ "fingerprint": fingerprint, "items": items }))
                .await?;
            self.wait(op).await?;
        }
        // Its labels are written whole, so a machine a person kept through
        // a reset loses that mark here: it is this copy's again.
        if label(machine, "weft-unit-hash") != Some(&unit.hash[..unit.hash.len().min(63)]) || label(machine, KEPT_LABEL).is_some() {
            let fingerprint = machine
                .get("labelFingerprint")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("machine '{name}' was read without its label fingerprint"))?;
            let op = self
                .google
                .post(
                    &format!("{}/setLabels", self.instance_url(name)),
                    &json!({ "labelFingerprint": fingerprint, "labels": labels(&self.install, &node.node, &unit.unit.name, Some(&unit.hash)) }),
                )
                .await?;
            self.wait(op).await?;
        }
        Ok(())
    }

    /// Bring `unit`'s machine to what it should be, given its disks and the
    /// account it runs as: made at its reserved address when it has none,
    /// made again there when its shape, disks or GPU changed, or when it is
    /// not at that address, else refreshed and started.
    async fn place_machine(&self, node: &ResolvedNode, resolved: &ResolvedUnit, disks: &[String], account: &str) -> anyhow::Result<()> {
        let unit = resolved.unit.name.as_str();
        let Some(machine) = self.machine(&node.node, unit).await? else {
            let ip = self.ensure_address(&node.node, unit, None).await?;
            return self.create_machine(node, resolved, disks, account, &ip).await;
        };
        // A machine made before weft reserved addresses has none yet: the
        // one it has is reserved for it here.
        let ip = self.ensure_address(&node.node, unit, internal_ip(&machine)).await?;
        let want = machine_shape(&self.gcp.zone, resolved)?;
        let has_type = machine.get("machineType").and_then(Value::as_str).unwrap_or_default();
        let same_disks = {
            let attached: Vec<&str> = machine
                .get("disks")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|d| d.get("deviceName").and_then(Value::as_str))
                .collect();
            disks.iter().all(|d| attached.contains(&d.as_str()))
        };
        let has_gpus = machine
            .pointer("/guestAccelerators/0")
            .map(|a| {
                let kind = a.get("acceleratorType").and_then(Value::as_str).unwrap_or_default();
                (kind.rsplit('/').next().unwrap_or_default().to_string(), a.get("acceleratorCount").and_then(Value::as_u64).unwrap_or(0) as u32)
            });
        // Only an attached GPU is compared: a G2 machine's GPUs come with its
        // type, which is compared already, and what Compute Engine reports
        // for them is not what weft set.
        let gpus_differ = want.accelerator.is_some() && has_gpus != want.accelerator.clone().map(|k| (k, want.gpus));
        // A machine away from its reserved address was moved by something
        // other than weft; it is made again there, as a changed one is.
        let moved = internal_ip(&machine) != Some(ip.as_str());
        if !has_type.ends_with(&format!("/{}", want.machine_type)) || !same_disks || gpus_differ || moved {
            // A new shape, a new disk or an accelerator is a new machine;
            // its disks and its address carry over (neither is deleted
            // with it).
            if let Some(op) = self.google.delete(&self.instance_url(name_of(&machine))).await? {
                self.wait(op).await?;
            }
            return self.create_machine(node, resolved, disks, account, &ip).await;
        }
        self.refresh_machine(&machine, node, resolved, disks, want.gpus).await?;
        match machine.get("status").and_then(Value::as_str) {
            // Its agent applies the unit again; the agent itself stays the
            // one its machine booted, until the machine restarts.
            Some("RUNNING") => {
                self.agent(&machine, reqwest::Method::POST, HOST_APPLY).await?;
            }
            _ => {
                // Its agent applies the unit as it boots.
                let op = self.google.post(&format!("{}/start", self.instance_url(name_of(&machine))), &json!({})).await?;
                self.wait(op).await?;
            }
        }
        Ok(())
    }
}

/// What machine a unit gets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shape {
    pub machine_type: String,
    /// The GPU kind attached to the machine, when the machine type does
    /// not already come with it (N1 does not; G2 does, so `None`).
    pub accelerator: Option<String>,
    pub gpus: u32,
}

/// The machine for `unit`. A `machine.type` is used as is. Otherwise the
/// numbers are `machine.cpu` and `machine.memory`, each unset one being
/// the sum of the containers' own limits (or the largest init
/// container's, which runs alone), and the machine is the cheapest that
/// holds them: one of the shared-core E2 types, or an E2 custom shape
/// (an even number of CPUs from 2, memory in 256 MB steps between half a
/// GB and 8 GB per CPU). For GPUs it is the family the accelerator
/// attaches to (N1 for the `nvidia-tesla-*` kinds, G2 for `nvidia-l4`),
/// at the cheapest type that holds its CPUs and memory.
/// Refuse a node this platform cannot run, naming what to change: a unit
/// that runs a process (`weft_core::infra::Process`), which runs on the
/// machine weft runs on, which only a local install has; a unit no machine
/// of `zone` holds.
fn runnable(zone: &str, node: &ResolvedNode) -> Result<(), String> {
    for u in &node.units {
        if u.unit.process.is_some() {
            return Err(format!(
                "infra node '{}': unit '{}' runs a process, which runs on the machine weft runs on, and only a local \
                 install has one; this install runs on Google Cloud, so run this node on a local install",
                weft_core::project::plain_id(&node.node.node),
                u.unit.name
            ));
        }
        machine_shape(zone, u).map_err(|e| format!("{e:#}"))?;
    }
    Ok(())
}

pub fn machine_shape(_zone: &str, unit: &ResolvedUnit) -> anyhow::Result<Shape> {
    let m = &unit.unit.machine;
    if let Some(kind) = &m.kind {
        anyhow::ensure!(
            !kind.is_empty() && kind.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'),
            "unit '{}' asks for machine type '{kind}'; a Compute Engine machine type is lowercase letters, digits and dashes (e2-micro, n2-standard-8)",
            unit.unit.name
        );
        let gpus = m.gpu.as_ref().map_or(0, |g| g.count);
        // These families come with their GPUs; any other takes them
        // attached.
        let built_in = ["a2-", "a3-", "a4-", "g2-", "g4-"].iter().any(|f| kind.starts_with(f));
        let accelerator = m.gpu.as_ref().filter(|_| !built_in).map(|g| g.kind.clone());
        return Ok(Shape { machine_type: kind.clone(), accelerator, gpus });
    }
    let cpus = match &m.cpu {
        Some(c) => parse_cpus(c)?,
        None => containers_need(unit, |l| l.cpu.as_deref(), parse_cpus)?,
    };
    let memory_mb = match &m.memory {
        Some(mem) => parse_mb(mem)?,
        None => containers_need(unit, |l| l.memory.as_deref(), |raw| parse_mb(raw).map(f64::from))?.ceil() as u32,
    };
    if let Some(gpu) = &m.gpu {
        anyhow::ensure!(gpu.count >= 1, "unit '{}' asks for 0 GPUs", unit.unit.name);
        return gpu_shape(&unit.unit.name, &gpu.kind, gpu.count, cpus, memory_mb);
    }
    // The shared-core types: the share of a CPU each sustains, and its
    // memory in MB. Each is cheaper than any custom shape that holds as
    // much.
    const SHARED: [(&str, f64, u32); 3] = [("e2-micro", 0.25, 1024), ("e2-small", 0.5, 2048), ("e2-medium", 1.0, 4096)];
    if let Some((name, ..)) = SHARED.iter().find(|&&(_, c, mb)| cpus <= c && memory_mb <= mb) {
        return Ok(Shape { machine_type: (*name).into(), accelerator: None, gpus: 0 });
    }
    let cpus = (cpus.ceil() as u32).max(2).div_ceil(2) * 2;
    let floor = cpus * 512;
    let ceiling = cpus * 8 * 1024;
    let mb = memory_mb.max(floor).div_ceil(256) * 256;
    anyhow::ensure!(
        mb <= ceiling,
        "unit '{}' asks for {} MB on {cpus} CPUs; an E2 machine holds at most 8 GB per CPU, so raise machine.cpu",
        unit.unit.name,
        memory_mb
    );
    Ok(Shape { machine_type: format!("e2-custom-{cpus}-{mb}"), accelerator: None, gpus: 0 })
}

/// What `unit`'s containers' own limits add up to, read by `pick` and
/// `parse`: the containers run side by side, so theirs are summed, and
/// an init container runs alone, so only the largest counts. A
/// container with no limit adds nothing.
fn containers_need(unit: &ResolvedUnit, pick: fn(&Limits) -> Option<&str>, parse: fn(&str) -> anyhow::Result<f64>) -> anyhow::Result<f64> {
    let each = |cs: &[Container]| cs.iter().filter_map(|c| pick(&c.limits)).map(parse).collect::<anyhow::Result<Vec<f64>>>();
    let side_by_side: f64 = each(&unit.unit.containers)?.into_iter().sum();
    let alone = each(&unit.unit.init_containers)?.into_iter().fold(0.0, f64::max);
    Ok(side_by_side.max(alone))
}

// The GPU machines Compute Engine offers, as its GPU machine types page
// lists them (docs.cloud.google.com/compute/docs/gpus). The page no longer
// lists the P100, so weft does not attach it.

/// The most vCPUs and memory (GB) an N1 machine may have with `count`
/// GPUs of `kind` attached, or `None` when that pairing does not exist.
fn n1_limits(kind: &str, count: u32) -> Option<(u32, u32)> {
    Some(match (kind, count) {
        ("nvidia-tesla-t4", 1 | 2) => (48, 312),
        ("nvidia-tesla-t4", 4) => (96, 624),
        ("nvidia-tesla-p4", 1) => (24, 156),
        ("nvidia-tesla-p4", 2) => (48, 312),
        ("nvidia-tesla-p4", 4) => (96, 624),
        ("nvidia-tesla-v100", 1) => (12, 78),
        ("nvidia-tesla-v100", 2) => (24, 156),
        ("nvidia-tesla-v100", 4) => (48, 312),
        ("nvidia-tesla-v100", 8) => (96, 624),
        _ => return None,
    })
}

/// The predefined N1 types a GPU attaches to: name, vCPUs, memory in MB.
fn n1_types() -> impl Iterator<Item = (String, u32, u32)> {
    const SIZES: [u32; 8] = [1, 2, 4, 8, 16, 32, 64, 96];
    // Memory per vCPU in MB: standard 3.75 GB, highmem 6.5 GB.
    let family = |name: &'static str, per_cpu_mb: u32, from: u32| {
        SIZES.into_iter().filter(move |&n| n >= from).map(move |n| (format!("n1-{name}-{n}"), n, n * per_cpu_mb))
    };
    family("standard", 3840, 1).chain(family("highmem", 6656, 2))
}

/// The G2 types (each with its own L4 GPUs): name, GPUs, vCPUs, memory GB.
const G2_TYPES: [(&str, u32, u32, u32); 8] = [
    ("g2-standard-4", 1, 4, 16),
    ("g2-standard-8", 1, 8, 32),
    ("g2-standard-12", 1, 12, 48),
    ("g2-standard-16", 1, 16, 64),
    ("g2-standard-24", 2, 24, 96),
    ("g2-standard-32", 1, 32, 128),
    ("g2-standard-48", 4, 48, 192),
    ("g2-standard-96", 8, 96, 384),
];

/// The cheapest machine carrying `count` GPUs of `kind` whose CPUs and
/// memory hold the request, refused naming the largest there is when
/// none does. "Cheapest" weighs one vCPU as 7.5 GB of memory, about
/// their price ratio on N1 and G2.
fn gpu_shape(unit: &str, kind: &str, count: u32, cpus: f64, memory_mb: u32) -> anyhow::Result<Shape> {
    let cpus = (cpus.ceil() as u32).max(1);
    let cost = |c: u32, mb: u32| u64::from(c) * 7680 + u64::from(mb);
    let fits = |c: u32, mb: u32| c >= cpus && mb >= memory_mb;
    let asked = format!("unit '{unit}' asks for {count} {kind} with {cpus} CPUs and {memory_mb} MB");
    if kind.starts_with("nvidia-tesla-") {
        let Some((max_cpus, max_gb)) = n1_limits(kind, count) else {
            anyhow::bail!("{asked}; Compute Engine attaches nvidia-tesla-t4 and -p4 in 1, 2 or 4, and nvidia-tesla-v100 in 1, 2, 4 or 8");
        };
        let best = n1_types()
            .filter(|&(_, c, mb)| c <= max_cpus && mb <= max_gb * 1024 && fits(c, mb))
            .min_by_key(|&(_, c, mb)| cost(c, mb));
        let Some((machine_type, _, _)) = best else {
            anyhow::bail!("{asked}; an N1 machine with {count} of them holds at most {max_cpus} CPUs and {max_gb} GB, so lower machine.cpu or machine.memory, or ask for more GPUs");
        };
        return Ok(Shape { machine_type, accelerator: Some(kind.to_string()), gpus: count });
    }
    if kind == "nvidia-l4" {
        let best = G2_TYPES
            .iter()
            .filter(|&&(_, g, c, gb)| g == count && fits(c, gb * 1024))
            .min_by_key(|&&(_, _, c, gb)| cost(c, gb * 1024));
        let Some(&(machine_type, ..)) = best else {
            anyhow::bail!("{asked}; a G2 machine has 1, 2, 4 or 8 of them, with 1 up to 32 CPUs and 128 GB, 2 with 24 CPUs and 96 GB, 4 with 48 CPUs and 192 GB, 8 with 96 CPUs and 384 GB");
        };
        return Ok(Shape { machine_type: machine_type.into(), accelerator: None, gpus: count });
    }
    anyhow::bail!("unit '{unit}' asks for GPU kind '{kind}'; the kinds weft attaches on Compute Engine are nvidia-l4, nvidia-tesla-t4, nvidia-tesla-p4 and nvidia-tesla-v100")
}

fn parse_cpus(raw: &str) -> anyhow::Result<f64> {
    let raw = raw.trim();
    match raw.strip_suffix('m') {
        Some(milli) => Ok(milli.parse::<f64>()? / 1000.0),
        None => raw.parse::<f64>().map_err(|_| anyhow::anyhow!("'{raw}' is not a CPU count")),
    }
}

/// What the agent on `machine` (running a unit of `node`) said of its
/// unit. One that does not read is an agent an older weft started: a
/// machine boots the current agent only from its next start, so the unit
/// reads as failed with a message saying to stop and start the node
/// (`failed` builds that unit's observation). Failing that one unit, not
/// the project's whole observation, is deliberate: every other node keeps
/// being observed, and the stop the message names (which observes the
/// project first) goes through.
fn agent_observations(
    machine: &str,
    node: &str,
    printed: &[u8],
    failed: impl FnOnce(UnitRunState) -> UnitObservation,
) -> Vec<UnitObservation> {
    serde_json::from_slice(printed).unwrap_or_else(|e| {
        vec![failed(UnitRunState::Failed {
            why: format!(
                "the agent on machine '{machine}' answered in a shape this weft does not read ({e}): it is an older weft's agent. \
                 Stop and start the node so the machine boots this weft's: `weft infra stop --infra {node}` then \
                 `weft infra start --infra {node}` (with `--instance <id>` for an instance's copy)"
            ),
        })]
    })
}

fn parse_mb(raw: &str) -> anyhow::Result<u32> {
    let mib = weft_core::infra::memory_mib(raw).ok_or_else(|| anyhow::anyhow!("'{}' is not a memory size (write it like 512Mi or 4Gi)", raw.trim()))?;
    Ok(mib.ceil() as u32)
}

/// A disk size in whole GB (`10Gi`, `500Mi` rounds up to 1).
pub fn size_gb(raw: &str) -> anyhow::Result<u64> {
    Ok(u64::from(parse_mb(raw)?).div_ceil(1024).max(1))
}

fn mounts(unit: &ResolvedUnit, volume: &str) -> bool {
    unit.unit.containers.iter().chain(unit.unit.init_containers.iter()).any(|c| c.mounts.iter().any(|m| m.volume == volume))
}

/// Labels on everything of `unit` of `node` (a label value holds at most
/// 63 lowercase letters, digits, `-` and `_`).
fn labels(install: &weft_core::infra::Install, node: &NodeRef, unit: &str, hash: Option<&str>) -> Value {
    let mut l = json!({
        weft_core::infra::INSTALL_LABEL: install.label_value(),
        "weft-project": node.project.simple().to_string(),
        "weft-copy": node.resource_base(),
        "weft-unit": unit,
    });
    if let Some(h) = hash {
        l["weft-unit-hash"] = json!(&h[..h.len().min(63)]);
    }
    l
}

/// The copy a disk or an address (`kind`) belongs to, from its
/// description. Every one of a copy's is created with one, so one without
/// it is refused loudly.
fn described_copy(kind: &str, resource: &Value) -> anyhow::Result<NodeRef> {
    let raw = resource
        .get("description")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("{kind} '{}' carries no description naming its copy", name_of(resource)))?;
    serde_json::from_str(raw).map_err(|e| anyhow::anyhow!("{kind} '{}': its description is not a copy: {e}", name_of(resource)))
}

/// How often a stop someone else asked for is looked at until it lands,
/// and how often a slow one is mentioned in the log.
const STOP_POLL: std::time::Duration = std::time::Duration::from_secs(2);
const STOP_BREADCRUMB: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether a machine in `status` is off: it runs nothing and bills no
/// compute.
fn is_off(status: &str) -> bool {
    matches!(status, "TERMINATED" | "SUSPENDED")
}

fn name_of(machine: &Value) -> &str {
    machine.get("name").and_then(Value::as_str).unwrap_or_default()
}

fn internal_ip(machine: &Value) -> Option<&str> {
    machine.pointer("/networkInterfaces/0/networkIP").and_then(Value::as_str)
}

fn label<'a>(machine: &'a Value, key: &str) -> Option<&'a str> {
    machine.get("labels").and_then(|l| l.get(key)).and_then(Value::as_str)
}

/// A machine's metadata `items` with each of `wanted` set to its value,
/// every other item kept as it is, or `None` when every one already
/// holds it (nothing to write).
fn metadata_update(items: &[Value], wanted: &[(&str, String)]) -> Option<Vec<Value>> {
    let mut out = items.to_vec();
    let mut changed = false;
    for (key, value) in wanted {
        let item = json!({ "key": key, "value": value });
        match out.iter_mut().find(|i| i.get("key").and_then(Value::as_str) == Some(*key)) {
            Some(had) if had.get("value").and_then(Value::as_str) == Some(value.as_str()) => {}
            Some(had) => {
                *had = item;
                changed = true;
            }
            None => {
                out.push(item);
                changed = true;
            }
        }
    }
    changed.then_some(out)
}

/// The unit a machine was given, from its metadata. None for a machine
/// that carries no assignment (one of the install's own); an assignment
/// that does not read is an error naming the machine, never a silent
/// skip, and each caller says what that error stops.
fn assignment(machine: &Value) -> anyhow::Result<Option<UnitAssignment>> {
    let Some(item) = machine
        .pointer("/metadata/items")
        .and_then(Value::as_array)
        .and_then(|items| items.iter().find(|i| i.get("key").and_then(Value::as_str) == Some(MD_UNIT)))
    else {
        return Ok(None);
    };
    let raw = item
        .get("value")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("machine '{}': its '{MD_UNIT}' metadata has no text value", name_of(machine)))?;
    serde_json::from_str(raw)
        .map(Some)
        .map_err(|e| anyhow::anyhow!("machine '{}': its '{MD_UNIT}' metadata is not a unit assignment: {e}", name_of(machine)))
}

#[async_trait]
impl InfraHost for ComputeInfraHost {
    fn check(&self, node: &ResolvedNode) -> Result<(), String> {
        runnable(&self.gcp.zone, node)
    }

    async fn apply_unit(&self, node: &ResolvedNode, unit: &str) -> anyhow::Result<()> {
        let resolved = node.unit(unit).ok_or_else(|| anyhow::anyhow!("node '{}' declares no unit '{unit}'", node.node.node))?;
        let account = crate::accounts::ensure_project_account(&self.google, &self.gcp, node.node.project, &[Access::ImageRegistry, Access::Logging]).await?;
        let disks = self.ensure_disks(node, resolved).await?;
        self.place_machine(node, resolved, &disks, &account).await
    }

    /// Returns once the machine is off: a stop someone else asked for (a
    /// supervisor that lost the project mid-stop, a person in the console)
    /// is waited out rather than taken as done, so nothing records the unit
    /// stopped while its machine still runs and bills.
    async fn stop_unit(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
        let Some(machine) = self.machine(node, unit).await? else { return Ok(()) };
        match machine.get("status").and_then(Value::as_str) {
            Some(status) if is_off(status) => return Ok(()),
            Some("STOPPING" | "SUSPENDING") => {}
            _ => {
                let op = self.google.post(&format!("{}/stop", self.instance_url(name_of(&machine))), &json!({})).await?;
                self.wait(op).await?;
            }
        }
        self.until_off(node, unit).await
    }

    /// The unit's machine and its address go; its disks stay.
    async fn remove_unit(&self, node: &NodeRef, unit: &str) -> anyhow::Result<()> {
        if let Some(op) = self.google.delete(&self.instance_url(&names::unit_machine(&node.resource_base(), unit))).await? {
            self.wait(op).await?;
        }
        self.release_address(node, unit).await
    }

    async fn terminate(&self, node: &NodeRef, keep_disks: &[String]) -> anyhow::Result<()> {
        let copy = node.resource_base();
        let held = self.held_for(&copy).await?;
        self.remove_held(&copy, held, keep_disks).await
    }

    // Decided and removed from one listing: nothing made between the two
    // can go unseen.
    async fn terminate_listed(&self, node: &NodeRef, listed: &[Holding]) -> anyhow::Result<()> {
        let copy = node.resource_base();
        let held = self.held_for(&copy).await?;
        weft_platform_traits::refuse_unlisted(node, &held.holdings(&self.gcp), listed)?;
        self.remove_held(&copy, held, &[]).await
    }

    async fn holdings(&self, node: &NodeRef) -> anyhow::Result<Vec<Holding>> {
        Ok(self.held_for(&node.resource_base()).await?.holdings(&self.gcp))
    }

    async fn keep(&self, node: &NodeRef) -> anyhow::Result<()> {
        let held = self.held_for(&node.resource_base()).await?;
        for m in &held.machines {
            self.mark_kept(&self.instance_url(name_of(m)), &self.zone_base(), m, true).await?;
        }
        for a in &held.addresses {
            self.mark_kept(&self.address_url(name_of(a)), &self.region_base(), a, true).await?;
        }
        for d in &held.disks {
            self.mark_kept(&format!("{}/disks/{}", self.zone_base(), name_of(d)), &self.zone_base(), d, true).await?;
        }
        Ok(())
    }

    async fn observe(&self, _tenant: &str, project: uuid::Uuid) -> anyhow::Result<Vec<UnitObservation>> {
        let mut out = Vec::new();
        for m in self.machines(&[("weft-project", &project.simple().to_string())]).await? {
            // Every machine labeled with a project is one of its units.
            let a = assignment(&m)?.ok_or_else(|| {
                anyhow::anyhow!("machine '{}' is labeled for project {project} but carries no '{MD_UNIT}' metadata", name_of(&m))
            })?;
            let hash = a.node.unit(&a.unit).map(|u| u.hash.clone()).unwrap_or_default();
            // What the machine says alone, with no agent to read its
            // containers: no restart of theirs is known.
            let at = |state| UnitObservation { copy_id: a.node.node.copy_id.clone(), unit: a.unit.clone(), hash: hash.clone(), state, restart: None };
            match m.get("status").and_then(Value::as_str) {
                Some("RUNNING") => match self.agent(&m, reqwest::Method::GET, HOST_OBSERVE).await {
                    // A reply cut off mid-body is the agent not answering,
                    // for this machine alone.
                    Ok(resp) => match resp.bytes().await {
                        Ok(printed) => out.extend(agent_observations(name_of(&m), &a.node.node.node, &printed, at)),
                        Err(e) => out.push(at(agent_silent(m.get("lastStartTimestamp").and_then(Value::as_str), chrono::Utc::now(), &e.into()))),
                    },
                    // Its agent answers as soon as the machine has booted, and
                    // says from there what it is doing; past a boot's time,
                    // an agent that does not answer is a fault to name.
                    Err(e) => out.push(at(agent_silent(m.get("lastStartTimestamp").and_then(Value::as_str), chrono::Utc::now(), &e))),
                },
                Some("PROVISIONING" | "STAGING") => {
                    out.push(at(UnitRunState::Starting { step: "Compute Engine is creating its machine".into() }))
                }
                Some("REPAIRING") => out.push(at(UnitRunState::NotReady { why: "Compute Engine is repairing its machine".into() })),
                _ => out.push(at(UnitRunState::Stopped)),
            }
        }
        Ok(out)
    }

    async fn copies(&self) -> anyhow::Result<HeldCopies> {
        // A machine, disk or address that cannot be read as part of a
        // copy cannot be judged, so it is handed back by name beside the
        // copies; failing the whole listing would stop every other
        // copy's sweep. (`observe`, which asks about one project, fails
        // loudly instead.)
        let mut seen = BTreeMap::new();
        let mut unread = Vec::new();
        // A copy is kept when everything of it carries the kept mark: one
        // an apply took back in part is a project's again.
        let mut kept = std::collections::BTreeSet::new();
        let mut unmarked = std::collections::BTreeSet::new();
        for m in self.machines(&[]).await? {
            match assignment(&m) {
                Ok(Some(a)) => {
                    let among = if label(&m, KEPT_LABEL).is_some() { &mut kept } else { &mut unmarked };
                    among.insert(a.node.node.copy_id.clone());
                    seen.insert(a.node.node.copy_id.clone(), a.node.node);
                }
                // A machine of the install's own (a build's) names no copy.
                Ok(None) if label(&m, "weft-copy").is_none() => {}
                Ok(None) => unread.push(Unread {
                    kind: "machine",
                    name: name_of(&m).to_string(),
                    why: format!("it is labelled as part of a copy and carries no '{MD_UNIT}' metadata saying which unit it runs"),
                }),
                Err(e) => unread.push(Unread { kind: "machine", name: name_of(&m).to_string(), why: format!("{e:#}") }),
            }
        }
        // A terminated copy that kept disks has no machine left; its
        // disks name it, as its addresses do when a terminate stopped
        // before releasing them. Only a copy's disks and addresses carry
        // `weft-copy` (the install's own machine disks do not).
        let install = format!("labels.{}={}", weft_core::infra::INSTALL_LABEL, self.install.label_value());
        let disks = self.list(&self.zone_base(), "disks", &install).await?;
        let addresses = self.list(&self.region_base(), "addresses", &install).await?;
        for (kind, r) in disks.iter().map(|d| ("disk", d)).chain(addresses.iter().map(|a| ("address", a))).filter(|(_, r)| label(r, "weft-copy").is_some()) {
            match described_copy(kind, r) {
                Ok(copy) => {
                    let among = if label(r, KEPT_LABEL).is_some() { &mut kept } else { &mut unmarked };
                    among.insert(copy.copy_id.clone());
                    seen.entry(copy.copy_id.clone()).or_insert(copy);
                }
                Err(e) => unread.push(Unread { kind, name: name_of(r).to_string(), why: format!("{e:#}") }),
            }
        }
        let (kept, copies) = seen.into_values().partition(|c| kept.contains(&c.copy_id) && !unmarked.contains(&c.copy_id));
        Ok(HeldCopies { copies, kept, unread })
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
                same_network: matches!(ep.expose, Expose::SameNetwork)
                    .then(|| url.split_once("://").map_or(url.as_str(), |(_, r)| r).split('/').next().unwrap_or_default().to_string()),
            }),
            EndpointTarget::Unit { unit, container, port } => {
                let number = node
                    .unit(unit)
                    .and_then(|u| u.unit.containers.iter().find(|c| &c.name == container))
                    .and_then(|c| c.ports.iter().find(|p| &p.name == port))
                    .map(|p| p.port)
                    .ok_or_else(|| anyhow::anyhow!("node '{}': no port '{port}' on '{container}' of '{unit}'", node.node.node))?;
                let machine = self
                    .machine(&node.node, unit)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("unit '{unit}' of '{}' has no machine yet", node.node.node))?;
                let ip = internal_ip(&machine).ok_or_else(|| anyhow::anyhow!("the machine of '{unit}' has no address yet"))?;
                Ok(EndpointAt {
                    url: format!("http://{ip}:{number}"),
                    same_network: matches!(ep.expose, Expose::SameNetwork).then(|| format!("{ip}:{number}")),
                })
            }
            // Never a host's: every lookup follows it to the endpoint it
            // lives inside (`weft_core::infra::EndpointRecord`).
            EndpointTarget::Within { .. } => anyhow::bail!("endpoint '{endpoint}' of '{}' lives inside another node's endpoint, which no host serves", node.node.node),
            // Refused by `check` before anything starts.
            EndpointTarget::Process { unit, .. } => {
                anyhow::bail!("endpoint '{endpoint}' of '{}' is a port of the process of unit '{unit}', which a cloud install never runs", node.node.node)
            }
        }
    }

    async fn logs(&self, node: &NodeRef, unit: &str, from: &LogsFrom) -> anyhow::Result<Vec<LogStream>> {
        let machine = self
            .machine(node, unit)
            .await?
            .ok_or_else(|| anyhow::anyhow!("unit '{unit}' of '{}' has no machine", node.node))?;
        let from: String = url::form_urlencoded::byte_serialize(serde_json::to_string(from)?.as_bytes()).collect();
        Ok(self.agent(&machine, reqwest::Method::GET, &format!("{HOST_LOGS}?from={from}")).await?.json().await?)
    }
}

#[cfg(test)]
mod tests {
    /// An older agent's reply (no `restart`) fails that machine's unit
    /// alone, with a message naming how to get this weft's agent onto the
    /// machine; a current one reads as it says.
    #[test]
    fn an_older_agents_observation_fails_its_unit_saying_to_stop_and_start_the_node() {
        let at = |state| UnitObservation { copy_id: "c".into(), unit: "main".into(), hash: "h".into(), state, restart: None };
        let current = r#"[{"copy_id":"c","unit":"main","hash":"h","state":{"kind":"ready"},"restart":null}]"#;
        assert_eq!(agent_observations("m-1", "db", current.as_bytes(), at), vec![at(UnitRunState::Ready)]);
        let old = r#"[{"copy_id":"c","unit":"main","hash":"h","state":{"kind":"ready"}}]"#;
        let seen = agent_observations("m-1", "db", old.as_bytes(), at);
        let [UnitObservation { copy_id, unit, state: UnitRunState::Failed { why }, .. }] = seen.as_slice() else {
            panic!("an older agent fails its one unit: {seen:?}")
        };
        assert_eq!((copy_id.as_str(), unit.as_str()), ("c", "main"));
        assert!(why.contains("m-1") && why.contains("`weft infra stop --infra db`") && why.contains("`weft infra start --infra db`"), "{why}");
    }

    use super::*;
    use weft_core::infra::{Gpu, MachineShape, Unit};

    fn unit(machine: MachineShape) -> ResolvedUnit {
        ResolvedUnit { unit: Unit { name: "main".into(), machine, ..Default::default() }, hash: "h".into() }
    }

    /// A silent agent is a booting machine only for a boot's time after
    /// the machine started; later it is a fault, named with what failed.
    #[test]
    fn a_silent_agent_is_booting_only_just_after_its_machine_started() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-10-04T10:00:00Z").unwrap().with_timezone(&chrono::Utc);
        let e = anyhow::anyhow!("connection refused");
        assert!(matches!(agent_silent(Some("2026-10-04T09:58:00.000-00:00"), now, &e), UnitRunState::Starting { .. }));
        match agent_silent(Some("2026-10-04T08:00:00Z"), now, &e) {
            UnitRunState::NotReady { why } => assert!(why.contains("connection refused"), "{why}"),
            other => panic!("an agent silent hours after its start is a fault: {other:?}"),
        }
        assert!(matches!(agent_silent(None, now, &e), UnitRunState::NotReady { .. }), "no start time read, no excuse");
    }

    #[test]
    fn a_unit_gets_the_cheapest_e2_machine_that_holds_it() {
        let sized = |cpu: &str, memory: &str| {
            machine_shape("z", &unit(MachineShape { cpu: Some(cpu.into()), memory: Some(memory.into()), ..Default::default() }))
                .unwrap()
                .machine_type
        };
        assert_eq!(machine_shape("z", &unit(MachineShape::default())).unwrap().machine_type, "e2-micro");
        assert_eq!(sized("0.25", "1Gi"), "e2-micro");
        assert_eq!(sized("250m", "1536Mi"), "e2-small");
        assert_eq!(sized("1", "4Gi"), "e2-medium");
        assert_eq!(sized("1", "5Gi"), "e2-custom-2-5120");
        assert_eq!(sized("3", "6Gi"), "e2-custom-4-6144");
        let err = machine_shape("z", &unit(MachineShape { cpu: Some("2".into()), memory: Some("64Gi".into()), ..Default::default() })).unwrap_err();
        assert!(format!("{err}").contains("machine.cpu"));
    }

    #[test]
    fn a_gpu_unit_gets_the_family_its_accelerator_attaches_to() {
        let t4 = machine_shape("z", &unit(MachineShape { cpu: Some("4".into()), gpu: Some(Gpu { kind: "nvidia-tesla-t4".into(), count: 1 }), ..Default::default() })).unwrap();
        assert_eq!(t4, Shape { machine_type: "n1-standard-4".into(), accelerator: Some("nvidia-tesla-t4".into()), gpus: 1 });
        let l4 = machine_shape("z", &unit(MachineShape { gpu: Some(Gpu { kind: "nvidia-l4".into(), count: 2 }), ..Default::default() })).unwrap();
        assert_eq!(l4.machine_type, "g2-standard-24");
        assert!(machine_shape("z", &unit(MachineShape { gpu: Some(Gpu { kind: "amd-mi300".into(), count: 1 }), ..Default::default() })).is_err());
    }

    #[test]
    fn a_gpu_unit_gets_the_cheapest_machine_that_holds_its_memory_or_is_refused() {
        let gpu = |kind: &str, count: u32, cpu: &str, memory: &str| {
            machine_shape(
                "z",
                &unit(MachineShape { cpu: Some(cpu.into()), memory: Some(memory.into()), gpu: Some(Gpu { kind: kind.into(), count }), kind: None }),
            )
        };
        assert_eq!(gpu("nvidia-tesla-t4", 1, "2", "32Gi").unwrap().machine_type, "n1-highmem-8", "32 GB on a T4 is not a 7.5 GB n1-standard-2");
        assert_eq!(gpu("nvidia-tesla-t4", 1, "2", "12Gi").unwrap().machine_type, "n1-highmem-2");
        assert_eq!(gpu("nvidia-tesla-t4", 1, "3", "1Gi").unwrap().machine_type, "n1-standard-4");
        assert_eq!(gpu("nvidia-tesla-v100", 8, "96", "300Gi").unwrap().machine_type, "n1-standard-96");
        let over = gpu("nvidia-tesla-v100", 1, "13", "1Gi").unwrap_err().to_string();
        assert!(over.contains("at most 12 CPUs"), "{over}");
        assert!(gpu("nvidia-tesla-t4", 1, "2", "400Gi").is_err());
        assert!(gpu("nvidia-tesla-t4", 3, "2", "1Gi").is_err());
        assert!(gpu("nvidia-tesla-p100", 1, "2", "1Gi").is_err());
        assert_eq!(gpu("nvidia-l4", 1, "2", "40Gi").unwrap().machine_type, "g2-standard-12");
        assert_eq!(gpu("nvidia-l4", 1, "20", "1Gi").unwrap().machine_type, "g2-standard-32");
        assert!(gpu("nvidia-l4", 2, "32", "1Gi").is_err());
    }

    /// A node with a process unit is refused before anything starts,
    /// naming the node and the unit.
    #[test]
    fn a_process_unit_is_refused_naming_it() {
        let spec = weft_core::infra::InfraSpec {
            units: vec![Unit { name: "server".into(), process: Some(weft_core::infra::Process::new(vec!["python3".into()])), ..Default::default() }],
            ..Default::default()
        };
        let node = NodeRef { tenant: "t".into(), project: uuid::Uuid::from_u128(1), node: "agent".into(), copy_id: "wn-1".into() };
        let resolved = weft_core::infra::resolve(&spec, &node, &Default::default()).unwrap();
        let why = runnable("z", &resolved).unwrap_err();
        assert!(why.starts_with("infra node 'agent': unit 'server' runs a process"), "{why}");
        assert!(why.contains("only a local install has one"), "{why}");
    }

    #[test]
    fn unset_numbers_are_the_containers_own_limits() {
        use weft_core::infra::Image;
        let c = |cpu: &str, memory: &str| {
            Container::new("c", Image::Local { name: "c".into() })
                .with_limits(Limits { cpu: Some(cpu.into()), memory: Some(memory.into()) })
        };
        let u = |containers, init_containers, machine| ResolvedUnit {
            unit: Unit { name: "main".into(), containers, init_containers, machine, ..Default::default() },
            hash: "h".into(),
        };
        let two = vec![c("0.2", "512Mi"), c("0.1", "64Mi")];
        assert_eq!(machine_shape("z", &u(two.clone(), vec![], MachineShape::default())).unwrap().machine_type, "e2-small");
        // An init container runs alone, so it counts against the sum, not into it.
        assert_eq!(machine_shape("z", &u(two.clone(), vec![c("0.1", "3Gi")], MachineShape::default())).unwrap().machine_type, "e2-medium");
        // The unit's own numbers win over its containers'.
        let set = MachineShape { cpu: Some("0.25".into()), memory: Some("1Gi".into()), ..Default::default() };
        assert_eq!(machine_shape("z", &u(vec![c("2", "2Gi")], vec![], set)).unwrap().machine_type, "e2-micro");
    }

    #[test]
    fn a_named_machine_type_is_used_as_is() {
        let named = |kind: &str, gpu: Option<Gpu>| machine_shape("z", &unit(MachineShape { kind: Some(kind.into()), gpu, ..Default::default() }));
        assert_eq!(named("n2-highmem-8", None).unwrap(), Shape { machine_type: "n2-highmem-8".into(), accelerator: None, gpus: 0 });
        let t4 = named("n1-standard-8", Some(Gpu { kind: "nvidia-tesla-t4".into(), count: 2 })).unwrap();
        assert_eq!((t4.accelerator.as_deref(), t4.gpus), (Some("nvidia-tesla-t4"), 2));
        let g2 = named("g2-standard-8", Some(Gpu { kind: "nvidia-l4".into(), count: 1 })).unwrap();
        assert_eq!((g2.accelerator, g2.gpus), (None, 1));
        assert!(named("N2 Standard", None).is_err());
    }

    /// A machine kept for its unit gets this install's agent image and
    /// its unit in one write, keeps what weft did not write (a key Compute
    /// Engine added), and is not written at all when nothing differs.
    #[test]
    fn a_kept_machine_takes_the_current_agent_image_and_unit_in_one_write() {
        let had = vec![
            json!({ "key": "ssh-keys", "value": "k" }),
            json!({ "key": MD_UNIT, "value": "old unit" }),
            json!({ "key": MD_RUNTIME_IMAGE, "value": "r/weft-runtime:old" }),
        ];
        let wanted = |unit: &str, image: &str| vec![(MD_UNIT, unit.to_string()), (MD_RUNTIME_IMAGE, image.to_string())];
        assert_eq!(metadata_update(&had, &wanted("old unit", "r/weft-runtime:old")), None, "nothing differs, nothing is written");
        let items = metadata_update(&had, &wanted("old unit", "r/weft-runtime:new")).expect("an older agent image is rewritten");
        assert_eq!(
            items,
            vec![
                json!({ "key": "ssh-keys", "value": "k" }),
                json!({ "key": MD_UNIT, "value": "old unit" }),
                json!({ "key": MD_RUNTIME_IMAGE, "value": "r/weft-runtime:new" }),
            ]
        );
        let items = metadata_update(&had[..1], &wanted("new unit", "r/weft-runtime:new")).expect("missing items are added");
        assert_eq!(items.len(), 3);
        assert_eq!(items[1], json!({ "key": MD_UNIT, "value": "new unit" }));
    }

    /// The agent learns its image from the startup script that made its
    /// container, under the name it reads.
    #[test]
    fn the_startup_script_hands_the_agent_its_image() {
        assert!(STARTUP_SCRIPT.contains(&format!("-e {AGENT_IMAGE_ENV}=\"$image\"")), "{STARTUP_SCRIPT}");
    }

    #[test]
    fn disk_sizes_round_up_to_whole_gb() {
        assert_eq!(size_gb("10Gi").unwrap(), 10);
        assert_eq!(size_gb("500Mi").unwrap(), 1);
        assert!(size_gb("ten").is_err());
    }

    #[test]
    fn a_disk_names_its_copy_by_its_description() {
        let copy = NodeRef { tenant: "t".into(), project: uuid::Uuid::from_u128(1), node: "one.db".into(), copy_id: "wn-1".into() };
        let disk = json!({ "name": "d", "description": serde_json::to_string(&copy).unwrap() });
        assert_eq!(described_copy("disk", &disk).unwrap(), copy);
        let err = described_copy("address", &json!({ "name": "d" })).unwrap_err().to_string();
        assert!(err.starts_with("address 'd' carries no description"), "{err}");
    }

    /// A fake Compute Engine: the machines, addresses and disks it holds
    /// by name, and every call that changed one, in order.
    #[derive(Default)]
    struct Compute {
        machines: BTreeMap<String, Value>,
        addresses: BTreeMap<String, Value>,
        disks: BTreeMap<String, Value>,
        calls: Vec<String>,
    }

    type Shared = std::sync::Arc<parking_lot::Mutex<Compute>>;

    /// A host on a fake Compute Engine holding `compute`. Every machine it
    /// makes is off, so a kept one is started rather than its agent called.
    async fn host_on(compute: Shared) -> ComputeInfraHost {
        let api = crate::api::fake::serve(move |method, path, body| {
            let mut c = compute.lock();
            let done = json!({ "status": "DONE" });
            let gone = (404, json!({ "error": { "message": "not found" } }));
            let path = path.split_once('?').map_or(path, |(p, _)| p);
            // `/projects/p/<zones|regions>/<where>/<kind>[/<name>[/<verb>]]`
            let parts: Vec<&str> = path.trim_start_matches('/').split('/').skip(4).collect();
            match (method, parts.as_slice()) {
                ("GET", ["addresses"]) => (200, json!({ "items": c.addresses.values().collect::<Vec<_>>() })),
                ("GET", ["addresses", name]) => c.addresses.get(*name).map_or(gone, |a| (200, a.clone())),
                ("POST", ["addresses"]) => {
                    let mut a = body;
                    let name = a["name"].as_str().unwrap().to_string();
                    if a.get("address").is_none() {
                        a["address"] = json!(format!("10.10.0.{}", 10 + c.addresses.len()));
                    }
                    a["labelFingerprint"] = json!("f");
                    c.calls.push(format!("reserve {name} at {}", a["address"].as_str().unwrap()));
                    c.addresses.insert(name, a);
                    (200, done)
                }
                ("DELETE", ["addresses", name]) => match c.addresses.remove(*name) {
                    Some(_) => {
                        c.calls.push(format!("release {name}"));
                        (200, done)
                    }
                    None => gone,
                },
                ("GET", ["instances"]) => (200, json!({ "items": c.machines.values().collect::<Vec<_>>() })),
                ("GET", ["instances", name]) => c.machines.get(*name).map_or(gone, |m| (200, m.clone())),
                ("POST", ["instances"]) => {
                    let mut m = body;
                    let name = m["name"].as_str().unwrap().to_string();
                    m["status"] = json!("TERMINATED");
                    m["metadata"]["fingerprint"] = json!("f");
                    m["labelFingerprint"] = json!("f");
                    c.calls.push(format!("make {name} at {}", m.pointer("/networkInterfaces/0/networkIP").and_then(Value::as_str).unwrap_or("no address")));
                    c.machines.insert(name, m);
                    (200, done)
                }
                ("POST", ["instances", name, "start"]) => {
                    c.calls.push(format!("start {name}"));
                    (200, done)
                }
                ("DELETE", ["instances", name]) => match c.machines.remove(*name) {
                    Some(_) => {
                        c.calls.push(format!("delete {name}"));
                        (200, done)
                    }
                    None => gone,
                },
                ("GET", ["disks"]) => (200, json!({ "items": c.disks.values().collect::<Vec<_>>() })),
                // Labels are written whole, on any of the three kinds.
                ("POST", [kind @ ("instances" | "addresses" | "disks"), name, "setLabels"]) => {
                    let c = &mut *c;
                    let of = match *kind {
                        "instances" => &mut c.machines,
                        "addresses" => &mut c.addresses,
                        _ => &mut c.disks,
                    };
                    match of.get_mut(*name) {
                        Some(r) => {
                            r["labels"] = body["labels"].clone();
                            c.calls.push(format!("label {name}{}", if body["labels"].get(KEPT_LABEL).is_some() { " kept" } else { "" }));
                            (200, done)
                        }
                        None => gone,
                    }
                }
                ("DELETE", ["disks", name]) => match c.disks.remove(*name) {
                    Some(_) => {
                        c.calls.push(format!("delete disk {name}"));
                        (200, done)
                    }
                    None => gone,
                },
                _ => panic!("the fake Compute Engine has no {method} {path}"),
            }
        })
        .await;
        let gcp = GcpPlatform {
            name: "weft".into(),
            project: "p".into(),
            region: "r".into(),
            zone: "r-a".into(),
            network: "n".into(),
            subnet: "projects/p/regions/r/subnetworks/s".into(),
            private_hosts: Vec::new(),
            artifact_registry: "a".into(),
            build_bucket: "b".into(),
            builder_service_account: "builder@p".into(),
            builder_base_image: "base".into(),
            tasks_queue: "wakes".into(),
            wake_attempts: 20,
            ticks_queue: "ticks".into(),
            news_topic: "news".into(),
            holders_topic: "holders".into(),
            core_service_account: "core@p".into(),
            holder_pool: "h".into(),
            dispatcher_service: "d".into(),
            runtime_image: "i".into(),
            deployer_service_account: "deployer@p".into(),
            frontend_service_account: "frontend@p".into(),
            workload_identity_provider: "w".into(),
            infra_network_tag: "t".into(),
            build_machine: None,
            alerts: true,
        };
        let google = Google::new(std::sync::Arc::new(weft_process::MetadataTokens::with_access_token("test-token")));
        ComputeInfraHost { google, gcp, install: weft_core::infra::Install::default_install(), broker_url: "https://b".into(), api }
    }

    fn copy() -> NodeRef {
        NodeRef { tenant: "t".into(), project: uuid::Uuid::from_u128(1), node: "db".into(), copy_id: "wn-1".into() }
    }

    /// The node `db` with one unit, `main`, on a machine of `kind`.
    fn db_on(kind: &str) -> ResolvedNode {
        let spec = weft_core::infra::InfraSpec {
            units: vec![Unit {
                name: "main".into(),
                containers: vec![Container::new("postgres", weft_core::infra::Image::Upstream { reference: "postgres:18".into() })],
                machine: MachineShape { kind: Some(kind.into()), ..Default::default() },
                ..Default::default()
            }],
            ..Default::default()
        };
        weft_core::infra::resolve(&spec, &copy(), &Default::default()).unwrap()
    }

    async fn place(host: &ComputeInfraHost, node: &ResolvedNode) {
        host.place_machine(node, node.unit("main").unwrap(), &[], "acct@p").await.unwrap();
    }

    fn calls(compute: &Shared) -> Vec<String> {
        std::mem::take(&mut compute.lock().calls)
    }

    /// A unit's first machine is made at an address reserved for it, and a
    /// new shape makes a new machine at that same address, reserving
    /// nothing more: what copied the address keeps reaching the unit.
    #[tokio::test]
    async fn a_new_shape_makes_the_machine_again_at_the_address_reserved_for_it() {
        let compute = Shared::default();
        let host = host_on(compute.clone()).await;
        let machine = names::unit_machine(&copy().resource_base(), "main");
        place(&host, &db_on("e2-small")).await;
        assert_eq!(calls(&compute), vec![format!("reserve {machine} at 10.10.0.10"), format!("make {machine} at 10.10.0.10")]);
        let reserved = compute.lock().addresses[&names::unit_address(&copy().resource_base(), "main")].clone();
        assert_eq!(
            (&reserved["addressType"], &reserved["purpose"], &reserved["subnetwork"]),
            (&json!("INTERNAL"), &json!("GCE_ENDPOINT"), &json!("projects/p/regions/r/subnetworks/s"))
        );
        place(&host, &db_on("n2-standard-2")).await;
        assert_eq!(calls(&compute), vec![format!("delete {machine}"), format!("make {machine} at 10.10.0.10")]);
        place(&host, &db_on("n2-standard-2")).await;
        assert_eq!(calls(&compute), vec![format!("start {machine}")], "an unchanged machine is kept where it is");
    }

    /// A reservation an earlier apply made before stopping short of the
    /// machine is found by its name and used, never reserved twice.
    #[tokio::test]
    async fn a_reservation_already_there_is_used_and_never_made_twice() {
        let compute = Shared::default();
        let name = names::unit_address(&copy().resource_base(), "main");
        compute.lock().addresses.insert(name.clone(), json!({ "name": name, "address": "10.10.0.99" }));
        let host = host_on(compute.clone()).await;
        place(&host, &db_on("e2-small")).await;
        assert_eq!(calls(&compute), vec![format!("make {} at 10.10.0.99", names::unit_machine(&copy().resource_base(), "main"))]);
    }

    /// A machine made before weft reserved addresses keeps the address it
    /// has: that one is reserved for it, and the machine is not made again.
    #[tokio::test]
    async fn a_machine_from_before_reservations_keeps_its_address() {
        let compute = Shared::default();
        let host = host_on(compute.clone()).await;
        let node = db_on("e2-small");
        let mut body = host.instance_body(&node, node.unit("main").unwrap(), &[], "acct@p", "10.10.0.7").unwrap();
        body["status"] = json!("TERMINATED");
        body["metadata"]["fingerprint"] = json!("f");
        body["labelFingerprint"] = json!("f");
        let machine = names::unit_machine(&copy().resource_base(), "main");
        compute.lock().machines.insert(machine.clone(), body);
        place(&host, &node).await;
        assert_eq!(calls(&compute), vec![format!("reserve {machine} at 10.10.0.7"), format!("start {machine}")]);
    }

    /// A unit dropped from the spec takes its address with its machine; a
    /// stop keeps both; a terminate releases every address of the copy.
    #[tokio::test]
    async fn removing_a_unit_or_terminating_its_copy_releases_its_address_and_a_stop_keeps_it() {
        let compute = Shared::default();
        let host = host_on(compute.clone()).await;
        let machine = names::unit_machine(&copy().resource_base(), "main");
        let address = names::unit_address(&copy().resource_base(), "main");
        place(&host, &db_on("e2-small")).await;
        calls(&compute);
        host.stop_unit(&copy(), "main").await.unwrap();
        assert_eq!(calls(&compute), Vec::<String>::new(), "a stopped unit keeps its machine and its address");
        host.remove_unit(&copy(), "main").await.unwrap();
        assert_eq!(calls(&compute), vec![format!("delete {machine}"), format!("release {address}")]);
        host.remove_unit(&copy(), "main").await.unwrap();
        assert_eq!(calls(&compute), Vec::<String>::new(), "removing a removed unit does nothing");
        place(&host, &db_on("e2-small")).await;
        calls(&compute);
        let disk = names::unit_disk(&copy().resource_base(), "data");
        compute.lock().disks.insert(disk.clone(), json!({ "name": disk }));
        let held = host.holdings(&copy()).await.unwrap();
        assert_eq!(
            held,
            [
                Holding { kind: "machine", delete_by_hand: format!("gcloud compute instances delete {machine} --zone r-a --project p"), name: machine.clone(), holds_data: false },
                Holding { kind: "address", delete_by_hand: format!("gcloud compute addresses delete {address} --region r --project p"), name: address.clone(), holds_data: false },
                Holding { kind: "disk", delete_by_hand: format!("gcloud compute disks delete {disk} --zone r-a --project p"), name: disk.clone(), holds_data: true },
            ],
            "what a terminate removes, by name, the disk marked as holding data"
        );
        host.terminate(&copy(), &[]).await.unwrap();
        assert_eq!(
            calls(&compute),
            vec![format!("delete {machine}"), format!("release {address}"), format!("delete disk {}", names::unit_disk(&copy().resource_base(), "data"))]
        );
    }

    /// A disk that carries a copy's label and no description naming the
    /// copy cannot be placed: the listing hands it back by name beside the
    /// copies it reads, so a caller that must know everything can stop.
    #[tokio::test]
    async fn the_listing_hands_back_what_it_cannot_read_as_part_of_a_copy() {
        let compute = Shared::default();
        let host = host_on(compute.clone()).await;
        place(&host, &db_on("e2-small")).await;
        compute.lock().disks.insert("stray".into(), json!({ "name": "stray", "labels": { "weft-copy": "wn-gone" } }));
        // A machine labelled as a copy's that says no unit is the same; one
        // with no copy label is the install's own and names nothing.
        compute.lock().machines.insert("lost".into(), json!({ "name": "lost", "labels": { "weft-copy": "wn-gone" } }));
        compute.lock().machines.insert("builder".into(), json!({ "name": "builder", "labels": {} }));
        let held = host.copies().await.unwrap();
        assert_eq!(held.copies, [copy()]);
        let unread: Vec<(&str, &str)> = held.unread.iter().map(|u| (u.kind, u.name.as_str())).collect();
        assert_eq!(unread, [("machine", "lost"), ("disk", "stray")]);
    }

    /// A copy a person kept through a reset: everything of it carries the
    /// mark, the listing hands it back as kept and no longer as a copy to
    /// sweep, and an apply of the copy takes the mark off what it touches.
    #[tokio::test]
    async fn a_kept_copy_is_listed_as_kept_until_an_apply_takes_it_back() {
        let compute = Shared::default();
        let host = host_on(compute.clone()).await;
        place(&host, &db_on("e2-small")).await;
        let machine = names::unit_machine(&copy().resource_base(), "main");
        let address = names::unit_address(&copy().resource_base(), "main");
        let disk = names::unit_disk(&copy().resource_base(), "data");
        compute.lock().disks.insert(
            disk.clone(),
            json!({ "name": disk, "labelFingerprint": "f", "labels": { "weft-copy": copy().resource_base() }, "description": serde_json::to_string(&copy()).unwrap() }),
        );
        calls(&compute);
        host.keep(&copy()).await.unwrap();
        assert_eq!(calls(&compute), vec![format!("label {machine} kept"), format!("label {address} kept"), format!("label {disk} kept")]);
        let held = host.copies().await.unwrap();
        assert_eq!((held.copies, held.kept), (vec![], vec![copy()]), "nothing sweeps a kept copy");
        host.keep(&copy()).await.unwrap();
        assert_eq!(calls(&compute), Vec::<String>::new(), "keeping a kept copy changes nothing");
        // The project is deployed again: the machine and its address are
        // its own again, and so is the copy, whatever this apply did not
        // touch.
        place(&host, &db_on("e2-small")).await;
        let labelled: Vec<String> = calls(&compute).into_iter().filter(|c| c.starts_with("label ")).collect();
        assert_eq!(labelled, vec![format!("label {address}"), format!("label {machine}")]);
        let held = host.copies().await.unwrap();
        assert_eq!((held.copies, held.kept), (vec![copy()], vec![]));
    }

    /// A terminate on a list a person was shown removes nothing when the
    /// copy holds something that list lacks, and names it; on the list of
    /// what is there, it removes all of it.
    #[tokio::test]
    async fn a_terminate_on_a_shown_list_leaves_a_copy_that_holds_more() {
        let compute = Shared::default();
        let host = host_on(compute.clone()).await;
        place(&host, &db_on("e2-small")).await;
        let shown = host.holdings(&copy()).await.unwrap();
        let disk = names::unit_disk(&copy().resource_base(), "made-since");
        compute.lock().disks.insert(disk.clone(), json!({ "name": disk }));
        calls(&compute);
        let refused = host.terminate_listed(&copy(), &shown).await.unwrap_err();
        assert!(format!("{refused:#}").contains(&format!("disk {disk} (HOLDS DATA)")), "{refused:#}");
        assert_eq!(calls(&compute), Vec::<String>::new(), "nothing of the copy was removed");
        let shown = host.holdings(&copy()).await.unwrap();
        host.terminate_listed(&copy(), &shown).await.unwrap();
        assert!(calls(&compute).contains(&format!("delete disk {disk}")));
    }
}
