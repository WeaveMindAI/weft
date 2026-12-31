//! How much room the object store every local install on this machine
//! shares has left, asked of the store itself through Docker: what turns
//! its bare HTTP 500 to a write into words a person can act on.

use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use weft_platform_traits::object_store::StoreSpace;

use crate::docker::Docker;

/// The container of the object store every local install on this machine
/// shares.
// SYNC: OBJECT_STORE_CONTAINER <-> scripts/lib/weft-cleanup.sh (weft_delete_bucket, weft_remove_containers_and_volumes)
pub const OBJECT_STORE_CONTAINER: &str = "weft-object-store";

/// How big the object store lets one of its volumes grow (a volume is one
/// of the files it packs stored files into; each bucket has its own). It
/// is also how much free disk the store wants for every volume it has:
/// see `StoreRoom`.
pub const OBJECT_STORE_VOLUME_MB: u64 = 1024;

/// How many volumes the store opens at once for a bucket that has none
/// to write to (SeaweedFS's growth for one copy; it opens fewer when
/// fewer fit).
const NEW_BUCKET_VOLUMES: u64 = 7;

/// How much room the machine's object store has left, as the store
/// itself counts it.
///
/// The store's image starts it with `-volume.max=0`, so it works out how
/// many volumes it may hold from the disk: the ones it has, plus one for
/// every [`OBJECT_STORE_VOLUME_MB`] of free disk left after it has set
/// aside, for each volume it has, the space that volume may still grow
/// into (and 1% of the disk it never uses). A hundred nearly empty
/// volumes so hold back about a hundred GB. With no volume left to open,
/// a write to a bucket whose volumes are full, or that has none yet, is
/// answered with a bare HTTP 500.
#[derive(Debug, PartialEq, Eq)]
struct StoreRoom {
    /// The volumes it has.
    volumes: u64,
    /// How many more it can open.
    can_open: u64,
    /// Free space on the disk its files are on, in KB.
    disk_free_kb: u64,
}

impl StoreRoom {
    /// Read from the store's own status (`/dir/status` on its master) and
    /// `df -k` of its data folder. `None` while no volume server has
    /// reported in yet (a store just started), when nothing is known.
    fn read(dir_status: &str, df_line: &str) -> Result<Option<Self>> {
        let status: serde_json::Value = serde_json::from_str(dir_status).context("the object store's status is not JSON")?;
        let topology = &status["Topology"];
        let nodes: Vec<&serde_json::Value> = topology["DataCenters"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|center| center["Racks"].as_array().into_iter().flatten())
            .flat_map(|rack| rack["DataNodes"].as_array().into_iter().flatten())
            .collect();
        if nodes.is_empty() {
            return Ok(None);
        }
        let volumes = nodes.iter().map(|node| node["Volumes"].as_u64().unwrap_or_default()).sum();
        let can_open = topology["Free"].as_u64().context("the object store's status names no free volume count")?;
        // `Filesystem 1K-blocks Used Available Use% Mounted on`
        let disk_free_kb = df_line
            .split_whitespace()
            .nth(3)
            .and_then(|available| available.parse().ok())
            .with_context(|| format!("`df -k` of the object store's data did not read: {df_line:?}"))?;
        Ok(Some(Self { volumes, can_open, disk_free_kb }))
    }

    /// What to tell a person when the store can open no more volumes;
    /// `None` while it can.
    fn full(&self) -> Option<String> {
        (self.can_open == 0).then(|| {
            format!(
                "the disk weft's file store keeps its files on is too full for it to open more room. The disk has \
                 {:.1} GB free, and the store holds back up to {OBJECT_STORE_VOLUME_MB} MB of free disk for each of \
                 its {} volumes, so nothing is left for a new one (a bucket's first file asks for up to \
                 {NEW_BUCKET_VOLUMES}, and each install has its own bucket). Free some disk space, then try again: \
                 `weft clean --images --all` drops the build caches no install uses, and \
                 `WEFT_INSTALL=<name> weft daemon remove` removes an install you no longer use, with its bucket and \
                 that bucket's volumes",
                self.disk_free_kb as f64 / (1024.0 * 1024.0),
                self.volumes,
            )
        })
    }
}

/// Why the machine's object store can open no more room
/// (`StoreRoom::full`), or `None` while it can: one `docker exec`, of
/// the store's own status and its disk. A bucket with room left in the
/// volumes it holds still takes files then.
pub async fn why_full(docker: &dyn Docker) -> Result<Option<String>> {
    let args = ["exec", OBJECT_STORE_CONTAINER, "sh", "-c", "wget -qO- http://127.0.0.1:9333/dir/status && echo && df -k /data | tail -n 1"]
        .map(String::from);
    let answer = docker.exec(&args).await?.ok(&args).context("ask the object store how much room it has")?;
    let mut lines = answer.lines().filter(|line| !line.trim().is_empty());
    let (Some(status), Some(df)) = (lines.next(), lines.next_back()) else {
        anyhow::bail!("the object store answered neither its status nor its disk: {answer:?}");
    };
    Ok(StoreRoom::read(status, df)?.and_then(|room| room.full()))
}

/// [`why_full`], as the install's object store asks it once a write to
/// the bucket failed.
pub struct MachineStoreSpace(pub Arc<dyn Docker>);

#[async_trait]
impl StoreSpace for MachineStoreSpace {
    async fn why_full(&self) -> Result<Option<String>> {
        why_full(self.0.as_ref()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::docker::fake::FakeDocker;

    /// The store's own count of the volumes it can still open is what
    /// decides, read from its status as SeaweedFS 4.59 answers it. With
    /// none left, the message names the disk, with the numbers and what
    /// to do; with room, or before any volume server reported in, there
    /// is nothing to say.
    #[test]
    fn a_store_that_can_open_no_volume_says_the_disk_is_too_full() {
        let status = |free: u64| {
            format!(
                r#"{{"StartedAt":1798487964,"Topology":{{"Max":52,"Free":{free},"DataCenters":[{{"Id":"DefaultDataCenter","Racks":[{{"Id":"DefaultRack","DataNodes":[{{"Url":"127.0.0.1:8080","PublicUrl":"127.0.0.1:8080","Volumes":46,"EcShards":0,"Max":52,"VolumeIds":" 1-7 36-42"}}]}}]}}],"Layouts":[]}},"Version":"30GB 4.59"}}"#
            )
        };
        let df = "/dev/sdd            948475328 882380604  46769360  95% /data";
        let room = StoreRoom::read(&status(6), df).unwrap().expect("a volume server reported in");
        assert_eq!(room, StoreRoom { volumes: 46, can_open: 6, disk_free_kb: 46769360 });
        assert_eq!(room.full(), None);

        let full = StoreRoom::read(&status(0), df).unwrap().unwrap().full().expect("no volume left to open");
        for said in ["44.6 GB free", "1024 MB", "its 46 volumes", "weft clean --images --all", "weft daemon remove"] {
            assert!(full.contains(said), "{said}: {full}");
        }

        let just_started = r#"{"Topology":{"Max":0,"Free":0,"DataCenters":[],"Layouts":[]}}"#;
        assert_eq!(StoreRoom::read(just_started, df).unwrap(), None);
        assert!(StoreRoom::read("not json", df).is_err());
        assert!(StoreRoom::read(&status(0), "").is_err());
    }

    /// The store is asked in one call, whose two lines are its status and
    /// its disk; a call Docker refuses is an error, never "it has room".
    #[tokio::test]
    async fn the_store_is_asked_through_docker() {
        let full = r#"{"Topology":{"Free":0,"DataCenters":[{"Racks":[{"DataNodes":[{"Volumes":46}]}]}]}}"#;
        let docker = FakeDocker::new();
        docker.answer(&["exec", OBJECT_STORE_CONTAINER], &format!("{full}\n/dev/sdd 948475328 882380604 46769360 95% /data\n"));
        let why = why_full(&docker).await.unwrap().expect("no volume left to open");
        assert!(why.contains("44.6 GB free"), "{why}");
        assert_eq!(docker.calls().len(), 1);

        let gone = FakeDocker::new();
        gone.fail(&["exec"], "No such container: weft-object-store");
        assert!(format!("{:#}", why_full(&gone).await.unwrap_err()).contains("No such container"));
    }
}
