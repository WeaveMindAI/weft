//! The addresses weft itself runs for a run, which the run calls although
//! they are private and nobody listed them (`weft_core::outside`): its
//! program's shared infra, its own instance's copies of the infra each
//! instance has, and the links weft signed to stored files.
//!
//! An instance's copy is opened for that instance's runs alone: one
//! worker runs every instance of the program, and a visitor of one must
//! not reach another's copy by writing its address. So nothing is opened
//! for the whole worker here. Each copy's owner has a list of its own,
//! with its own client.
//!
//! What opens an address is weft handing it out (`ctx.endpoint`, a file
//! link). A run can also hold one handed out elsewhere: before it paused
//! and another worker took it up, or by an infra setup's baked output. An
//! address this worker does not know is then asked about once, and only
//! when the guard refused it, so a public call never asks.

use std::sync::{Arc, Mutex, OnceLock};

use weft_core::instance::InstanceId;
use weft_core::outside::{process, HostEntry, OwnAddresses, PrivateHosts, Reach};
use weft_core::RunId;
use weft_task_wire::infra::OwnAddress;
use weft_task_wire::InfraReader;

/// How many lists a worker keeps. A list pushed out is asked about again.
const LISTS_KEPT: usize = 256;

/// The lists of this worker, each with whose it is: an instance, or
/// (`None`) every run of the program.
#[derive(Default)]
struct Lists {
    of: Mutex<Vec<(Option<InstanceId>, Arc<PrivateHosts>)>>,
    /// The doors links to stored files go through
    /// (`weft_core::storage::signed_link_door`), and the list that dials
    /// them: only a signed link through one of them gets that list.
    file_doors: Mutex<Vec<(HostEntry, String)>>,
    files: OnceLock<Arc<PrivateHosts>>,
}

fn lists() -> &'static Lists {
    static LISTS: OnceLock<Lists> = OnceLock::new();
    LISTS.get_or_init(Lists::default)
}

fn empty_list() -> Arc<PrivateHosts> {
    Arc::new(PrivateHosts::default())
}

impl Lists {
    /// `url` is an address of the infra copy of `owner`, and of nobody
    /// else from now on: a machine gives a stopped copy's port to the
    /// next one that starts.
    fn open(&self, url: &str, owner: Option<&InstanceId>) {
        let mut of = self.of.lock().unwrap();
        for (_, list) in of.iter().filter(|(whose, _)| whose.as_ref() != owner) {
            list.forget_url(url);
        }
        if let Some((_, list)) = of.iter().find(|(whose, _)| whose.as_ref() == owner) {
            list.allow_url(url);
            return;
        }
        if of.len() == LISTS_KEPT {
            of.remove(0);
        }
        let list = empty_list();
        list.allow_url(url);
        of.push((owner.cloned(), list));
    }

    /// The list opening `url` for a run of `instance`.
    fn opening(&self, url: &url::Url, instance: Option<&InstanceId>) -> Option<Arc<PrivateHosts>> {
        if let Some(door) = weft_core::storage::signed_link_door(url) {
            if self.file_doors.lock().unwrap().contains(&door) {
                return self.files.get().cloned();
            }
        }
        let of = self.of.lock().unwrap();
        of.iter()
            .filter(|(whose, _)| whose.is_none() || whose.as_ref() == instance)
            .find(|(_, list)| list.check_url(url).is_ok())
            .map(|(_, list)| list.clone())
    }
}

/// `url` is where the infra copy of `owner` (`None`: the shared copy)
/// answers.
pub(crate) fn open_infra(url: &str, owner: Option<&InstanceId>) {
    lists().open(url, owner);
}

/// `url` is a link weft signed to a stored file: every signed link
/// through the same door is open, and nothing else on that port is.
pub(crate) fn open_files(url: &str) {
    let Some(door) = url::Url::parse(url).ok().as_ref().and_then(weft_core::storage::signed_link_door) else { return };
    let mut doors = lists().file_doors.lock().unwrap();
    if !doors.contains(&door) {
        lists().files.get_or_init(empty_list).allow_url(url);
        doors.push(door);
    }
}

/// The addresses weft runs for one run.
struct OfRun {
    infra: Arc<dyn InfraReader>,
    run_id: RunId,
    instance: Option<InstanceId>,
}

#[async_trait::async_trait]
impl OwnAddresses for OfRun {
    async fn hosts_for(&self, url: &url::Url) -> Option<Arc<PrivateHosts>> {
        if let Some(list) = lists().opening(url, self.instance.as_ref()) {
            return Some(list);
        }
        match self.infra.own_address(self.run_id, url.as_str()).await {
            Ok(None) => return None,
            Ok(Some(OwnAddress::Shared)) => open_infra(url.as_str(), None),
            Ok(Some(OwnAddress::OfTheInstance)) => open_infra(url.as_str(), Some(self.instance.as_ref()?)),
            Ok(Some(OwnAddress::File)) => open_files(url.as_str()),
            Err(e) => {
                // Refused, as an address nobody opened: the refusal is
                // what the node says, and this says why it may be wrong.
                tracing::error!(target: "weft_engine::own_addresses", run_id = %self.run_id, "whether a refused address is this run's own could not be read: {e:#}");
                return None;
            }
        }
        lists().opening(url, self.instance.as_ref())
    }
}

/// What the calls of `run_id`, a run of `instance`, may reach: the
/// program's list, and the addresses weft runs for that run.
pub(crate) fn reach_of(infra: &Arc<dyn InfraReader>, run_id: RunId, instance: Option<&InstanceId>) -> Reach {
    Reach::of(process()).with_own(Arc::new(OfRun { infra: infra.clone(), run_id, instance: instance.cloned() }))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use weft_core::access::client::client_in;

    use super::*;

    /// A broker that knows one address, and counts what it is asked.
    struct Knows {
        url: String,
        whose: OwnAddress,
        asked: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl InfraReader for Knows {
        async fn endpoint_address(
            &self,
            _run_id: RunId,
            _run_instance: Option<&InstanceId>,
            _infra: &weft_core::infra::InfraHandle,
        ) -> anyhow::Result<Option<weft_core::infra::EndpointAddress>> {
            Ok(None)
        }

        async fn own_address(&self, _run_id: RunId, url: &str) -> anyhow::Result<Option<OwnAddress>> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            Ok(url.starts_with(&self.url).then_some(self.whose))
        }

        async fn baked_outputs(
            &self,
            _run_id: RunId,
            _run_instance: Option<&InstanceId>,
            _place: &str,
            _copy: Option<&InstanceId>,
        ) -> anyhow::Result<std::collections::BTreeMap<String, serde_json::Value>> {
            Ok(Default::default())
        }
    }

    fn knows(url: &str, whose: OwnAddress) -> Arc<Knows> {
        Arc::new(Knows { url: url.to_string(), whose, asked: AtomicUsize::new(0) })
    }

    /// A server on this machine answering `here`, as a copy of infra on a
    /// local install does.
    async fn copy() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new().fallback(|| async { "here" });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    /// What a node's plain HTTP call answers in a run of `instance`: the
    /// body, or the error it prints.
    async fn call(broker: &Arc<Knows>, instance: Option<&InstanceId>, url: &str) -> Result<String, String> {
        process().guard_a_program();
        let infra: Arc<dyn InfraReader> = broker.clone();
        let client = client_in(&reach_of(&infra, RunId::nil(), instance), Vec::new());
        match client.get(url).send().await {
            Ok(answer) => Ok(answer.text().await.unwrap()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// An endpoint handed out in a run is a plain URL any node of that run
    /// can call; an instance's copy is refused to every other run, and the
    /// shared one is open to all.
    #[tokio::test]
    async fn an_instances_copy_is_reached_by_its_own_runs_alone() {
        let (ada, bob) = (InstanceId::new("ada").unwrap(), InstanceId::new("bob").unwrap());
        let (adas, shared) = (copy().await, copy().await);
        let nobody = knows("nothing", OwnAddress::Shared);
        assert!(call(&nobody, Some(&ada), &adas).await.unwrap_err().contains("private_hosts"), "not handed out yet");
        open_infra(&adas, Some(&ada));
        open_infra(&shared, None);
        assert_eq!(call(&nobody, Some(&ada), &format!("{adas}/v1/jobs")).await.unwrap(), "here");
        for other in [Some(&bob), None] {
            let refused = call(&nobody, other, &adas).await.unwrap_err();
            assert!(refused.contains("weft did not call"), "{other:?}: {refused}");
        }
        for run in [Some(&ada), Some(&bob), None] {
            assert_eq!(call(&nobody, run, &shared).await.unwrap(), "here", "{run:?}");
        }
        // The port goes to bob's copy: ada's runs lose it.
        open_infra(&adas, Some(&bob));
        assert_eq!(call(&nobody, Some(&bob), &adas).await.unwrap(), "here");
        assert!(call(&nobody, Some(&ada), &adas).await.is_err());
    }

    /// An address handed out before another worker took the run up is
    /// asked about once and then known; one that is nobody's stays
    /// refused, and a listed or public one is never asked about.
    #[tokio::test]
    async fn an_address_this_worker_never_handed_out_is_asked_about_once() {
        let ada = InstanceId::new("ada").unwrap();
        let (adas, elsewhere, listed) = (copy().await, copy().await, copy().await);
        let broker = knows(&adas, OwnAddress::OfTheInstance);
        for _ in 0..2 {
            assert_eq!(call(&broker, Some(&ada), &adas).await.unwrap(), "here");
        }
        assert_eq!(broker.asked.load(Ordering::SeqCst), 1);
        assert!(call(&broker, Some(&ada), &elsewhere).await.unwrap_err().contains("private_hosts"));
        process().allow_url(&listed);
        let before = broker.asked.load(Ordering::SeqCst);
        assert_eq!(call(&broker, Some(&ada), &listed).await.unwrap(), "here");
        assert_eq!(broker.asked.load(Ordering::SeqCst), before);
    }

    /// A stored file's link on a local install is one of this machine's
    /// addresses: signed links through the same door open, and nothing
    /// else on that port does.
    #[tokio::test]
    async fn a_stored_files_link_opens_signed_links_and_nothing_beside_them() {
        let store = copy().await;
        let nobody = knows("nothing", OwnAddress::Shared);
        let signed = |path: &str| format!("{store}/{path}?X-Amz-Signature=abc");
        assert!(call(&nobody, None, &signed("bucket/a.png")).await.is_err());
        open_files(&signed("bucket/a.png"));
        assert_eq!(call(&nobody, None, &signed("bucket/b.png")).await.unwrap(), "here");
        for shut in [signed("admin/b.png"), format!("{store}/bucket/a.png")] {
            assert!(call(&nobody, None, &shut).await.unwrap_err().contains("private_hosts"), "{shut}");
        }
    }
}
