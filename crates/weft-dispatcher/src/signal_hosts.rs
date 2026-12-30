//! The private addresses a signal's calls may reach: the ones its program
//! opens, and the ones of its program's own infra.
//!
//! A worker opens an infra address as weft hands it out
//! (`weft_engine`'s `own_addresses`). The listener calls for every
//! program and holds none of that, so what it may open travels with each
//! signal (`SignalSpec::private_hosts`) and each last call
//! (`CancelCallRequest::private_hosts`), written here.

use anyhow::{Context, Result};

use weft_core::instance::InstanceId;
use weft_core::outside::HostEntry;
use weft_core::primitive::SignalSpec;
use weft_core::project::DeclaredInfra;
use weft_core::signal::listener_protocol::CancelCallRequest;
use weft_core::ProjectDefinition;
use weft_task_store::db::Client;
use weft_task_store::{CopyAddress, PostgresInfraReader};

/// What `spec`, a signal for `instance`, may reach. `program` is the
/// registered program its run is of: a run of a cut may have left the
/// infra node out, and still names its address.
pub(crate) async fn of_signal(
    db: &impl Client,
    project_id: uuid::Uuid,
    instance: Option<&InstanceId>,
    program: &ProjectDefinition,
    spec: &SignalSpec,
) -> Result<Vec<String>> {
    let mut hosts = program.defaults.private_hosts.clone();
    let named = unlisted(program, spec.private_addresses());
    hosts.extend(infra_named(db, project_id, instance, program, &named).await?);
    Ok(hosts)
}

/// Let `calls`, what a run of `program` for `instance` owes, reach the
/// infra of the program they name. `cut_from` names the registered
/// program a cut was cut from, which declares the infra the cut left out:
/// it is read only when a call names a private address the list does not
/// open.
pub(crate) async fn open_infra_for(
    db: &impl Client,
    project_id: uuid::Uuid,
    instance: Option<&InstanceId>,
    program: &ProjectDefinition,
    cut_from: Option<&str>,
    calls: &mut [CancelCallRequest],
) -> Result<()> {
    let named = unlisted(program, calls.iter().filter_map(|call| HostEntry::written_private(&call.call.url)).collect());
    if named.is_empty() {
        return Ok(());
    }
    let registered = match cut_from {
        Some(hash) => match crate::project_store::program_in(db, project_id, hash).await {
            Ok(registered) => registered,
            // A program that no longer reads must not keep its run from
            // being cancelled: the call is refused, and says so.
            Err(e) if e.downcast_ref::<weft_core::stored::DecodeError>().is_some() => {
                tracing::error!(
                    target: "weft_dispatcher::store", %project_id, error = %format!("{e:#}"),
                    "the program a cancelled run was cut from does not read, so its last calls do not reach the program's infra"
                );
                return Ok(());
            }
            Err(e) => return Err(e),
        },
        None => None,
    };
    let hosts = infra_named(db, project_id, instance, registered.as_ref().unwrap_or(program), &named).await?;
    calls.iter_mut().for_each(|call| call.private_hosts.extend(hosts.iter().cloned()));
    Ok(())
}

/// The ones of `named` the list of `program` does not open already.
fn unlisted(program: &ProjectDefinition, mut named: Vec<HostEntry>) -> Vec<HostEntry> {
    let listed: Vec<HostEntry> = program.defaults.private_hosts.iter().filter_map(|host| HostEntry::parse(host).ok()).collect();
    named.retain(|entry| !listed.iter().any(|open| open.covers(entry)));
    named
}

/// The addresses among `named` that are the infra of `program`'s, where
/// each copy answers or last answered: a run handed one while it was up
/// may wait on it while it is stopped or started again. A copy being
/// started after a terminate has none until it is up. Asks the database only for a program that declares
/// infra, about an address its list does not open: a signal on a public
/// one costs nothing.
async fn infra_named(
    db: &impl Client,
    project_id: uuid::Uuid,
    instance: Option<&InstanceId>,
    program: &ProjectDefinition,
    named: &[HostEntry],
) -> Result<Vec<String>> {
    if named.is_empty() || !weft_core::project::has_infra(program) {
        return Ok(Vec::new());
    }
    let copies = PostgresInfraReader::addresses_in(db, project_id, instance)
        .await
        .context("read the addresses of the project's infra")?;
    Ok(among(&DeclaredInfra::of(program), named, &copies))
}

/// The ones of `named` that are the address of a copy the program declares.
fn among(declared: &DeclaredInfra, named: &[HostEntry], copies: &[CopyAddress]) -> Vec<String> {
    let own: std::collections::BTreeSet<String> = copies
        .iter()
        .filter(|copy| declared.declares(&copy.node_id, copy.of_an_instance))
        .filter_map(|copy| HostEntry::written_private(&copy.url))
        .filter(|at| named.contains(at))
        .map(|at| at.to_string())
        .collect();
    own.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn program() -> ProjectDefinition {
        let node = |id: &str| {
            serde_json::json!({
                "id": id, "nodeType": "Box", "requiresInfra": true,
                "position": { "x": 0.0, "y": 0.0 }, "inputs": [], "outputs": []
            })
        };
        serde_json::from_value(serde_json::json!({
            "id": uuid::Uuid::nil(), "nodes": [node("box")], "edges": [], "groups": []
        }))
        .unwrap()
    }

    /// A listed host with no port opens every port of it, so an address on
    /// it is nothing to ask the infra about.
    #[test]
    fn an_address_its_list_opens_is_not_looked_for() {
        let mut program = program();
        program.defaults.private_hosts = vec!["127.0.0.1".into(), "nas.local:9000".into()];
        let named = ["127.0.0.1:5000", "nas.local:9000", "nas.local:9001"].map(|at| HostEntry::parse(at).unwrap());
        assert_eq!(unlisted(&program, named.to_vec()), [HostEntry::parse("nas.local:9001").unwrap()]);
    }

    /// A signal names its infra in its address or in its last call; only
    /// what a copy its program declares answers at opens, on that port.
    #[test]
    fn a_signal_reaches_the_infra_its_program_declares_and_no_other_port() {
        let mut spec = weft_core::signal::to_spec(weft_core::signal::SseSubscribe {
            url: "http://127.0.0.1:5000/events".into(),
            event_name: String::new(),
            filters: vec![],
        });
        spec.on_cancel = Some(weft_core::signal::CancelCall::delete("http://127.0.0.1:5001/jobs/1"));
        let named = spec.private_addresses();
        assert_eq!(named.iter().map(HostEntry::to_string).collect::<Vec<_>>(), ["127.0.0.1:5000", "127.0.0.1:5001"]);

        let copy = |node: &str, of_an_instance: bool, url: &str| CopyAddress { node_id: node.into(), of_an_instance, answers: true, url: url.into() };
        let declared = DeclaredInfra::of(&program());
        let copies = [
            copy("box", false, "http://127.0.0.1:5000"),
            copy("gone", false, "http://127.0.0.1:5001"),
            copy("box", false, "http://127.0.0.1:5002"),
        ];
        assert_eq!(among(&declared, &named, &copies), ["127.0.0.1:5000"], "a copy the program does not declare opens nothing");
        assert!(among(&declared, &named, &[copy("box", true, "http://127.0.0.1:5000")]).is_empty(), "a shared node has no instance's copy");
    }
}
