//! The connections a program's own access nodes (and the nodes checking
//! their callers, `crate::access::callers`) use, picked on each install
//! rather than written in the source.
//!
//! A connection lives in one install's store, so a connection's id means
//! nothing on another install: a pick written into the source worked on
//! the machine that made it and nowhere else. So the source never holds
//! one. The compiler marks every access node's connection field that is
//! neither wired nor `@instance_filled` as picked on the install
//! ([`install_picked_literal`]); each install keeps what was picked for it
//! (`weft connect`, the editor's Connect button, with `--on <target>` for
//! another install) beside the values instances are given, with the
//! program as the owner; and a run carries the picks it was born with,
//! which the engine puts where the marker stands, exactly as it does an
//! instance's values.
//!
//! What the install keeps ([`InstallPicks`]) is a pick per node, and at
//! most one connection per service for the whole project: a node with no
//! pick of its own uses the project's connection to its service.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::instance::{InstanceValues, PlaceValues};
use crate::project::{NodeDefinition, ProjectDefinition};
use crate::run_spec::Refusal;

/// The key the marker is lowered to, a structured value no string a
/// program writes can read as (the same reasoning as
/// [`crate::instance::INSTANCE_FILLED_KEY`]).
// SYNC: INSTALL_PICKED_KEY <-> packages/weft-graph/src/protocol.ts INSTALL_PICKED_KEY
pub const INSTALL_PICKED_KEY: &str = "__weft_install_picked__";

/// Where a connection pick written in the source is explained, for the
/// refusal that meets one.
pub const PICKS_DOC: &str = "https://weavemindai.github.io/weft/build/connections.html#picked-on-each-install";

/// The literal a field picked on the install is compiled to.
pub fn install_picked_literal() -> Value {
    serde_json::json!({ INSTALL_PICKED_KEY: {} })
}

/// Whether `value` is [`install_picked_literal`].
pub fn is_install_picked(value: &Value) -> bool {
    matches!(value, Value::Object(map) if map.len() == 1 && map.get(INSTALL_PICKED_KEY).is_some_and(Value::is_object))
}

/// Whether a written literal names no value yet: a field an instance
/// fills or one picked on the install. What every reader that must not
/// judge the marker itself (readiness, the rules, the port-type check) asks.
pub fn fills_later(value: &Value) -> bool {
    crate::instance::as_instance_filled(value).is_some() || is_install_picked(value)
}

/// The fields of `node` picked on the install.
pub fn picked_fields(node: &NodeDefinition) -> impl Iterator<Item = &str> {
    node.port_literals.iter().filter(|(_, value)| is_install_picked(value)).map(|(field, _)| field.as_str())
}

/// The picks a run carries: place (`slack`, `one.slack`) -> field -> the
/// connection handle (`{id, identity}`), read when the run is born.
// SYNC: Picks <-> packages/weft-graph/src/protocol.ts Picks
pub type Picks = InstanceValues;

/// Every pick the install keeps for a project: what `GET
/// /projects/{id}/picks` and `ctx.picks().list()` answer.
// SYNC: InstallPicks <-> packages/weft-graph/src/protocol.ts InstallPicks
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InstallPicks {
    /// The picks made for one node each.
    pub nodes: Picks,
    /// The project's connection to a service, by service: what every node
    /// that needs a connection to it uses when it has no pick of its own.
    pub services: BTreeMap<String, Value>,
}

impl InstallPicks {
    /// The pick made for `field` of the node at `place` itself.
    pub fn own(&self, place: &str, field: &str) -> Option<&Value> {
        self.nodes.get(place).and_then(|fields| fields.get(field))
    }

    /// The connection `field` of `node`, at `place`, uses: its own pick,
    /// else the project's connection to its service. A field that may stay
    /// unpicked ([`may_stay_unpicked`]) only ever uses its own: left
    /// empty, it says the node runs with no credential, and the project's
    /// connection must not be sent where nobody asked for one.
    // SYNC: handle <-> packages/weft-graph/src/webview/lib/utils/install-picks.ts pickFor
    pub fn handle(&self, node: &NodeDefinition, field: &str, place: &str) -> Option<&Value> {
        self.own(place, field).or_else(|| match may_stay_unpicked(node, field) {
            true => None,
            false => self.services.get(service_of(node, field)?),
        })
    }
}

/// Put the install's picks into `literals` (the constants delivered to
/// one firing of `node` at one place): each picked field takes its
/// handle, or is removed, so an optional connection reads as none and a
/// required one was refused before the run was born ([`run_picks`]).
pub fn fill_picks(node: &NodeDefinition, literals: &mut serde_json::Map<String, Value>, picks: Option<&PlaceValues>) {
    for field in picked_fields(node) {
        match picks.and_then(|p| p.get(field)) {
            Some(handle) => {
                literals.insert(field.to_string(), handle.clone());
            }
            None => {
                literals.remove(field);
            }
        }
    }
}

/// Every place of a node with a field picked on the install, spelled.
pub fn picked_places(project: &ProjectDefinition) -> Vec<(String, &NodeDefinition)> {
    places_of(project).into_iter().filter(|(_, node)| picked_fields(node).next().is_some()).collect()
}

/// The service a connection field connects to, picked on the install or
/// filled by each instance, off its widget (the compiler stamps it).
pub fn service_of<'a>(node: &'a NodeDefinition, field: &str) -> Option<&'a str> {
    match node.inputs.iter().find(|i| i.name == field).and_then(|i| i.widget.as_ref()) {
        Some(crate::node::Widget::Access { service: Some(service), .. }) => Some(service),
        _ => None,
    }
}

/// Whether a run can go without a pick for `field` (its node's recipe
/// declares the connection optional).
pub fn may_stay_unpicked(node: &NodeDefinition, field: &str) -> bool {
    matches!(
        node.inputs.iter().find(|i| i.name == field).and_then(|i| i.widget.as_ref()),
        Some(crate::node::Widget::Access { optional: true, .. })
    )
}

/// What a run of `program` (the program it runs: a cut, or the whole
/// one) carries of the install's `stored` picks: the ones at its places,
/// or the refusal naming every required connection nobody picked on this
/// install, with the command that picks it.
pub fn run_picks(program: &ProjectDefinition, stored: &InstallPicks) -> Result<Picks, Refusal> {
    let mut picks = Picks::new();
    let mut refusal = Refusal { errors: Vec::new() };
    for (spelled, node) in running_nodes(program, |node| picked_fields(node).next().is_some()) {
        let mut kept = PlaceValues::new();
        for field in picked_fields(node) {
            match stored.handle(node, field, &spelled) {
                Some(handle) => {
                    kept.insert(field.to_string(), handle.clone());
                }
                None if may_stay_unpicked(node, field) => {}
                None => refusal.errors.push(missing_pick(node, field, &spelled)),
            }
        }
        if !kept.is_empty() {
            picks.insert(spelled, kept);
        }
    }
    if refusal.is_empty() { Ok(picks) } else { Err(refusal) }
}

/// The nodes of `program` that run and that `wanted` takes, by place,
/// spelled. Only what runs opens a connection: a stand-in never does.
fn running_nodes(program: &ProjectDefinition, wanted: impl Fn(&NodeDefinition) -> bool) -> BTreeMap<String, &NodeDefinition> {
    crate::project::places::running_places(program)
        .iter()
        .filter_map(|place| {
            let node = program.nodes.iter().find(|n| n.id == place.id).filter(|node| wanted(node))?;
            Some((crate::project::address_of(program, &place.id, &place.path), node))
        })
        .collect()
}

/// What a person reads when the required connection `field` of `node`,
/// at the place `spelled`, has no pick: a node checking its callers names
/// its scheme (`crate::access::callers::no_connection`), any other the
/// service.
fn missing_pick(node: &NodeDefinition, field: &str, spelled: &str) -> String {
    let scheme = node
        .features
        .checks_callers
        .then(|| node.port_literals.get(crate::access::callers::AUTH_FIELD))
        .flatten()
        .and_then(|auth| crate::access::callers::parse_auth(auth).ok().flatten());
    let service = service_of(node, field).unwrap_or("service");
    let gap = match scheme {
        Some(verify) => crate::access::callers::no_connection(spelled, &verify),
        None => format!("'{spelled}' has no {service} connection picked on this install; pick one with `weft connect {spelled}`"),
    };
    format!(
        "{gap}, or one for every node of the project that needs {service} with `weft connect --service {service}` \
         (add `--on <target>` for another install)"
    )
}

/// One pick the author asks the install to keep: the connection `connection`
/// for `field` of the node at `node` (its place, spelled), a field that
/// connects to `service`.
// SYNC: PickInput <-> packages/weft-graph/src/protocol.ts PickInput
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PickInput {
    pub node: String,
    pub field: String,
    pub connection: uuid::Uuid,
    pub service: String,
}

/// The connection `connection` as the project's to `service`
/// ([`InstallPicks::services`]).
// SYNC: ServicePickInput <-> packages/weft-graph/src/protocol.ts ServicePickInput
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServicePickInput {
    pub service: String,
    pub connection: uuid::Uuid,
}

/// Body for `PUT /projects/{id}/picks`: pick and forget, all or none.
/// What the dispatcher reads and `weft connect` writes.
// SYNC: ChangePicks <-> packages/weft-graph/src/protocol.ts ChangePicks
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangePicks {
    #[serde(default)]
    pub set: Vec<PickInput>,
    #[serde(default)]
    pub clear: Vec<crate::run_spec::InstanceFieldRef>,
    /// The project's connection to a service, set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub set_services: Vec<ServicePickInput>,
    /// The services the project's connection to is forgotten.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clear_services: Vec<String>,
}

/// The connection fields of `project` that use the project's connection
/// to one of `services` rather than a pick of their own, by place: what a
/// change of that connection reaches.
pub fn using_the_projects(project: &ProjectDefinition, picks: &InstallPicks, services: &[&str]) -> Vec<(String, String)> {
    picked_places(project)
        .into_iter()
        .flat_map(|(place, node)| {
            picked_fields(node)
                .filter(|field| {
                    picks.own(&place, field).is_none()
                        && !may_stay_unpicked(node, field)
                        && service_of(node, field).is_some_and(|service| services.contains(&service))
                })
                .map(|field| (place.clone(), field.to_string()))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// A [`PickInput`] the program accepts, with the service its field
/// connects to (the store holds the connection to it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedPick {
    pub node: String,
    pub field: String,
    pub connection: uuid::Uuid,
    pub service: String,
}

/// Hold picks to the program the install last built (`project`, none
/// before the first build) before anything is stored. A pick for a place that program has must be for a
/// field picked on the install there, to its service. A place it does not
/// have yet is kept as asked: connecting comes before the first build as
/// often as after it, and a pick the program never reads stays stored and
/// unused, as an instance's value for a field no longer filled does. Whether
/// the connection is the author's and of that service is the store's to
/// check, where the connection is. All or nothing: the refusal names
/// every pick refused.
pub fn check_picks(project: Option<&ProjectDefinition>, inputs: &[PickInput]) -> Result<Vec<CheckedPick>, Refusal> {
    let known = project.map(places_of).unwrap_or_default();
    let mut refusal = Refusal { errors: Vec::new() };
    let mut checked = Vec::new();
    for input in inputs {
        if let Some(node) = known.get(&input.node) {
            if !picked_fields(node).any(|field| field == input.field) {
                refusal.errors.push(format!("'{}.{}' is no connection picked on the install", input.node, input.field));
                continue;
            }
            if service_of(node, &input.field) != Some(input.service.as_str()) {
                refusal.errors.push(format!(
                    "'{}.{}' connects to '{}', not '{}'",
                    input.node,
                    input.field,
                    service_of(node, &input.field).unwrap_or("no service"),
                    input.service
                ));
                continue;
            }
        }
        checked.push(CheckedPick {
            node: input.node.clone(),
            field: input.field.clone(),
            connection: input.connection,
            service: input.service.clone(),
        });
    }
    if refusal.is_empty() { Ok(checked) } else { Err(refusal) }
}

/// One thing the install keeps at a place, read back to check it against
/// the program: a pick (`instance: None`) or one instance's value for a
/// field written `@instance_filled`. `service` is the connection's when
/// the value is a connection, else `None`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StoredField {
    pub node: String,
    pub field: String,
    pub service: Option<String>,
    pub instance: Option<crate::instance::InstanceId>,
}

/// A place the install keeps picks or values for that the program no
/// longer has, and the places it has now that could be where that node
/// went (best guess first): each has the same fields, to the same
/// services, nothing stored for them yet, and lacks one of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stranded {
    pub node: String,
    pub candidates: Vec<String>,
    /// Whether a pick is among what is left there (beside, or instead of,
    /// instances' values).
    pub pick: bool,
}

impl Stranded {
    /// What a person reads: both addresses, the command that moves the
    /// picks across, and what to do when the node did not move.
    pub fn message(&self) -> String {
        let first = &self.candidates[0];
        let others = if self.candidates.len() > 1 {
            format!(" (or {})", self.candidates[1..].iter().map(|c| format!("'{c}'")).collect::<Vec<_>>().join(", "))
        } else {
            String::new()
        };
        let unmoved = match self.pick {
            true => format!("; if '{first}' is a new node instead, pick its own connection with `weft connect {first}`"),
            false => String::new(),
        };
        format!(
            "'{}' has connections or values stored on this install and is no longer in the program; \
             did you move it to '{first}'{others}? `weft connect --move {} {first}` carries them across{unmoved}",
            self.node, self.node
        )
    }
}

/// Every place of `project`, spelled, with its node.
fn places_of(project: &ProjectDefinition) -> BTreeMap<String, &NodeDefinition> {
    crate::project::places::every_place(project)
        .into_iter()
        .filter_map(|place| {
            let node = project.nodes.iter().find(|n| n.id == place.id)?;
            Some((crate::project::address_of(project, &place.id, &place.path), node))
        })
        .collect()
}

/// Whether `node` can hold `stored`: the same field, filled the same way
/// (picked on the install for a pick, `@instance_filled` for an
/// instance's value), connecting to the same service when it is a
/// connection.
fn holds(node: &NodeDefinition, stored: &StoredField) -> bool {
    let filled_the_same_way = match stored.instance {
        None => picked_fields(node).any(|f| f == stored.field),
        Some(_) => crate::instance::instance_filled_fields(node).any(|(f, _)| f == stored.field),
    };
    filled_the_same_way && stored.service.as_deref().is_none_or(|service| service_of(node, &stored.field) == Some(service))
}

/// How many dotted segments two addresses share at the end: a node moved
/// into a folder keeps its own name and the names under it.
fn shared_tail(a: &str, b: &str) -> usize {
    a.rsplit('.').zip(b.rsplit('.')).take_while(|(x, y)| x == y).count()
}

/// The places `stored` keeps things for that `project` no longer has, each
/// with the places of `running` (what is about to run, by place) that
/// could have taken its node over (see [`Stranded`]). A place with no such
/// candidate is left out: its node is gone, and what it kept stays stored
/// and unused, the same as a pick made before the first build. A place
/// whose every such field is served already (the project has a connection
/// to its service) lacks nothing, so it is no candidate: the project's
/// connection is a choice too, and refusing would leave no way to keep it.
fn stranded(
    project: &ProjectDefinition,
    running: &BTreeMap<String, &NodeDefinition>,
    picks: &InstallPicks,
    stored: &[StoredField],
) -> Vec<Stranded> {
    let places = places_of(project);
    let served = |place: &str, node: &NodeDefinition, s: &StoredField| s.instance.is_none() && picks.handle(node, &s.field, place).is_some();
    let taken: BTreeSet<(&str, &str)> = stored.iter().map(|s| (s.node.as_str(), s.field.as_str())).collect();
    let mut by_node: BTreeMap<&str, Vec<&StoredField>> = BTreeMap::new();
    for s in stored.iter().filter(|s| !places.contains_key(&s.node)) {
        by_node.entry(s.node.as_str()).or_default().push(s);
    }
    by_node
        .into_iter()
        .filter_map(|(at, fields)| {
            let mut candidates: Vec<&String> = running
                .iter()
                .filter(|(place, node)| {
                    fields.iter().all(|s| holds(node, s) && !taken.contains(&(place.as_str(), s.field.as_str())))
                        && !fields.iter().all(|s| served(place, node, s))
                })
                .map(|(place, _)| place)
                .collect();
            if candidates.is_empty() {
                return None;
            }
            candidates.sort_by_key(|place| std::cmp::Reverse(shared_tail(at, place)));
            Some(Stranded {
                node: at.to_string(),
                candidates: candidates.into_iter().cloned().collect(),
                pick: fields.iter().any(|s| s.instance.is_none()),
            })
        })
        .collect()
}

/// What an install keeps for a project's connections, which an activation
/// checks the program against (`activation_picks`): `GET
/// /projects/{id}/picks/kept`, read by `weft target export` to run the
/// same check on the program it is about to deploy, wherever that program
/// is (it never travels: a large one would not fit in a request).
// SYNC: Kept <-> crates/weft-dispatcher/src/api/picks.rs kept, crates/weft-cli/src/commands/target.rs check_picks
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Kept {
    pub picks: InstallPicks,
    pub stored: Vec<StoredField>,
}

/// What an activation checks of the install's picks before any trigger
/// moves: every connection `runs` need picked on the install is picked (an
/// instance's own fields are the instance's to fill, per call), and
/// nothing they read was left under a place `project` moved away from.
/// `runs` are the parts of `project` the triggers turned on run (their
/// setup, and their fires), or `project` itself to check all of it. The
/// refusal names every gap once, each with its fix.
pub fn activation_picks(
    project: &ProjectDefinition,
    runs: &[&ProjectDefinition],
    picks: &InstallPicks,
    stored: &[StoredField],
) -> Result<(), Refusal> {
    let mut errors: BTreeSet<String> = BTreeSet::new();
    let mut running = BTreeMap::new();
    for run in runs {
        if let Err(refusal) = run_picks(run, picks) {
            errors.extend(refusal.errors);
        }
        running.extend(running_nodes(run, |_| true));
    }
    let left = stranded(project, &running, picks, stored);
    let errors: Vec<String> = errors.into_iter().chain(left.iter().map(Stranded::message)).collect();
    if errors.is_empty() { Ok(()) } else { Err(Refusal { errors }) }
}

/// Body for `POST /projects/{id}/picks/move`: carry everything the install
/// keeps at the place `from` (its picks and every instance's values) to
/// the place `to`. What `weft connect --move` sends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MovePicks {
    pub from: String,
    pub to: String,
}

/// What a move carried, and the triggers it set up again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PicksMoved {
    pub picks: u64,
    pub instance_values: u64,
    pub rearmed: Vec<String>,
}

/// Hold a move to the program and to what is stored: `to` is a place of
/// the program with nothing stored yet, `from` has something stored, and
/// the node at `to` can hold every field kept at `from` (the same field,
/// filled the same way, to the same service). A move never merges and
/// never happens on its own: the person names both places.
pub fn check_move(project: &ProjectDefinition, stored: &[StoredField], request: &MovePicks) -> Result<(), String> {
    let MovePicks { from, to } = request;
    if from == to {
        return Err(format!("'{from}' is both where the picks are and where they would go"));
    }
    let places = places_of(project);
    let Some(node) = places.get(to) else {
        return Err(format!(
            "'{to}' is no place of the program this install last built; build the program with the \
             node there first, and name it the way the program spells it (`one.node` inside an included file)"
        ));
    };
    let moving: Vec<&StoredField> = stored.iter().filter(|s| &s.node == from).collect();
    if moving.is_empty() {
        return Err(format!("nothing is stored at '{from}' on this install"));
    }
    if stored.iter().any(|s| &s.node == to) {
        return Err(format!(
            "'{to}' already has connections or values stored; a move never merges, so clear them first \
             (`weft connect {to} --disconnect`, and `--instance <id>` for an instance's)"
        ));
    }
    let misfits: BTreeSet<&str> = moving.iter().filter(|s| !holds(node, s)).map(|s| s.field.as_str()).collect();
    if !misfits.is_empty() {
        return Err(format!(
            "'{to}' is a {} that cannot take what '{from}' keeps ({}): not the same field, filled the same \
             way, to the same service, so it is not the same kind of node",
            node.node_type,
            misfits.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn access_node(id: &str, optional: bool) -> NodeDefinition {
        let mut node: NodeDefinition = serde_json::from_value(json!({
            "id": id, "nodeType": "SlackAccess", "position": { "x": 0, "y": 0 },
        }))
        .unwrap();
        node.inputs.push(
            serde_json::from_value(json!({
                "name": "access", "portType": "Access", "required": true,
            }))
            .unwrap(),
        );
        node.inputs[0].widget = Some(crate::node::Widget::Access { service: Some("slack".into()), optional });
        node.port_literals.insert("access".into(), install_picked_literal());
        node
    }

    fn project(nodes: Vec<NodeDefinition>) -> ProjectDefinition {
        serde_json::from_value(json!({ "id": uuid::Uuid::nil(), "nodes": nodes, "edges": [] })).unwrap()
    }

    #[test]
    fn the_marker_is_told_apart_from_every_written_value() {
        assert!(is_install_picked(&install_picked_literal()));
        assert!(fills_later(&install_picked_literal()));
        assert!(!is_install_picked(&json!({ "id": "x" })));
        assert!(!is_install_picked(&json!({ INSTALL_PICKED_KEY: "text", "other": 1 })));
    }

    #[test]
    fn a_run_carries_its_picks_and_is_refused_a_required_one_missing() {
        let p = project(vec![access_node("slack", false), access_node("maybe", true)]);
        let handle = json!({ "id": uuid::Uuid::nil(), "identity": "me" });
        assert_eq!(run_picks(&p, &own("slack", handle.clone())).unwrap()["slack"]["access"], handle);
        let refused = run_picks(&p, &InstallPicks::default()).unwrap_err();
        assert_eq!(refused.errors.len(), 1, "the optional one is not required: {refused:?}");
        assert!(refused.errors[0].contains("no slack connection picked on this install")
            && refused.errors[0].contains("weft connect slack")
            && refused.errors[0].contains("weft connect --service slack"), "{refused:?}");
    }

    /// The project's connection to a service reaches every node that needs
    /// one, a node's own pick goes first, and a node that may run without
    /// a credential is never handed one nobody picked for it.
    #[test]
    fn the_projects_connection_serves_every_node_that_picked_none() {
        let p = project(vec![access_node("bot", false), access_node("ops", false), access_node("maybe", true)]);
        let (everyones, bots) = (json!({ "id": uuid::Uuid::from_u128(1) }), json!({ "id": uuid::Uuid::from_u128(2) }));
        let stored = InstallPicks { services: BTreeMap::from([("slack".into(), everyones.clone())]), ..own("bot", bots.clone()) };
        let picks = run_picks(&p, &stored).unwrap();
        assert_eq!((&picks["bot"]["access"], &picks["ops"]["access"]), (&bots, &everyones));
        assert!(!picks.contains_key("maybe"), "{picks:?}");
        assert_eq!(using_the_projects(&p, &stored, &["slack"]), vec![("ops".to_string(), "access".to_string())]);
        assert!(using_the_projects(&p, &stored, &["github"]).is_empty());
        let other = InstallPicks { services: BTreeMap::from([("github".into(), everyones)]), ..Default::default() };
        assert_eq!(run_picks(&p, &other).unwrap_err().errors.len(), 2, "another service's connection fills nothing");
    }

    #[test]
    fn what_an_install_keeps_and_a_change_of_it_read_back_camel_case() {
        let stored = InstallPicks { services: BTreeMap::from([("slack".into(), json!({ "id": "x" }))]), ..own("bot", json!({ "id": "y" })) };
        let wire = serde_json::to_value(&stored).unwrap();
        assert_eq!(wire, json!({ "nodes": { "bot": { "access": { "id": "y" } } }, "services": { "slack": { "id": "x" } } }));
        assert_eq!(serde_json::from_value::<InstallPicks>(wire).unwrap(), stored);
        let change = ChangePicks {
            set_services: vec![ServicePickInput { service: "slack".into(), connection: uuid::Uuid::nil() }],
            clear_services: vec!["github".into()],
            ..Default::default()
        };
        let wire = serde_json::to_value(&change).unwrap();
        assert_eq!(wire["setServices"][0]["service"], "slack");
        assert_eq!(wire["clearServices"], json!(["github"]));
        assert_eq!(serde_json::from_value::<ChangePicks>(wire).unwrap(), change);
        assert_eq!(serde_json::to_value(ChangePicks::default()).unwrap(), json!({ "set": [], "clear": [] }));
    }

    /// A node checking its callers with no connection names its scheme.
    #[test]
    fn a_route_with_no_pick_names_the_scheme_it_checks_with() {
        let mut route = access_node("secure", false);
        route.node_type = "Route".into();
        route.features.checks_callers = true;
        route.port_literals.insert("auth".into(), json!("api_keys"));
        let refused = run_picks(&project(vec![route]), &InstallPicks::default()).unwrap_err();
        assert!(
            refused.errors[0].starts_with("'secure' checks callers with api_keys but has no connection; run `weft connect secure`, or "),
            "{refused:?}"
        );
    }

    #[test]
    fn what_an_install_keeps_reads_back_and_checks_like_activation() {
        let handle = json!({ "id": uuid::Uuid::nil(), "identity": "me" });
        let kept = Kept {
            picks: own("slack", handle),
            stored: vec![kept("slack", Some("slack"), None)],
        };
        let v = serde_json::to_value(&kept).unwrap();
        assert_eq!(
            v["stored"][0],
            json!({ "node": "slack", "field": "access", "service": "slack", "instance": null })
        );
        let back: Kept = serde_json::from_value(v).unwrap();
        assert_eq!(back, kept);
        let p = project(vec![access_node("slack", false)]);
        assert_eq!(activation_picks(&p, &[&p], &back.picks, &back.stored), Ok(()));
        let moved = project(vec![access_node("chat", false)]);
        let refused = activation_picks(&moved, &[&moved], &back.picks, &back.stored).unwrap_err();
        assert!(!refused.errors.is_empty(), "a pick left at a place the program no longer has is named");
    }

    #[test]
    fn filling_puts_the_handle_in_or_takes_the_marker_out() {
        let node = access_node("slack", true);
        let mut literals: serde_json::Map<String, Value> = node.port_literals.clone().into_iter().collect();
        fill_picks(&node, &mut literals, None);
        assert!(!literals.contains_key("access"));
        let handle = json!({ "id": uuid::Uuid::nil() });
        let mut literals: serde_json::Map<String, Value> = node.port_literals.clone().into_iter().collect();
        fill_picks(&node, &mut literals, Some(&BTreeMap::from([("access".into(), handle.clone())])));
        assert_eq!(literals["access"], handle);
    }

    fn instance_filled_node(id: &str) -> NodeDefinition {
        let mut node = access_node(id, false);
        node.port_literals.insert("access".into(), crate::instance::instance_filled_literal(None));
        node
    }

    fn kept(node: &str, service: Option<&str>, instance: Option<&str>) -> StoredField {
        StoredField {
            node: node.into(),
            field: "access".into(),
            service: service.map(Into::into),
            instance: instance.map(|i| crate::instance::InstanceId::new(i).unwrap()),
        }
    }

    /// An install that picked `handle` for the node at `place` alone.
    fn own(place: &str, handle: Value) -> InstallPicks {
        InstallPicks { nodes: BTreeMap::from([(place.into(), BTreeMap::from([("access".into(), handle)]))]), ..Default::default() }
    }

    /// [`stranded`] with all of `p` about to run and nothing picked.
    fn left(p: &ProjectDefinition, stored: &[StoredField]) -> Vec<Stranded> {
        stranded(p, &running_nodes(p, |_| true), &InstallPicks::default(), stored)
    }

    #[test]
    fn a_pick_left_behind_by_a_moved_node_names_where_it_went() {
        let p = project(vec![access_node("studio_agent", false), access_node("agent", false)]);
        // `agent` has its pick; `studio_agent` lacks one and could take the old one.
        let stored = [kept("old.agent", Some("slack"), None), kept("agent", Some("slack"), None)];
        let found = left(&p, &stored);
        assert_eq!(found, vec![Stranded { node: "old.agent".into(), candidates: vec!["studio_agent".into()], pick: true }]);
        let message = found[0].message();
        assert!(message.contains("weft connect --move old.agent studio_agent"), "{message}");
        assert!(message.contains("pick its own connection with `weft connect studio_agent`"), "{message}");
    }

    /// A node the project's connection serves is asked nothing about a
    /// pick left at an old place, whichever connection that pick was; one
    /// the project's connection does not serve still is.
    #[test]
    fn a_node_the_projects_connection_serves_is_no_candidate() {
        let p = project(vec![access_node("agent", false)]);
        let with = |service: &str| InstallPicks {
            services: BTreeMap::from([(service.into(), json!({ "id": uuid::Uuid::from_u128(7) }))]),
            ..Default::default()
        };
        let stored = [kept("old", Some("slack"), None)];
        assert_eq!(activation_picks(&p, &[&p], &with("slack"), &stored), Ok(()));
        let lacks = activation_picks(&p, &[&p], &with("github"), &stored).unwrap_err();
        assert!(lacks.errors.iter().any(|e| e.contains("weft connect --move old agent")), "{lacks:?}");
        // One that may run with no connection never takes the project's,
        // so the pick it had is still its to carry across.
        let optional = project(vec![access_node("agent", true)]);
        let left = activation_picks(&optional, &[&optional], &with("slack"), &stored).unwrap_err();
        assert!(left.errors[0].contains("weft connect --move old agent"), "{left:?}");
    }

    /// Only what the triggers turned on run is asked for its connections:
    /// a gap elsewhere in the program is not theirs.
    #[test]
    fn an_activation_asks_only_what_it_runs() {
        let p = project(vec![access_node("feed", false), access_node("elsewhere", false)]);
        let feed = project(vec![access_node("feed", false)]);
        let stored = [kept("moved", Some("slack"), None), kept("feed", Some("slack"), None)];
        let picks = own("feed", json!({ "id": uuid::Uuid::nil() }));
        assert_eq!(activation_picks(&p, &[&feed], &picks, &stored), Ok(()));
        let all = activation_picks(&p, &[&feed, &p, &p], &picks, &stored).unwrap_err();
        assert_eq!(all.errors.len(), 2, "each gap once: {all:?}");
    }

    #[test]
    fn the_candidate_sharing_the_longest_tail_comes_first() {
        let p = project(vec![access_node("x", false), access_node("agent", false)]);
        let found = left(&p, &[kept("chat.agent", Some("slack"), None)]);
        assert_eq!(found[0].candidates, vec!["agent".to_string(), "x".to_string()]);
    }

    #[test]
    fn a_place_nothing_could_have_taken_over_is_not_stranded() {
        let p = project(vec![access_node("agent", false)]);
        assert!(left(&p, &[kept("gone", Some("github"), None)]).is_empty(), "another service");
        assert!(left(&p, &[kept("gone", Some("slack"), Some("m"))]).is_empty(), "an instance value needs @instance_filled");
        let with_values = project(vec![instance_filled_node("agent")]);
        let found = left(&with_values, &[kept("gone", Some("slack"), Some("m"))]);
        assert_eq!((found[0].candidates.as_slice(), found[0].pick), (["agent".to_string()].as_slice(), false));
        let taken = [kept("gone", Some("slack"), Some("m")), kept("agent", Some("slack"), Some("n"))];
        assert!(left(&with_values, &taken).is_empty(), "another instance already filled the new place");
    }

    #[test]
    fn activation_names_the_missing_pick_and_where_it_was_left() {
        let p = project(vec![access_node("studio_agent", false)]);
        let refused = activation_picks(&p, &[&p], &InstallPicks::default(), &[kept("agent", Some("slack"), None)]).unwrap_err();
        assert_eq!(refused.errors.len(), 2, "{refused:?}");
        assert!(refused.errors[0].contains("weft connect studio_agent"), "{refused:?}");
        assert!(refused.errors[1].contains("weft connect --move agent studio_agent"), "{refused:?}");
        let handle = json!({ "id": uuid::Uuid::nil() });
        assert!(activation_picks(&p, &[&p], &own("studio_agent", handle), &[kept("studio_agent", Some("slack"), None)]).is_ok());
    }

    #[test]
    fn a_move_is_held_to_the_program_and_to_what_is_stored() {
        let p = project(vec![access_node("to", false), instance_filled_node("filled")]);
        let ask = |from: &str, to: &str| MovePicks { from: from.into(), to: to.into() };
        let stored = [kept("from", Some("slack"), None)];
        assert!(check_move(&p, &stored, &ask("from", "to")).is_ok());
        assert!(check_move(&p, &stored, &ask("from", "nowhere")).unwrap_err().contains("no place"));
        assert!(check_move(&p, &stored, &ask("empty", "to")).unwrap_err().contains("nothing is stored"));
        let both = [kept("from", Some("slack"), None), kept("to", Some("slack"), None)];
        assert!(check_move(&p, &both, &ask("from", "to")).unwrap_err().contains("never merges"));
        assert!(check_move(&p, &stored, &ask("from", "filled")).unwrap_err().contains("not the same kind"));
        let other_service = [kept("from", Some("github"), None)];
        assert!(check_move(&p, &other_service, &ask("from", "to")).unwrap_err().contains("not the same kind"));
        let values = [kept("from", Some("slack"), Some("m")), kept("from", None, Some("n"))];
        assert!(check_move(&p, &values, &ask("from", "filled")).is_ok(), "every instance's values move together");
    }

    #[test]
    fn a_pick_is_held_to_the_program_where_it_has_the_place() {
        let p = project(vec![access_node("slack", false)]);
        let pick = |node: &str, field: &str, service: &str| PickInput {
            node: node.into(),
            field: field.into(),
            connection: uuid::Uuid::nil(),
            service: service.into(),
        };
        assert_eq!(check_picks(Some(&p), &[pick("slack", "access", "slack")]).unwrap()[0].service, "slack");
        assert!(check_picks(Some(&p), &[pick("slack", "x", "slack")]).is_err(), "no such picked field");
        assert!(check_picks(Some(&p), &[pick("slack", "access", "github")]).is_err(), "another service");
        assert!(check_picks(Some(&p), &[pick("later", "access", "slack")]).is_ok(), "a place not built yet is kept");
        assert!(check_picks(None, &[pick("slack", "anything", "slack")]).is_ok(), "nothing built yet, everything is kept");
    }
}
