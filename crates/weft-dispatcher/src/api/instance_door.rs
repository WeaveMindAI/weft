//! The instance door: what an instance token reaches inside its one
//! instance of a program
// SYNC: the `/instance` door <-> packages/weft-connect/src/server/passthrough.ts PASSED_DOORS
//! (`Authorization: Bearer wft-...`), from a browser or the browser
//! extension, through the connect library (`packages/weft-connect`).
//!
//! An instance token names one instance of one project and nothing else, so
//! everything here is that instance's, in that project: the fields the
//! program writes `@instance_filled` and what was given for each (a
//! connection is one such value), the lists and pickers those fields fill
//! from, its connections (connecting one, forgetting one), and its
//! runs. The author's editor reaches the same store through `/access/*`
//! as the tenant; nothing here ever reaches the author's connections or
//! another instance's.
//!
//! An instance connects its OWN account: the shared door of a paste-less
//! service (the runtime's own key, spending the runtime's credit) is the
//! author's to use, never an instance's, and is refused here.
//!
//! The program door (`api/program_door.rs`) fills the program's own
//! connections, its picks on the install, with a connections key. The
//! two answer the same question for two owners ([`ConnectionOwner`]): the
//! connection fields a door may fill, drawn the same way
//! ([`field_entry`]), and a pasted key stored as the owner's
//! ([`store_direct`]). What only an instance has (its other
//! `@instance_filled` fields, the lists and choosers they fill from, its
//! runs, browser consents) stays here.

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;

use weft_core::access::spec::Door;
use weft_core::access::wire::{
    BeginOAuth, CompletedConnect, ConnectDirect, DoorsRequest, DoorsStatus, GrantSummary,
    SharedDoorPick, StartedOAuth,
};
use weft_core::instance::InstanceId;
use weft_core::instance_door::{FilledField, ValuesChanged};
use weft_core::project::NodeDefinition;
use weft_core::storage::Tenanted;

use super::{access_store_error, access_store_unwritten, SAFE_AGAIN};
use crate::state::DispatcherState;

type ApiError = (StatusCode, String);

/// Whose connections a door makes: one instance's in its project, or the
/// program's own (the owner's, picked on the install).
pub(crate) enum ConnectionOwner {
    Instance(weft_core::instance::InstanceScope),
    Program(uuid::Uuid),
}

impl ConnectionOwner {
    fn project(&self) -> uuid::Uuid {
        match self {
            ConnectionOwner::Instance(scope) => scope.project_id,
            ConnectionOwner::Program(project) => *project,
        }
    }

    /// Why this owner never connects through the shared door, which runs
    /// on the runtime's own key and spends its credit.
    fn shared_refused(&self) -> &'static str {
        match self {
            ConnectionOwner::Instance(_) => "an instance connects its own account; the shared key is the program author's",
            ConnectionOwner::Program(_) => {
                "the program door stores the program's own key; the shared key spends the runtime's credit, and only \
                 the program's author picks it (the editor's Connect button, or `weft connect`)"
            }
        }
    }
}

/// Store the pasted connect `req` as `owner`'s connection, in `owner`'s
/// project: the paste door every caller door shares with the editor's
/// `/access/connect/direct`, through the broker.
pub(crate) async fn store_direct(
    state: &DispatcherState,
    tenant: String,
    owner: ConnectionOwner,
    mut req: SharedDoorPick<ConnectDirect>,
) -> Result<CompletedConnect, ApiError> {
    if req.inner.door == Door::Shared {
        return Err((StatusCode::FORBIDDEN, owner.shared_refused().into()));
    }
    req.inner.project_id = Some(owner.project());
    req.inner.instance = match owner {
        ConnectionOwner::Instance(scope) => Some(scope.instance),
        ConnectionOwner::Program(_) => None,
    };
    crate::broker_admin::forward_json(state, weft_broker_client::protocol::ADMIN_CONNECT_DIRECT, &Tenanted { tenant, inner: req }).await
}

/// The field `input` of `node` at the place `place`, as a door lists it,
/// before what the door's owner gave: a connection field carries its
/// service's recipe (what drives the connect page), any other none.
pub(crate) fn field_entry(place: &str, node: &weft_core::project::NodeDefinition, input: &weft_core::project::InputDefinition) -> FilledField {
    let is_connection = matches!(input.widget, Some(weft_core::node::Widget::Access { .. }));
    FilledField {
        node: place.to_string(),
        field: input.name.clone(),
        node_type: node.node_type.clone(),
        label: node.label.clone(),
        input: input.clone(),
        fallback: None,
        needed: false,
        spec: if is_connection { node.connection_service.clone() } else { None },
        connection: weft_core::instance_door::FieldConnection::None,
        value: None,
    }
}

/// The recipe a connect to `service` runs on: the program's own, off the
/// first of the fields it asks for (`asked`, each with its node) that
/// connects to that service. A caller names the service (in the recipe it
/// sends, which is read for nothing else); one the program asks for in no
/// field is refused.
pub(crate) fn asked_recipe<'a>(
    asked: impl IntoIterator<Item = (&'a NodeDefinition, &'a str)>,
    service: &str,
) -> Result<weft_core::AccessSpec, ApiError> {
    let connects = |(node, field): &(&NodeDefinition, &str)| weft_core::picks::service_of(node, field) == Some(service);
    let (node, _) = asked.into_iter().find(connects).ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            format!("the program asks for no '{service}' connection here; read the fields it asks for again, and connect one of those"),
        )
    })?;
    node.connection_service.clone().ok_or_else(|| {
        (
            StatusCode::CONFLICT,
            format!("the program this install built carries no '{service}' recipe; build it again with this weft (`weft build`)"),
        )
    })
}

/// [`asked_recipe`] among the fields `program` asks each instance to fill.
fn instance_recipe(program: &weft_core::ProjectDefinition, service: &str) -> Result<weft_core::AccessSpec, ApiError> {
    let places = weft_core::project::instance_filled_places(program);
    let asked = places
        .iter()
        .flat_map(|at| weft_core::instance::instance_filled_fields(at.node).map(move |(field, _)| (at.node, field)));
    asked_recipe(asked, service)
}

/// Who is at the door: one instance of one project, from its token.
pub(crate) struct InstanceCaller {
    /// The project's owning tenant, which the instance's values and
    /// connections are keyed by (`instance_values::owning_tenant`).
    pub tenant: String,
    pub project: uuid::Uuid,
    pub instance: InstanceId,
}

impl InstanceCaller {
    /// The instance, as a connection's use is scoped to it.
    pub fn scope(&self) -> weft_core::instance::InstanceScope {
        weft_core::instance::InstanceScope { project_id: self.project, instance: self.instance.clone() }
    }
}

/// The instance a request's token acts inside, or why it cannot come in: no
/// token, an unknown or expired one (401), or a token that is not an
/// instance token (403, naming what it is).
pub(crate) async fn instance_caller(state: &DispatcherState, headers: &HeaderMap) -> Result<InstanceCaller, ApiError> {
    let token = crate::api::signal::token_from_bearer(state, headers).await?;
    let Some((project, instance)) = token.instance_scope() else {
        return Err((
            StatusCode::FORBIDDEN,
            "this door takes an instance token (`weft token mint --instance`, or a program's \
             ctx.tokens().mint_for_instance); this one names no instance"
                .into(),
        ));
    };
    let tenant = crate::instance_values::owning_tenant(state, project).await?;
    if token.tenant_id != tenant {
        return Err((
            StatusCode::FORBIDDEN,
            format!("this instance token was minted under tenant '{}', not the one project {project} belongs to", token.tenant_id),
        ));
    }
    Ok(InstanceCaller { tenant, project, instance: instance.clone() })
}

/// `GET /instance/fields`: every field the program asks the instance to fill,
/// in the program's order, with what they gave.
pub async fn fields(State(state): State<DispatcherState>, headers: HeaderMap) -> Result<Json<Vec<FilledField>>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    let project = caller_project(&state, &caller).await?;
    let values = weft_access_store::instance_values(&state.pg_pool, &caller.tenant, caller.project, &caller.instance)
        .await
        .map_err(access_store_error)?;
    let picks = crate::api::project::stored_picks(&state, caller.project).await?;
    let mut out = Vec::new();
    // Asked as a run's birth asks it (`run_spec::instance_run_values`),
    // which knows no install, so a field is marked needed exactly when a
    // run would refuse without it.
    let rules = weft_core::rules::RuleContext::new(&project);
    for weft_core::project::FilledPlace { spelled: place, place: at, node } in weft_core::project::instance_filled_places(&project) {
        for input in &node.inputs {
            let Some(filled) = node.port_literals.get(&input.name).and_then(weft_core::instance::as_instance_filled) else {
                continue;
            };
            let connection = match input.widget {
                Some(weft_core::node::Widget::RemoteSelect { .. }) => {
                    weft_core::instance::lookup_connection(&project, &at, &input.name, &values, &picks)
                        .map_err(|why| (StatusCode::CONFLICT, why))?
                        .whose()
                }
                _ => weft_core::instance_door::FieldConnection::None,
            };
            out.push(FilledField {
                fallback: filled.fallback.cloned(),
                needed: weft_core::instance::instance_field_needed(&rules, node, &input.name),
                connection,
                value: values.get(&place).and_then(|fields| fields.get(&input.name)).cloned(),
                ..field_entry(&place, node, input)
            });
        }
    }
    Ok(Json(out))
}

/// The program the caller's token is for, as it runs now.
async fn caller_project(state: &DispatcherState, caller: &InstanceCaller) -> Result<std::sync::Arc<weft_core::ProjectDefinition>, ApiError> {
    token_program(state, caller.project).await
}

/// The program of `project`, a token's one project, as it runs now.
pub(crate) async fn token_program(
    state: &DispatcherState,
    project: uuid::Uuid,
) -> Result<std::sync::Arc<weft_core::ProjectDefinition>, ApiError> {
    state
        .registered(project)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the project's program", e))?
        .map(|registered| registered.program)
        .ok_or((StatusCode::NOT_FOUND, "this token's project no longer exists".to_string()))
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub service: Option<String>,
}

/// `GET /instance/connections?service=`: the instance's connections.
pub async fn list_connections(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Query(q): Query<ListQuery>,
) -> Result<Json<Vec<GrantSummary>>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    weft_access_store::list_grants(
        &state.pg_pool,
        &caller.tenant,
        q.service.as_deref(),
        weft_access_store::GrantOwnerScope::Instance { project_id: caller.project, instance: &caller.instance },
    )
    .await
    .map(Json)
    .map_err(access_store_error)
}

/// `DELETE /instance/connections/{id}`: forget one of the instance's
/// connections; their picks of it go with it.
pub async fn delete_connection(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Path(id): Path<uuid::Uuid>,
) -> Result<StatusCode, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    weft_access_store::delete_grant(
        &state.pg_pool,
        &caller.tenant,
        id,
        weft_access_store::GrantOwnerScope::Instance { project_id: caller.project, instance: &caller.instance },
    )
    .await
    .map_err(|e| access_store_unwritten("delete the connection", SAFE_AGAIN, e))?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /instance/doors`: which doors a connect page offers for a
/// service the program asks for ([`asked_recipe`]), as `/access/doors`
/// answers the editor.
pub async fn doors(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Json(mut req): Json<DoorsRequest>,
) -> Result<Json<DoorsStatus>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    req.spec = instance_recipe(&*caller_project(&state, &caller).await?, &req.spec.service)?;
    crate::api::access::doors_status(&state, &req).await.map(Json)
}

/// `POST /instance/connections/direct`: a paste connect for the instance,
/// stored as theirs in the token's project. It runs on the program's own
/// recipe ([`asked_recipe`]).
pub async fn connect_direct(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Json(mut req): Json<SharedDoorPick<ConnectDirect>>,
) -> Result<Json<CompletedConnect>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    req.inner.spec = instance_recipe(&*caller_project(&state, &caller).await?, &req.inner.spec.service)?;
    let owner = ConnectionOwner::Instance(caller.scope());
    store_direct(&state, caller.tenant, owner, req).await.map(Json)
}

/// `POST /instance/connections/begin`: start a browser consent for the
/// instance, whose result lands as theirs in the token's project. It runs
/// on the program's own recipe ([`asked_recipe`]).
pub async fn connect_begin(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Json(mut req): Json<SharedDoorPick<BeginOAuth>>,
) -> Result<Json<StartedOAuth>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    req.inner.spec = instance_recipe(&*caller_project(&state, &caller).await?, &req.inner.spec.service)?;
    req.inner.redirect_uri = crate::api::access::redirect_uri(&state, &req.inner.spec).await?;
    req.inner.project_id = Some(caller.project);
    req.inner.instance = Some(caller.instance);
    crate::broker_admin::forward_json(
        &state,
        weft_broker_client::protocol::ADMIN_OAUTH_BEGIN,
        &Tenanted { tenant: caller.tenant, inner: req },
    )
    .await
    .map(Json)
}

#[derive(Debug, Deserialize)]
pub struct StatusQuery {
    pub state: String,
}

/// `GET /instance/connections/status?state=`: the connect page's poll after
/// opening a consent or a chooser. `null` while it is live, then the
/// outcome, for two minutes once it was read, then 410 (as for a state that
/// is unknown or expired).
pub async fn connect_status(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Query(q): Query<StatusQuery>,
) -> Result<Json<Option<serde_json::Value>>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    weft_access_store::read_connect_result(&state.pg_pool, &caller.tenant, &q.state)
        .await
        .map(Json)
        .map_err(access_store_error)
}

/// `PUT /instance/values`: give values for fields, and clear others, all at
/// once. Refused naming every value the program refuses; a live trigger
/// of the instance that reads one is set up again with the new values
/// before the answer (see `crate::instance_values`), and the answer names
/// it.
pub async fn set_values(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Json(req): Json<weft_core::instance_door::ValuesRequest>,
) -> Result<Json<ValuesChanged>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    let clear: Vec<(String, String)> = req.clear.into_iter().map(|f| (f.node, f.field)).collect();
    crate::instance_values::change(&state, &caller.tenant, caller.project, &caller.instance, &req.set, &clear)
        .await
        .map(Json)
}

/// Which list, of which field, to look up.
// SYNC: LookupRequest <-> packages/weft-connect/src/core/wire.ts InstanceLookupRequest
#[derive(Debug, Deserialize)]
pub struct LookupRequest {
    pub node: String,
    pub field: String,
    /// Which of the field widget's `sources`, by position: a `list` or a
    /// `granted` one.
    pub source: usize,
    #[serde(default)]
    pub query: String,
    /// The picked values of the fields this one depends on.
    #[serde(default)]
    pub parents: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub cursor: Option<String>,
}

/// `POST /instance/lookup`: a page of the options a field's list offers,
/// read through the connection the instance's run would use there (see
/// `weft_core::instance::lookup_connection`). The instance names only the
/// field and which of its sources; the address called and the
/// connection signing it come from the program, so an instance token makes
/// no call the program does not declare.
pub async fn lookup(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Json(req): Json<LookupRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    let (source, connection) = field_source(&state, &caller, &req.node, &req.field, req.source).await?;
    match source {
        weft_core::node::ResourceSource::List { lookup, .. } => {
            let access_id = if lookup.public { None } else { Some(signing(&connection, &req.node, &req.field)?.id) };
            let request = weft_access_store::LookupRequest {
                for_instance: Some(caller.scope()),
                access_id,
                service: connection.map(|wired| wired.service),
                lookup,
                query: req.query,
                parents: req.parents,
                cursor: req.cursor,
            };
            crate::broker_admin::forward_json(&state, weft_broker_client::protocol::ADMIN_LOOKUP, &Tenanted { tenant: caller.tenant, inner: request })
                .await
                .map(Json)
        }
        weft_core::node::ResourceSource::Granted { from, label, value } => {
            let weft_core::instance::WiredConnection { id: access_id, service, .. } =
                own_signing(&connection, &req.node, &req.field)?;
            let request =
                weft_access_store::GrantedQuery { for_instance: Some(caller.scope()), access_id, service, from, label, value };
            crate::broker_admin::forward_json(&state, weft_broker_client::protocol::ADMIN_GRANTED, &Tenanted { tenant: caller.tenant, inner: request })
                .await
                .map(Json)
        }
        _ => Err((
            StatusCode::BAD_REQUEST,
            format!("source {} of '{}.{}' is not a list to look up", req.source, req.node, req.field),
        )),
    }
}

/// Which field's picker to open.
// SYNC: PickerRequest <-> packages/weft-connect/src/core/wire.ts InstancePickerRequest
#[derive(Debug, Deserialize)]
pub struct PickerRequest {
    pub node: String,
    pub field: String,
    /// Which of the field widget's `sources`: a `picker` one.
    pub source: usize,
}

/// `POST /instance/picker`: open a field's provider chooser for the
/// instance, signed with the connection its run would use there. Answers
/// the page to open and the state to poll at
/// `/instance/connections/status`, exactly as the editor's picker does.
pub async fn picker(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Json(req): Json<PickerRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    let (source, connection) = field_source(&state, &caller, &req.node, &req.field, req.source).await?;
    let weft_core::node::ResourceSource::Picker { script, code, grants, mime_types } = source else {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("source {} of '{}.{}' is not a picker", req.source, req.node, req.field),
        ));
    };
    let weft_core::instance::WiredConnection { id: access_id, service, .. } = own_signing(&connection, &req.node, &req.field)?;
    let base = crate::api::request_base(&headers)?;
    let picker_state = weft_access_store::begin_picker(
        &state.pg_pool,
        &caller.tenant,
        weft_access_store::BeginPicker { for_instance: Some(caller.scope()), access_id, service, script, code, mime_types, grants },
    )
    .await
    .map_err(|e| access_store_unwritten("open the picker", SAFE_AGAIN, e))?;
    let url = format!("{base}/access/picker/{picker_state}");
    Ok(Json(serde_json::json!({ "state": picker_state, "url": url })))
}

/// The source at position `index` of the widget of `field` at `place`, a
/// field the instance fills, and the connection the instance's run signs it
/// with there.
async fn field_source(
    state: &DispatcherState,
    caller: &InstanceCaller,
    place: &str,
    field: &str,
    index: usize,
) -> Result<(weft_core::node::ResourceSource, Option<weft_core::instance::WiredConnection>), ApiError> {
    let project = caller_project(state, caller).await?;
    let Some(filled) = weft_core::project::instance_filled_places(&project).into_iter().find(|filled| filled.spelled == place) else {
        return Err((StatusCode::NOT_FOUND, format!("'{place}' is no node with a field you fill")));
    };
    let node = filled.node;
    if !weft_core::instance::instance_filled_fields(node).any(|(filled, _)| filled == field) {
        return Err((StatusCode::NOT_FOUND, format!("'{place}.{field}' is no field you fill")));
    }
    let Some(weft_core::node::Widget::RemoteSelect { sources, .. }) =
        node.inputs.iter().find(|i| i.name == field).and_then(|i| i.widget.as_ref())
    else {
        return Err((StatusCode::BAD_REQUEST, format!("'{place}.{field}' has no list to look up")));
    };
    let source = sources
        .get(index)
        .cloned()
        .ok_or_else(|| (StatusCode::BAD_REQUEST, format!("'{place}.{field}' has no source {index}")))?;
    let values = weft_access_store::instance_values(&state.pg_pool, &caller.tenant, caller.project, &caller.instance)
        .await
        .map_err(access_store_error)?;
    let picks = crate::api::project::stored_picks(state, caller.project).await?;
    let connection = weft_core::instance::lookup_connection(&project, &filled.place, field, &values, &picks)
        .and_then(weft_core::instance::LookupConnection::signing)
        .map_err(|why| (StatusCode::CONFLICT, why))?;
    Ok((source, connection))
}

/// The connection a signed source needs, or why there is none.
fn signing(
    connection: &Option<weft_core::instance::WiredConnection>,
    node: &str,
    field: &str,
) -> Result<weft_core::instance::WiredConnection, ApiError> {
    connection.clone().ok_or_else(|| {
        (StatusCode::CONFLICT, format!("'{node}.{field}' reads its list through a connection, and none is wired to it"))
    })
}

/// The instance's OWN connection a `picker` or `granted` source needs:
/// both hand the connection to the instance's browser, so the author's
/// shared one never signs them (see `FieldConnection`).
fn own_signing(
    connection: &Option<weft_core::instance::WiredConnection>,
    node: &str,
    field: &str,
) -> Result<weft_core::instance::WiredConnection, ApiError> {
    let wired = signing(connection, node, field)?;
    if wired.whose != weft_core::instance_door::FieldConnection::Own {
        return Err((
            StatusCode::FORBIDDEN,
            format!("'{node}.{field}' reads through the program author's connection; this source only runs on your own"),
        ));
    }
    Ok(wired)
}

#[derive(Debug, Deserialize)]
pub struct RunsQuery {
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    pub status: Option<weft_core::program::RunStatus>,
}

/// `GET /instance/runs`: the instance's own runs in the token's project,
/// newest first, each failed one with the plain failure in place of why
/// it failed ([`plain_failures`]).
pub async fn runs(
    State(state): State<DispatcherState>,
    headers: HeaderMap,
    Query(q): Query<RunsQuery>,
) -> Result<Json<weft_core::program::RunPage>, ApiError> {
    let caller = instance_caller(&state, &headers).await?;
    let query = crate::store::RunListQuery {
        limit: q.limit.unwrap_or(50).clamp(1, 200),
        offset: q.offset.unwrap_or(0),
        project_id: Some(caller.project),
        status: q.status,
        instance: Some(caller.instance),
        ..Default::default()
    };
    state
        .runs
        .list_runs(&caller.tenant, &query)
        .await
        .map(|page| Json(plain_failures(page)))
        .map_err(|e| crate::api::unavailable_or_internal("read the runs", e))
}

/// An instance token is a visitor of the program, never its owner: a
/// failed run reads as the plain failure (`weft_core::caller::PLAIN_FAILURE`),
/// its node paths and a provider's words left to the owner, who opens it
/// by the run id the summary already carries.
fn plain_failures(mut page: weft_core::program::RunPage) -> weft_core::program::RunPage {
    for run in &mut page.runs {
        if run.error.is_some() {
            run.error = Some(weft_core::caller::PLAIN_FAILURE.to_string());
        }
    }
    page
}

#[cfg(test)]
mod tests {
    use super::{instance_recipe, plain_failures};
    use axum::http::StatusCode;
    use weft_core::program::{RunPage, RunStatus, RunSummary};

    fn recipe(service: &str, asks: &str) -> serde_json::Value {
        serde_json::json!({
            "service": service,
            "acquisition": { "kind": "static", "ways": [{ "fields": [{ "name": "key" }, { "name": "base" }] }] },
            "test": { "url": format!("{{base}}/{asks}") }
        })
    }

    /// A program asking each instance for the account of two services,
    /// one of them twice, beside a connection its owner picks.
    fn program() -> weft_core::ProjectDefinition {
        let node = |id: &str, service: &str, filled: serde_json::Value| {
            serde_json::json!({
                "id": id, "nodeType": "Access", "position": { "x": 0, "y": 0 }, "outputs": [],
                "inputs": [
                    { "name": "account", "portType": "Access", "required": true, "widget": { "kind": "access", "service": service } },
                    { "name": "note", "portType": "String", "required": false }
                ],
                "portLiterals": { "account": filled, "note": { "__weft_instance_filled__": {} } },
                "connectionService": recipe(service, "me")
            })
        };
        let filled = || serde_json::json!({ "__weft_instance_filled__": {} });
        serde_json::from_value(serde_json::json!({
            "id": uuid::Uuid::nil(),
            "nodes": [
                node("shop", "shop", filled()),
                node("mail", "mail", filled()),
                node("mail2", "mail", filled()),
                node("ours", "ours", weft_core::picks::install_picked_literal()),
            ],
            "edges": []
        }))
        .unwrap()
    }

    /// An instance's connect runs on the recipe of the program it talks
    /// to, whichever of the services it asks for is named.
    #[test]
    fn an_instances_connect_runs_on_the_programs_recipe() {
        let program = program();
        for service in ["shop", "mail"] {
            let own: weft_core::AccessSpec = serde_json::from_value(recipe(service, "me")).unwrap();
            assert_eq!(instance_recipe(&program, service).unwrap(), own);
        }
    }

    /// A service the program does not ask the instance for is refused,
    /// the ones its owner picks included, and a program built before
    /// recipes traveled with it says to build it again.
    #[test]
    fn an_instance_connects_only_what_the_program_asks_it_for() {
        let mut program = program();
        for service in ["other", "ours"] {
            let (status, why) = instance_recipe(&program, service).unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(why.contains(&format!("'{service}'")), "{why}");
        }
        program.nodes[0].connection_service = None;
        let (status, why) = instance_recipe(&program, "shop").unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(why.contains("weft build"), "{why}");
    }

    fn run(status: RunStatus, error: Option<&str>) -> RunSummary {
        RunSummary {
            run_id: uuid::Uuid::new_v4(),
            project_id: uuid::Uuid::nil(),
            entry_node: "route".into(),
            status,
            phase: weft_core::primitive::Phase::Fire,
            started_at: 1,
            completed_at: Some(2),
            tags: Vec::new(),
            cancel_cause: None,
            error: error.map(str::to_string),
            skipped_nodes: 0,
            instance: None,
        }
    }

    /// A failed run reads as the plain failure, keeping its id; a run
    /// that did not fail keeps no error.
    #[test]
    fn an_instance_reads_failures_plain() {
        let failed = run(RunStatus::Failed, Some("route.work.ingest: ffprobe failed probing /data/src.mp4"));
        let id = failed.run_id;
        let page = plain_failures(RunPage { runs: vec![failed, run(RunStatus::Completed, None)], total: 2 });
        assert_eq!(page.runs[0].error.as_deref(), Some("Something went wrong"));
        assert_eq!(page.runs[0].run_id, id);
        assert_eq!(page.runs[1].error, None);
    }
}
