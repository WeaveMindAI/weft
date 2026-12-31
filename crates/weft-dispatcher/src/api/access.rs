//! Access-store HTTP surface on the dispatcher: registrations, grants,
//! the connect flows the editor drives, and the `remote_select`
//! resource lookups.
//!
//! Verbs that only touch the DB run here; verbs whose work makes an
//! OUTBOUND call to a tenant-influenced URL (direct connect, OAuth
//! completion, lookups) are forwarded to the broker's access admin,
//! which holds the apps file's secrets.
//!
//! Everything here is tenant-authenticated ([`CallerTenant`]) and
//! answers SUMMARIES only: a stored value (token, secret, refresh
//! token) never leaves the store side; pasted secrets arrive here
//! (editor -> store directly) and are never echoed back. The OAuth
//! callback door is the one outside-caller route
//! ([`oauth_callback`], mounted on the outside surface): the provider
//! redirect carries no tenant bearer, so the state nonce's pending row
//! is what authenticates it.


use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Html;
use axum::Json;
use serde::{Deserialize, Serialize};

use weft_core::access::wire::{
    BeginOAuth, CompletedConnect, ConnectDirect, DoorsAnswer, DoorsRequest, DoorsStatus,
    GrantSummary, MintAppRequest, MintAppResponse, SharedCredentialsAnswer, SharedCredentialsQuery,
    SharedDoorPick, StartedOAuth,
};
use weft_core::migrate::{ExportConnections, ExportedConnections, ImportConnections, ImportedConnections, TransferKey};
use weft_core::storage::Tenanted;

use weft_access_store::ProviderSaid;

use super::{access_store_error, access_store_unwritten, SAFE_AGAIN};
use crate::authenticator::CallerTenant;
use crate::state::DispatcherState;

type ApiError = (StatusCode, String);

/// The callback URL a tenant registers at the provider. Shown by the
/// editor during app registration and used verbatim in the code
/// exchange. The consent rides the operator's browser, so the STABLE
/// address works and never rots (the install's domain once its
/// certificate is issued, `weft_task_store::install_address`); only a
/// provider that restricts its callbacks (`callback` on the spec) moves it
/// to an address that qualifies, loudly when this weft has none.
pub(crate) async fn redirect_uri(state: &DispatcherState, spec: &weft_core::AccessSpec) -> Result<String, ApiError> {
    use weft_core::access::spec::CallbackAddress;
    let stable = state.address.stable().await.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))?;
    // The internet address is asked for only when the stable one does not
    // qualify: a quick tunnel's is read live, and a provider the stable
    // address suits never waits on it.
    let base = match callback_base(&stable, None, spec.callback) {
        Some(base) => Some(base.to_string()),
        None => {
            let internet = state.internet_url().await.map_err(|e| (StatusCode::BAD_GATEWAY, format!("{e:#}")))?;
            callback_base(&stable, internet.as_deref(), spec.callback).map(str::to_string)
        }
    };
    let base = base
        .ok_or_else(|| {
            let why = match spec.callback {
                CallbackAddress::Domain => format!(
                    "the '{}' provider only accepts callback addresses on a domain name, and this weft \
                     answers at none; give the install one with `weft domain add <name>` (\"Your own \
                     domain\" in the cloud guide walks through it)",
                    spec.service
                ),
                _ => format!(
                    "the '{}' provider only accepts https callback URLs and this weft has no https \
                     public address; start the daemon with --public-url",
                    spec.service
                ),
            };
            (StatusCode::PRECONDITION_FAILED, why)
        })?;
    Ok(callback_url(&base))
}

/// The OAuth callback on `base`.
pub(crate) fn callback_url(base: &str) -> String {
    format!("{}/access/oauth/callback", base.trim_end_matches('/'))
}

/// Which base the OAuth callback rides, for a provider accepting
/// `needs`: the STABLE address when it qualifies, else the additional
/// internet address. `None` = no address qualifies. Pure so the branching
/// is unit-tested below.
fn callback_base<'a>(stable: &'a str, internet: Option<&'a str>, needs: weft_core::access::spec::CallbackAddress) -> Option<&'a str> {
    use weft_core::access::spec::CallbackAddress;
    let qualifies = |url: &str| match needs {
        CallbackAddress::Any => true,
        CallbackAddress::Https => url.starts_with("https://"),
        CallbackAddress::Domain => {
            url.starts_with("https://")
                && reqwest::Url::parse(url).ok().and_then(|u| u.host_str().map(str::to_string)).is_some_and(|host| {
                    host.trim_start_matches('[').trim_end_matches(']').parse::<std::net::IpAddr>().is_err()
                })
        }
    };
    [Some(stable), internet].into_iter().flatten().find(|url| qualifies(url))
}

// ---------- Moving connections between installs (`weft migrate connections`) ----------

/// POST /access/migrate/key, on the install connections move TO: a key
/// pair for one move, whose private half stays here.
// SYNC: migrate_key <-> crates/weft-core/src/migrate.rs TransferKey, crates/weft-broker/src/access_admin.rs migrate_key, crates/weft-cli/src/commands/migrate.rs connections
pub async fn migrate_key(State(state): State<DispatcherState>, caller: CallerTenant) -> Result<Json<TransferKey>, ApiError> {
    crate::broker_admin::forward_json(&state, weft_broker_client::protocol::ADMIN_MIGRATE_KEY, &Tenanted { tenant: caller.0 .0, inner: serde_json::Map::new() })
        .await
        .map(Json)
}

/// POST /access/migrate/export, on the install they move FROM: the
/// caller's picked connections, sealed to the target's key (the broker
/// opens and seals; this side never sees a secret).
// SYNC: migrate_export <-> crates/weft-core/src/migrate.rs ExportConnections, crates/weft-broker/src/access_admin.rs migrate_export, crates/weft-cli/src/commands/migrate.rs connections
pub async fn migrate_export(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Json(req): Json<ExportConnections>,
) -> Result<Json<ExportedConnections>, ApiError> {
    req.selection.validate().map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    crate::broker_admin::forward_json(&state, weft_broker_client::protocol::ADMIN_MIGRATE_EXPORT, &Tenanted { tenant: caller.0 .0, inner: req })
        .await
        .map(Json)
}

/// POST /access/migrate/import, on the target: write the sealed batch as
/// the caller's connections.
// SYNC: migrate_import <-> crates/weft-core/src/migrate.rs ImportConnections, crates/weft-broker/src/access_admin.rs migrate_import, crates/weft-cli/src/commands/migrate.rs connections
pub async fn migrate_import(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Json(req): Json<ImportConnections>,
) -> Result<Json<ImportedConnections>, ApiError> {
    crate::broker_admin::forward_json(&state, weft_broker_client::protocol::ADMIN_MIGRATE_IMPORT, &Tenanted { tenant: caller.0 .0, inner: req })
        .await
        .map(Json)
}

// ---------- Doors (which connect doors are actually open) ----------

/// POST /access/doors: which shared-door options this weft can offer
/// for a service. The probe is forwarded to the broker (which holds
/// the registered apps and the runtime-credential probe); the
/// dispatcher adds the callback URL, since only it knows the public
/// host.
pub async fn doors(
    State(state): State<DispatcherState>,
    _caller: CallerTenant,
    Json(req): Json<DoorsRequest>,
) -> Result<Json<DoorsStatus>, ApiError> {
    doors_status(&state, &req).await.map(Json)
}

/// Which doors a connect page offers for `req`'s service, and where its
/// consent comes back: what `/access/doors` answers the editor and
/// `/instance/doors` an instance.
pub(crate) async fn doors_status(state: &DispatcherState, req: &DoorsRequest) -> Result<DoorsStatus, ApiError> {
    let doors: DoorsAnswer =
        crate::broker_admin::forward_json(state, weft_broker_client::protocol::ADMIN_DOORS, req).await?;
    // A provider demanding https on a weft with no https address
    // blocks every CONSENT, not the panel: paste connects need no
    // callback, so the probe reports the block instead of failing.
    let (redirect_uri, consent_blocked) = match redirect_uri(state, &req.spec).await {
        Ok(uri) => (Some(uri), None),
        Err((_, msg)) => (None, Some(msg)),
    };
    // Where this install runs decides which ways to sign in it offers:
    // a local-only one never on a cloud (the broker refuses its connect
    // too; this is what keeps the form from offering it).
    let install = match state.install_info.cloud {
        None => weft_core::install::InstallKind::Local,
        Some(_) => weft_core::install::InstallKind::Cloud,
    };
    let offered_ways = req.spec.ways().iter().filter(|w| w.offered_on(install)).map(|w| w.id.clone()).collect();
    Ok(DoorsStatus { doors, redirect_uri, consent_blocked, offered_ways })
}

/// POST /access/mint-app: run the service's "Create it for me" recipe;
/// forwarded to the broker (see the module docs). Answers the minted
/// app's captured values, for the editor to prefill the "Your own" form.
pub async fn mint_app(
    State(state): State<DispatcherState>,
    _caller: CallerTenant,
    Json(req): Json<MintAppRequest>,
) -> Result<Json<MintAppResponse>, ApiError> {
    crate::broker_admin::forward_json(&state, weft_broker_client::protocol::ADMIN_MINT_APP, &req)
        .await
        .map(Json)
}

// ---------- Grants ----------

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub service: Option<String>,
}

/// GET /access/grants?service=: the author's connected accounts
/// (summaries only). An instance's own connections belong to it, listed
/// through the instance door, never here.
pub async fn list_grants(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Query(q): Query<ListQuery>,
) -> Result<Json<Vec<GrantSummary>>, ApiError> {
    let mut grants = weft_access_store::list_grants(
        &state.pg_pool,
        &caller.0 .0,
        q.service.as_deref(),
        weft_access_store::GrantOwnerScope::Author,
    )
        .await
        .map_err(access_store_error)?;
    // A runtime-owned row is a connection only while the key behind it
    // exists, and only the broker holds the shared-credentials file.
    let services = runtime_owned_services(&grants);
    if !services.is_empty() {
        let answer: SharedCredentialsAnswer = crate::broker_admin::forward_json(
            &state,
            weft_broker_client::protocol::ADMIN_SHARED_CREDENTIALS,
            &SharedCredentialsQuery { services },
        )
        .await?;
        stamp_runtime_credentials(&mut grants, &answer.available);
    }
    Ok(Json(grants))
}

/// The services the runtime-owned rows of a listing resolve through,
/// each once.
fn runtime_owned_services(grants: &[GrantSummary]) -> Vec<String> {
    let mut services: Vec<String> = grants
        .iter()
        .filter(|g| g.owner.is_platform())
        .map(|g| g.service.clone())
        .collect();
    services.sort();
    services.dedup();
    services
}

/// Mark each runtime-owned row with whether the broker holds a
/// credential for its service; stored-credential rows are left as the
/// store answered them.
fn stamp_runtime_credentials(grants: &mut [GrantSummary], available: &[String]) {
    for grant in grants.iter_mut().filter(|g| g.owner.is_platform()) {
        grant.has_credential = available.contains(&grant.service);
    }
}

/// DELETE /access/grants/{id}
pub async fn delete_grant(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Path(id): Path<uuid::Uuid>,
) -> Result<Json<()>, ApiError> {
    weft_access_store::delete_grant(&state.pg_pool, &caller.0 .0, id, weft_access_store::GrantOwnerScope::Author)
        .await
        .map(Json)
        .map_err(|e| access_store_unwritten("delete the connection", SAFE_AGAIN, e))
}

// ---------- Connect flows ----------

/// POST /access/connect/direct: a paste / mint / server-to-server
/// connect that completes in one request. Forwarded to the broker,
/// which makes the spec's test call / token exchange (see the module
/// docs).
pub async fn connect_direct(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Json(mut req): Json<SharedDoorPick<ConnectDirect>>,
) -> Result<Json<CompletedConnect>, ApiError> {
    // The author's door makes the author's connections; an instance's are
    // made at the instance door, as that instance.
    req.inner.instance = None;
    crate::broker_admin::forward_json(
        &state,
        weft_broker_client::protocol::ADMIN_CONNECT_DIRECT,
        &Tenanted { tenant: caller.0 .0, inner: req },
    )
    .await
    .map(Json)
}

/// POST /access/connect/begin: park a pending browser consent and
/// answer the consent URL the editor opens. Forwarded to the broker
/// (which resolves the fallback app and parks the row); the dispatcher
/// fills the callback URL first, since only it knows the public host.
pub async fn connect_begin(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Json(mut req): Json<SharedDoorPick<BeginOAuth>>,
) -> Result<Json<StartedOAuth>, ApiError> {
    req.inner.instance = None;
    req.inner.redirect_uri = redirect_uri(&state, &req.inner.spec).await?;
    crate::broker_admin::forward_json(
        &state,
        weft_broker_client::protocol::ADMIN_OAUTH_BEGIN,
        &Tenanted { tenant: caller.0 .0, inner: req },
    )
    .await
    .map(Json)
}

#[derive(Debug, Deserialize)]
pub struct ConnectStatusQuery {
    pub state: String,
}

/// GET /access/connect/status?state=: the editor's poll after opening
/// the consent page. Answers the parked outcome (`{"grant":..}`
/// or `{"error":..}`), or `null` while the consent is still pending. Asked
/// again it answers the same, for two minutes once it was read.
/// 410 once nothing is live under the state (unknown, read before that,
/// or expired): the poll stops there.
pub async fn connect_status(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Query(q): Query<ConnectStatusQuery>,
) -> Result<Json<Option<serde_json::Value>>, ApiError> {
    weft_access_store::read_connect_result(&state.pg_pool, &caller.0 .0, &q.state)
        .await
        .map(Json)
        .map_err(access_store_error)
}

// ---------- The OAuth callback door (outside-caller surface) ----------

#[derive(Debug, Deserialize)]
pub struct CallbackQuery {
    pub state: Option<String>,
    pub code: Option<String>,
    /// The provider's refusal (the user clicked deny, a bad scope).
    pub error: Option<String>,
    pub error_description: Option<String>,
}

/// GET /access/oauth/callback: where the provider redirects the
/// browser after consent. Completes the exchange and answers a tiny
/// human page; the EDITOR learns the outcome through its status poll,
/// never through this response.
pub async fn oauth_callback(
    State(state): State<DispatcherState>,
    Query(q): Query<CallbackQuery>,
) -> Html<String> {
    let said = provider_said(&q);
    let outcome = match (&q.state, said) {
        // Forwarded to the broker, which makes the code-for-token
        // exchange, or parks the refusal so the poll that waits on
        // this sign-in ends now.
        (Some(st), Some(said)) => {
            let fwd: Result<CompletedConnect, ApiError> = crate::broker_admin::forward_json(
                &state,
                weft_broker_client::protocol::ADMIN_OAUTH_COMPLETE,
                &weft_access_store::OAuthComplete { state: st.clone(), said },
            )
            .await;
            match fwd {
                Ok(done) => Ok(done.grant),
                Err((_, msg)) => Err(msg),
            }
        }
        // A refusal with no state belongs to no sign-in we can name:
        // the page still says why.
        (None, Some(ProviderSaid::Refused(why))) => Err(why),
        _ => Err("the sign-in redirect is missing its code or state".into()),
    };
    let body = match outcome {
        Ok(grant) => format!(
            "<h2>Connected{}</h2><p>You can close this tab and return to the editor.</p>",
            grant
                .identity
                .as_deref()
                .map(|i| format!(" as {}", html_escape(i)))
                .unwrap_or_default()
        ),
        Err(reason) => format!(
            "<h2>Sign-in failed</h2><p>{}</p><p>Close this tab and retry from the editor.</p>",
            html_escape(&reason)
        ),
    };
    Html(format!(
        "<!doctype html><meta charset=\"utf-8\"><title>weft</title>\
         <body style=\"font-family: system-ui; margin: 4rem auto; max-width: 32rem\">{body}</body>"
    ))
}

/// What the redirect carries: a refusal wins over a code, and neither
/// is `None`.
fn provider_said(q: &CallbackQuery) -> Option<ProviderSaid> {
    match (&q.error, &q.code) {
        (Some(err), _) => Some(ProviderSaid::Refused(format!(
            "the provider refused the sign-in: {err}{}",
            q.error_description.as_deref().map(|d| format!(" ({d})")).unwrap_or_default()
        ))),
        (None, Some(code)) => Some(ProviderSaid::Code(code.clone())),
        (None, None) => None,
    }
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

// ---------- Resource lookups (remote_select) ----------

/// POST /access/lookup: run a `remote_select` lookup through the
/// stored access. Forwarded to the broker, which holds the token and
/// makes the call; the editor sees label/id pairs only.
pub async fn lookup(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Json(mut req): Json<weft_access_store::LookupRequest>,
) -> Result<Json<weft_access_store::LookupPage>, ApiError> {
    // The author's door: an instance's connection is never the author's to read
    // through, whatever the body claims.
    req.for_instance = None;
    crate::broker_admin::forward_json(
        &state,
        weft_broker_client::protocol::ADMIN_LOOKUP,
        &Tenanted { tenant: caller.0 .0, inner: req },
    )
    .await
    .map(Json)
}

// ---------- Resource picker sessions ----------

/// POST /access/picker/begin: park a picker session (the node-declared
/// chooser script + glue, and the connection it picks against) and
/// answer the weft-served page's address. The editor opens the page
/// in the user's browser and polls `/access/connect/status` for the
/// parked pick, exactly like a consent.
pub async fn picker_begin(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    headers: axum::http::HeaderMap,
    Json(mut req): Json<weft_access_store::BeginPicker>,
) -> Result<Json<serde_json::Value>, ApiError> {
    // The author's door (see `lookup`).
    req.for_instance = None;
    let base = crate::api::request_base(&headers)?;
    let picker_state = weft_access_store::begin_picker(&state.pg_pool, &caller.0 .0, req)
        .await
        .map_err(|e| access_store_unwritten("open the picker", SAFE_AGAIN, e))?;
    // Built from THIS request's own host, like every other link a
    // caller is about to fetch. The editor asks for this address and
    // then opens it in the person's browser, so it has to be the
    // address the editor itself reached: one install answers on several
    // at once (the operator's loopback, a tunnel name, an ingress host),
    // and a configured constant is wrong for every caller arriving at
    // one of the others, invisibly until the page will not load.
    let url = format!("{base}/access/picker/{picker_state}");
    Ok(Json(serde_json::json!({ "state": picker_state, "url": url })))
}

/// GET /access/picker/{state}: the picker page (outside surface, like
/// the OAuth callback: the state nonce's parked session, minted by the
/// tenant-authenticated begin, is what authenticates it). Serves a
/// page that loads the NODE-DECLARED chooser script, runs the node
/// author's glue with the connection's own token, and posts the picked
/// resource back. The glue runs HERE, scoped to this page, never
/// inside the editor.
pub async fn picker_page(
    State(state): State<DispatcherState>,
    headers: axum::http::HeaderMap,
    Path(picker_state): Path<String>,
) -> Result<Html<String>, ApiError> {
    let session = weft_access_store::load_picker(&state.pg_pool, &picker_state)
        .await
        .map_err(access_store_error)?;
    // The connection's token, resolved on the broker (a refresh makes
    // an outbound call).
    #[derive(Serialize)]
    struct TokenQuery {
        access_id: uuid::Uuid,
        service: String,
        for_instance: Option<weft_core::instance::InstanceScope>,
    }
    #[derive(Deserialize)]
    struct Token {
        token: String,
        client_id: Option<String>,
    }
    let token: Token = crate::broker_admin::forward_json(
        &state,
        weft_broker_client::protocol::ADMIN_PICKER_TOKEN,
        &Tenanted {
            tenant: session.tenant.clone(),
            inner: TokenQuery {
                access_id: session.access_id,
                service: session.service.clone(),
                for_instance: session.for_instance.clone(),
            },
        },
    )
    .await?;
    // The page this address is written into is the page being served
    // right now, and it posts its answer back itself, so the caller and
    // the fetcher are the same client: the request's own host again.
    let result_url = format!(
        "{}/access/picker/{picker_state}/result",
        crate::api::request_base(&headers)?
    );
    // The page runs NODE-declared script on purpose, un-sandboxed:
    // provider choosers (Google's included) need their own cookies for
    // the signed-in session their UI rides, and a sandbox blocks every
    // frame's cookies wholesale. What keeps this page harmless is what
    // it can reach: one session's own token, on a host that serves no
    // cookie-authenticated surface.
    Ok(Html(render_picker_page(
        &session.script,
        &session.code,
        &token.token,
        token.client_id.as_deref(),
        &session.mime_types,
        &result_url,
    )))
}

/// The picker page's HTML. The session's dynamic values travel as ONE
/// json block (script-safe escaped); the author's glue is inlined
/// verbatim, deliberately: it is the node's own code, running on this
/// scoped page with this connection's token, which is the whole
/// design (the editor never runs it).
fn render_picker_page(
    script: &str,
    code: &str,
    token: &str,
    client_id: Option<&str>,
    mime_types: &[String],
    result_url: &str,
) -> String {
    let data = serde_json::json!({
        "token": token,
        "clientId": client_id,
        "mimeTypes": mime_types,
        "resultUrl": result_url,
    })
    .to_string()
    // `<` cannot appear un-escaped inside a script-ish block (it could
    // open `</script>`); JSON strings render `<` identically.
    .replace('<', "\\u003c");
    let script_attr = html_escape(script);
    format!(
        "<!doctype html><meta charset=\"utf-8\"><title>weft picker</title>\
         <body style=\"font-family: system-ui; margin: 2rem\">\
         <p id=\"weft-status\">Opening the chooser...</p>\
         <script id=\"weft-picker-data\" type=\"application/json\">{data}</script>\
         <script src=\"{script_attr}\"></script>\
         <script>\
         const weftData = JSON.parse(document.getElementById('weft-picker-data').textContent);\
         let weftDone = false;\
         async function weftPost(body, note) {{\
           if (weftDone) return; weftDone = true;\
           try {{ await fetch(weftData.resultUrl, {{ method: 'POST',\
             headers: {{ 'content-type': 'application/json' }},\
             body: JSON.stringify(body) }}); }} catch (e) {{}}\
           document.getElementById('weft-status').textContent = note;\
         }}\
         const weft = {{\
           token: weftData.token,\
           clientId: weftData.clientId,\
           mimeTypes: weftData.mimeTypes,\
           done(picked) {{ weftPost({{ picked: {{ id: String(picked.id),\
             label: picked.label ? String(picked.label) : String(picked.id) }} }},\
             'Picked. You can close this tab.'); }},\
           cancel() {{ weftPost({{ cancelled: true }},\
             'Nothing picked. You can close this tab.'); }},\
           fail(message) {{ weftPost({{ error: String(message) }},\
             'The chooser failed: ' + String(message)); }},\
         }};\
         (async () => {{\n{code}\n}})().catch((e) => weft.fail(e));\
         </script></body>"
    )
}

/// POST /access/picker/{state}/result: the picker page posts its
/// outcome (outside surface; the single-use state nonce authenticates
/// it). Only the two legal shapes are parked; anything else is a 400.
// SYNC: the parked shapes <-> packages/weft-connect/src/core/wire.ts PickerOutcome
pub async fn picker_result(
    State(state): State<DispatcherState>,
    Path(picker_state): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<()>, ApiError> {
    let parked = if body.get("cancelled").and_then(serde_json::Value::as_bool) == Some(true) {
        serde_json::json!({ "cancelled": true })
    } else if let Some(err) = body.get("error").and_then(serde_json::Value::as_str) {
        serde_json::json!({ "error": weft_core::truncate_user_string(err, 500) })
    } else if let Some(picked) = body.get("picked") {
        let id = picked.get("id").and_then(serde_json::Value::as_str);
        let label = picked.get("label").and_then(serde_json::Value::as_str);
        match (id, label) {
            (Some(id), Some(label)) if !id.is_empty() => serde_json::json!({ "picked": {
                "id": weft_core::truncate_user_string(id, 500),
                "label": weft_core::truncate_user_string(label, 500),
            }}),
            _ => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "a pick needs a non-empty id and a label".into(),
                ))
            }
        }
    } else {
        return Err((
            StatusCode::BAD_REQUEST,
            "the picker result is `{picked: {id, label}}` or `{error}`".into(),
        ));
    };
    weft_access_store::finish_picker(&state.pg_pool, &picker_state, parked)
        .await
        .map_err(access_store_error)?;
    Ok(Json(()))
}

/// POST /access/granted: read a `granted` resource source off the
/// connection row (the resources recorded during sign-in). Forwarded
/// to the broker beside the other resolve-backed reads.
pub async fn granted(
    State(state): State<DispatcherState>,
    caller: CallerTenant,
    Json(mut req): Json<weft_access_store::GrantedQuery>,
) -> Result<Json<Vec<weft_access_store::LookupItem>>, ApiError> {
    // The author's door (see `lookup`).
    req.for_instance = None;
    crate::broker_admin::forward_json(
        &state,
        weft_broker_client::protocol::ADMIN_GRANTED,
        &Tenanted { tenant: caller.0 .0, inner: req },
    )
    .await
    .map(Json)
}

#[cfg(test)]
mod credential_stamp_tests {
    use super::{runtime_owned_services, stamp_runtime_credentials};
    use weft_core::access::spec::Door;
    use weft_core::access::wire::GrantSummary;
    use weft_core::CredentialOwner;

    fn row(service: &str, owner: CredentialOwner, has_credential: bool) -> GrantSummary {
        GrantSummary {
            id: uuid::Uuid::new_v4(),
            service: service.into(),
            project_id: None,
            instance: None,
            identity: None,
            label: None,
            way: None,
            scopes: vec![],
            permissions_verified: false,
            owner,
            door: Door::Shared,
            expires_at: None,
            value_names: vec![],
            has_credential,
        }
    }

    /// Only runtime-owned rows are asked about, each service once, and
    /// only they are stamped: a stored credential stays as the store
    /// answered it whatever the broker says.
    #[test]
    fn runtime_owned_rows_follow_the_brokers_answer_and_stored_ones_do_not() {
        let mut grants = vec![
            row("openrouter", CredentialOwner::Platform, false),
            row("openrouter", CredentialOwner::Platform, false),
            row("exa", CredentialOwner::Platform, false),
            row("slack", CredentialOwner::Author, true),
        ];
        assert_eq!(runtime_owned_services(&grants), ["exa", "openrouter"]);
        stamp_runtime_credentials(&mut grants, &["openrouter".to_string()]);
        assert_eq!(grants.iter().map(|g| g.has_credential).collect::<Vec<_>>(), [true, true, false, true]);
    }
}

#[cfg(test)]
mod callback_base_tests {
    use super::callback_base;
    use weft_core::access::spec::CallbackAddress::{Any, Domain, Https};

    /// The stable address serves every provider without a demand, tunnel
    /// or not: a tunnel must never rotate the registered callback of a
    /// provider that accepts the stable address.
    #[test]
    fn stable_base_wins_without_a_demand() {
        assert_eq!(callback_base("http://127.0.0.1:14112", None, Any), Some("http://127.0.0.1:14112"));
        assert_eq!(callback_base("http://127.0.0.1:14112", Some("https://x.trycloudflare.com"), Any), Some("http://127.0.0.1:14112"));
    }

    /// An https demand met by the stable address needs no second one.
    #[test]
    fn https_stable_base_meets_the_demand_itself() {
        assert_eq!(callback_base("https://weft.example.com", Some("https://x.trycloudflare.com"), Https), Some("https://weft.example.com"));
        assert_eq!(callback_base("https://34.1.2.3", None, Https), Some("https://34.1.2.3"));
    }

    /// An https demand on an http base uses the internet address iff
    /// it is https; none = no callback, the caller teaches the fix.
    #[test]
    fn https_demand_on_http_base_needs_an_https_internet_address() {
        assert_eq!(callback_base("http://127.0.0.1:14112", Some("https://x.trycloudflare.com"), Https), Some("https://x.trycloudflare.com"));
        assert_eq!(callback_base("http://127.0.0.1:14112", None, Https), None);
        assert_eq!(callback_base("http://127.0.0.1:14112", Some("http://tunnel.local"), Https), None);
    }

    /// A domain demand passes over an address that is an IP, and takes a
    /// tunnel's name instead. The install's domain, once issued, IS the
    /// stable address, so it needs no slot of its own.
    #[test]
    fn a_domain_demand_never_takes_an_ip() {
        assert_eq!(callback_base("https://34.1.2.3", None, Domain), None);
        assert_eq!(callback_base("https://weft.example.com", None, Domain), Some("https://weft.example.com"));
        assert_eq!(callback_base("http://127.0.0.1:14112", Some("https://x.trycloudflare.com"), Domain), Some("https://x.trycloudflare.com"));
    }
}

#[cfg(test)]
mod provider_said_tests {
    use super::{provider_said, CallbackQuery, ProviderSaid};

    fn redirect(code: Option<&str>, error: Option<&str>, description: Option<&str>) -> CallbackQuery {
        CallbackQuery {
            state: Some("the-state".into()),
            code: code.map(str::to_string),
            error: error.map(str::to_string),
            error_description: description.map(str::to_string),
        }
    }

    /// A cancelled sign-in is something the provider said, so it travels
    /// to the pending sign-in like a code does, and it wins over a code.
    #[test]
    fn a_refusal_is_carried_to_the_sign_in_it_answers() {
        let said = provider_said(&redirect(Some("a-code"), Some("access_denied"), Some("the user said no")));
        assert!(
            matches!(&said, Some(ProviderSaid::Refused(why)) if why == "the provider refused the sign-in: access_denied (the user said no)"),
            "{said:?}"
        );
        assert!(matches!(provider_said(&redirect(Some("a-code"), None, None)), Some(ProviderSaid::Code(c)) if c == "a-code"));
        assert!(provider_said(&redirect(None, None, None)).is_none());
    }
}
