//! The authenticated client behind a personal access: apply a
//! service's declared [`AuthStep`]s to every request.
//!
//! ONE implementation serves every place a personal access makes a
//! call: the worker (`ctx.client(&access)`), the store's connect-time
//! test call, and the editor's resource lookups (run store-side). Node
//! authors and node code never see the stored values; auth is a
//! request transform, and the hard cases (SigV4, OAuth 1.0a) are typed
//! signing variants implemented HERE, never author code.
//!
//! Split for testability: [`resolve_steps`] (templates -> concrete
//! strings, pure) and [`apply_steps`] (transform one request, no I/O)
//! carry the logic; the middleware is a thin shim over them. The
//! signers take their time/nonce as inputs, so the official test
//! vectors pin them exactly.

use std::collections::BTreeMap;

use base64::Engine as _;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::project::hash::sha256_hex;
use super::hex_of;
use super::spec::{AnswerReader, AuthStep, RefusalPaths, SignKind, Template};

/// The shared hygiene base for every connection HTTP client:
/// connection establishment bounded, NO total timeout (streams run
/// long, and user-facing waits take no deadline). Redirects are
/// followed (ten at most) with the request's headers, the well-known
/// auth headers dropped when the host changes, as every ordinary HTTP
/// tool does.
///
/// It is the process's guarded client (`crate::outside`): a private,
/// loopback, link-local or cloud-metadata address is refused, at the
/// first address and at every redirect hop, unless the process's list
/// allows it ([`crate::outside::process`]).
pub fn base_client() -> &'static reqwest::Client {
    crate::outside::process().client()
}

/// Who typed the address a connection's `base_url` step holds, which
/// decides whether it may be a private one. The program's author and
/// the install's operator run the program, so an address they typed
/// (a store on their network, a model on their machine) is reached, by
/// that connection's client alone. A visitor of a published program
/// connects their own account to somebody else's program: an address
/// they typed opens nothing, or they could aim the program's worker at
/// its own network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedBy {
    WhoRunsTheProgram,
    AVisitor,
}

impl TypedBy {
    /// Who typed the addresses of a connection `owner` owns.
    pub fn of(owner: &super::CredentialOwner) -> Self {
        match owner {
            super::CredentialOwner::Platform | super::CredentialOwner::Author => TypedBy::WhoRunsTheProgram,
            super::CredentialOwner::Instance(_) => TypedBy::AVisitor,
        }
    }

    /// [`Self::of`] for a stored connection: one an infra node of the
    /// program published (`published_by`) holds what that node made, for
    /// an instance's copy too, so no visitor typed it.
    pub fn of_connection(owner: &super::CredentialOwner, published_by: Option<&str>) -> Self {
        match published_by {
            Some(_) => TypedBy::WhoRunsTheProgram,
            None => TypedBy::of(owner),
        }
    }
}

/// The list a connection's own client checks its addresses against:
/// `on`, and the host of the connection's `base_url` when whoever runs
/// the program typed it. The opening is that client's alone
/// (`crate::outside::PrivateHosts::opening`): no other connection and
/// no plain call of the process reaches the host through it.
pub fn connection_hosts(
    on: &std::sync::Arc<crate::outside::PrivateHosts>,
    steps: &[AppliedStep],
    typed_by: TypedBy,
) -> std::sync::Arc<crate::outside::PrivateHosts> {
    let typed = steps.iter().find_map(|step| match step {
        AppliedStep::BaseUrl { value } if typed_by == TypedBy::WhoRunsTheProgram => Some(value.as_str()),
        _ => None,
    });
    match typed {
        Some(url) => on.opening_for_url(url),
        None => on.clone(),
    }
}

/// The list a connection opens for `host:port`, dialed as something that
/// is not HTTP (a mail server, a database): `on`, and that host and port
/// when whoever runs the program typed them in the connection's stored
/// `values`. A host in a field of its own opens at the port the node
/// dials, since a connection may leave the port to the protocol's usual
/// one; `host:port` in one field, or a URL, opens that port only.
pub fn dialed_hosts(
    on: &std::sync::Arc<crate::outside::PrivateHosts>,
    values: &BTreeMap<String, String>,
    typed_by: TypedBy,
    host: &str,
    port: u16,
) -> std::sync::Arc<crate::outside::PrivateHosts> {
    use crate::outside::HostEntry;
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    let spelled = if bare.contains(':') { format!("[{bare}]:{port}") } else { format!("{bare}:{port}") };
    let Ok(wanted) = HostEntry::parse(&spelled) else { return on.clone() };
    let typed = typed_by == TypedBy::WhoRunsTheProgram
        && (holds_host(values, bare) || holds_address(values, &wanted));
    match typed {
        true => on.opening([wanted]),
        false => on.clone(),
    }
}

/// Whether one of a connection's `values` is `host`, alone.
fn holds_host(values: &BTreeMap<String, String>, host: &str) -> bool {
    values.values().any(|value| value.trim().trim_start_matches('[').trim_end_matches(']').eq_ignore_ascii_case(host))
}

/// Whether one of a connection's `values` is the whole of `wanted`, its
/// port included: `host:port`, or a URL.
fn holds_address(values: &BTreeMap<String, String>, wanted: &crate::outside::HostEntry) -> bool {
    use crate::outside::HostEntry;
    values.values().map(|value| value.trim()).any(|value| {
        HostEntry::parse(value).is_ok_and(|entry| entry == *wanted)
            || url::Url::parse(value).ok().as_ref().and_then(HostEntry::of_url).is_some_and(|entry| entry == *wanted)
    })
}

/// The list a connection opens for `url`, an address that came from
/// somewhere else than its own fields (a signal's settings, a service's
/// answer): `on`, and the host and port of `url` when whoever runs the
/// program typed both in the connection's `values`, in one field or in a
/// field each. The host alone opens nothing here, where [`dialed_hosts`]
/// would open it at any port: whoever filled `url` chose the port. `on`
/// for a text that is no URL (whoever dials it fails on its own).
pub fn dialed_url_hosts(
    on: &std::sync::Arc<crate::outside::PrivateHosts>,
    values: &BTreeMap<String, String>,
    typed_by: TypedBy,
    url: &str,
) -> std::sync::Arc<crate::outside::PrivateHosts> {
    let Some((host, port, wanted)) = whole_url(url) else { return on.clone() };
    let port_beside = || values.values().any(|value| value.trim().parse() == Ok(port));
    let typed = typed_by == TypedBy::WhoRunsTheProgram
        && !wanted.never_reached()
        && (holds_address(values, &wanted) || (holds_host(values, &host) && port_beside()));
    match typed {
        true => on.opening([wanted]),
        false => on.clone(),
    }
}

/// The host (no brackets) and port of `url`, and the entry opening them.
fn whole_url(url: &str) -> Option<(String, u16, crate::outside::HostEntry)> {
    let url = url::Url::parse(url).ok()?;
    let host = url.host_str()?.trim_start_matches('[').trim_end_matches(']').to_string();
    Some((host, url.port_or_known_default()?, crate::outside::HostEntry::of_url(&url)?))
}

/// Who wrote the recipe of a call a signal declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecipeFrom {
    /// The connection's own service, as the connection stores it.
    TheConnection,
    /// The signal's settings, built by a node's code from any value it
    /// was handed.
    TheSignal,
}

/// The list a signal makes a declared call through
/// ([`run_connect_call_on`]). The recipe a connection stores is part of
/// what whoever runs the program connected, so it opens the address it
/// writes, and the one it builds from the values they typed. A visitor's
/// connection opens nothing, whatever its recipe says, and a recipe out
/// of the signal's settings opens only what [`dialed_url_hosts`] does.
pub fn connect_call_hosts<A>(
    on: &std::sync::Arc<crate::outside::PrivateHosts>,
    call: &crate::access::spec::ConnectCall<A>,
    values: &BTreeMap<String, String>,
    typed_by: TypedBy,
    recipe: RecipeFrom,
) -> std::sync::Arc<crate::outside::PrivateHosts> {
    // A call that cannot be built says so itself.
    let Ok(url) = call.url.resolve_url(values) else { return on.clone() };
    match (typed_by, recipe) {
        (TypedBy::AVisitor, _) => on.clone(),
        (TypedBy::WhoRunsTheProgram, RecipeFrom::TheSignal) => dialed_url_hosts(on, values, typed_by, &url),
        (TypedBy::WhoRunsTheProgram, RecipeFrom::TheConnection) => {
            let on = on.opening(crate::outside::HostEntry::written_private(&call.url.0));
            match whole_url(&url) {
                Some((host, port, _)) => dialed_hosts(&on, values, typed_by, &host, port),
                None => on,
            }
        }
    }
}

/// Refuses a request whose address is private as written (an address in
/// numbers, `localhost`) before anything is dialed, and says every
/// refusal under it, a name's or a redirect's included, as itself: the
/// error a caller prints is then the refusal
/// ([`crate::outside::Refused`]), with the line that opens the host. The
/// innermost layer of every client built on [`base_client`], so it sees
/// the address the auth steps settled on. An address weft runs for the
/// run ([`crate::outside::OwnAddresses`]) goes out on its own list's
/// client.
struct OutsideGuard {
    reach: crate::outside::Reach,
    /// Whether the client under it follows redirects.
    follows: bool,
}

fn refused_error(refused: crate::outside::Refused) -> reqwest_middleware::Error {
    reqwest_middleware::Error::Middleware(anyhow::Error::new(refused))
}

/// `e`, or the refusal it holds as the whole error. A name is refused as
/// it resolves, where no port is known: when it is the one `asked` for,
/// the line to add names the port of the call.
fn said_as_refusal(e: reqwest_middleware::Error, asked: Option<crate::outside::HostEntry>) -> reqwest_middleware::Error {
    match refusal_in(&e).cloned() {
        Some(refused) => refused_error(refused.on_the_port_of(asked)),
        None => e,
    }
}

#[async_trait::async_trait]
impl reqwest_middleware::Middleware for OutsideGuard {
    async fn handle(
        &self,
        req: reqwest::Request,
        extensions: &mut http::Extensions,
        next: reqwest_middleware::Next<'_>,
    ) -> reqwest_middleware::Result<reqwest::Response> {
        let hosts = self.reach.hosts_for(req.url()).await.map_err(refused_error)?;
        let asked = crate::outside::HostEntry::of_url(req.url());
        let sent = match std::sync::Arc::ptr_eq(&hosts, self.reach.hosts()) {
            true => next.run(req, extensions).await,
            false if self.follows => hosts.client().execute(req).await.map_err(Into::into),
            false => hosts.client_following_nothing().execute(req).await.map_err(Into::into),
        };
        sent.map_err(|e| said_as_refusal(e, asked))
    }
}

/// Bounds each request end to end, its body included, for calls nobody
/// may be left waiting on.
struct Within(std::time::Duration);

#[async_trait::async_trait]
impl reqwest_middleware::Middleware for Within {
    async fn handle(
        &self,
        mut req: reqwest::Request,
        extensions: &mut http::Extensions,
        next: reqwest_middleware::Next<'_>,
    ) -> reqwest_middleware::Result<reqwest::Response> {
        *req.timeout_mut() = Some(self.0);
        next.run(req, extensions).await
    }
}

/// `layers` (outermost first) over the process's client, with
/// [`OutsideGuard`] under them: a client that signs nothing in.
pub fn client_with(layers: Vec<std::sync::Arc<dyn reqwest_middleware::Middleware>>) -> reqwest_middleware::ClientWithMiddleware {
    client_on(crate::outside::process(), layers)
}

/// [`client_with`] on the list `hosts` and its client.
pub fn client_on(
    hosts: &std::sync::Arc<crate::outside::PrivateHosts>,
    layers: Vec<std::sync::Arc<dyn reqwest_middleware::Middleware>>,
) -> reqwest_middleware::ClientWithMiddleware {
    client_in(&crate::outside::Reach::of(hosts), layers)
}

/// [`client_with`] for whatever `reach` reaches.
pub fn client_in(
    reach: &crate::outside::Reach,
    layers: Vec<std::sync::Arc<dyn reqwest_middleware::Middleware>>,
) -> reqwest_middleware::ClientWithMiddleware {
    let mut builder = reqwest_middleware::ClientBuilder::new(reach.hosts().client().clone());
    for layer in layers {
        builder = builder.with_arc(layer);
    }
    builder.with(OutsideGuard { reach: reach.clone(), follows: true }).build()
}

/// The client of one connection: `outer` (outermost first), then the
/// connection's sign-in ([`AuthMiddleware`]), then [`OutsideGuard`], on
/// the connection's own list ([`connection_hosts`] on `on`). The client
/// under them follows no redirect: the sign-in layer does, so it decides
/// what a hop to another origin still carries.
pub fn connection_client_with(
    on: &std::sync::Arc<crate::outside::PrivateHosts>,
    outer: Vec<std::sync::Arc<dyn reqwest_middleware::Middleware>>,
    steps: Vec<AppliedStep>,
    typed_by: TypedBy,
) -> reqwest_middleware::ClientWithMiddleware {
    let reach = crate::outside::Reach::of(&connection_hosts(on, &steps, typed_by));
    signed_in(&reach, outer, AuthMiddleware::new(steps))
}

/// [`connection_client_with`] for a connection whose reach (its own list,
/// [`connection_hosts`]) the caller already has.
pub fn signed_in(
    reach: &crate::outside::Reach,
    outer: Vec<std::sync::Arc<dyn reqwest_middleware::Middleware>>,
    auth: AuthMiddleware,
) -> reqwest_middleware::ClientWithMiddleware {
    let mut builder = reqwest_middleware::ClientBuilder::new(reach.hosts().client_following_nothing().clone());
    for layer in outer {
        builder = builder.with_arc(layer);
    }
    builder.with(auth).with(OutsideGuard { reach: reach.clone(), follows: false }).build()
}

/// The client of a meter's own follow-up query on a connection: signed in
/// and held to the same reach as the connection's calls, each request
/// bounded by `within`, and following no redirect, since it only ever
/// addresses the provider's own origins.
pub fn follow_up_client(
    reach: &crate::outside::Reach,
    steps: Vec<AppliedStep>,
    within: std::time::Duration,
) -> reqwest_middleware::ClientWithMiddleware {
    signed_in(reach, vec![std::sync::Arc::new(Within(within))], AuthMiddleware::following_nothing(steps))
}

/// Why a declared call ([`run_connect_call`]) did not answer what was
/// asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectCallError {
    /// The call cannot be made as declared (a template naming a value
    /// that is not there): trying again changes nothing.
    Unbuildable(String),
    /// The provider was not reached, or did not answer in time: nothing
    /// says the call itself is wrong, and trying again is the fix.
    Unreached(String),
    /// The provider answered, and refused; `kind` says what fixes it.
    Refused { kind: RefusalKind, why: String },
}

impl std::fmt::Display for ConnectCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnectCallError::Unbuildable(why) | ConnectCallError::Unreached(why) | ConnectCallError::Refused { why, .. } => {
                f.write_str(why)
            }
        }
    }
}

impl std::error::Error for ConnectCallError {}

/// What a provider's refusal says about its fix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalKind {
    /// The provider refused who is calling (401, 403, or a code naming
    /// the token or its scope): the credential has to change, which a
    /// reconnect does.
    Auth,
    /// The provider could not answer now (408, 429, 5xx, or a code
    /// saying it is busy or down, whatever the status): asking again
    /// later can pass.
    Temporary,
    /// The provider refused the request itself: asking again repeats it.
    Other,
}

impl RefusalKind {
    /// The kind of refusal a provider's answer is, read off its status and
    /// its `body` (`Null` when it had none, or none in JSON), the codes it
    /// names read where `paths` says the error sits
    /// ([`RefusalPaths::codes`]). The codes decide first, since a status
    /// alone can mislead: Google answers its rate limits 403, naming
    /// `rateLimitExceeded`. A code saying the provider is busy wins, then
    /// one a new sign-in fixes, then one refusing the request; a body
    /// naming no code known here is read off its status (a success status
    /// carrying a refusal, a false success flag, is then
    /// [`RefusalKind::Other`]). The one reading of every provider answer
    /// weft classifies.
    pub fn of(status: reqwest::StatusCode, paths: RefusalPaths<'_>, body: &serde_json::Value) -> Self {
        let named: Vec<RefusalKind> = paths.codes(body).into_iter().filter_map(RefusalKind::of_code).collect();
        [RefusalKind::Temporary, RefusalKind::Auth, RefusalKind::Other]
            .into_iter()
            .find(|kind| named.contains(kind))
            .unwrap_or_else(|| RefusalKind::of_status(status))
    }

    /// [`RefusalKind::of`] for an answer no recipe declares a reader for
    /// (a holder's own call): its codes read at the conventional `error`.
    pub fn of_answer(status: reqwest::StatusCode, body: &serde_json::Value) -> Self {
        Self::of(status, RefusalPaths::default(), body)
    }

    fn of_status(status: reqwest::StatusCode) -> Self {
        use reqwest::StatusCode;
        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => RefusalKind::Auth,
            StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => RefusalKind::Temporary,
            s if s.is_server_error() => RefusalKind::Temporary,
            _ => RefusalKind::Other,
        }
    }

    /// What an error code known here says, `None` for one it does not
    /// know. Slack's and OAuth's codes are snake_case, Google's `reason`
    /// camelCase and its `status` upper case. Auth only when a reconnect
    /// can fix it: a token refused, or a scope missing (Google's
    /// `insufficientPermissions`); Google's API not switched on for the
    /// project (`accessNotConfigured`) is no credential's fault. Google's
    /// `PERMISSION_DENIED` is left to the status, since it stands for both.
    fn of_code(code: &str) -> Option<Self> {
        Some(match code {
            "invalid_auth" | "not_authed" | "token_revoked" | "token_expired" | "account_inactive" | "missing_scope"
            | "not_allowed_token_type" | "insufficientPermissions" | "authError" | "UNAUTHENTICATED" => RefusalKind::Auth,
            "ratelimited" | "service_unavailable" | "request_timeout" | "internal_error" | "fatal_error"
            | "temporarily_unavailable" | "server_error" | "rateLimitExceeded" | "userRateLimitExceeded" | "backendError"
            | "RESOURCE_EXHAUSTED" | "UNAVAILABLE" => RefusalKind::Temporary,
            "accessNotConfigured" => RefusalKind::Other,
            _ => return None,
        })
    }
}

/// How long one declared call ([`run_connect_call`]) may take, end to end.
/// These are short control calls to a provider (mint a socket address,
/// subscribe, unsubscribe), never a stream a person waits on, and some
/// run while their signal's subscriptions are locked: a provider that
/// accepts the connection and never answers must not hold that lock for
/// ever.
pub const CONNECT_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// `text`, something a provider answered, with every one of `values` in
/// it hidden, as sent or percent-encoded: a refusal travels to whoever
/// connects, and a provider that quotes the request back would hand them
/// the secret it was signed with. A value under six characters is left
/// (a region, a flag), since hiding it would only garble the text.
pub fn without_values<'v>(text: &str, values: impl IntoIterator<Item = &'v str>) -> String {
    let mut hidden: Vec<String> = values
        .into_iter()
        .filter(|value| value.len() >= 6)
        .flat_map(|value| [value.to_string(), super::spec::percent_encode(value)])
        .collect();
    // The longest first, so a value holding another is hidden whole.
    hidden.sort_by_key(|value| std::cmp::Reverse(value.len()));
    hidden.iter().fold(text.to_string(), |text, value| text.replace(value.as_str(), "[hidden]"))
}

/// Execute one declared authenticated call ([`ConnectCall`]): resolve
/// the URL, the body and the auth against `values`, send, refuse a
/// non-success answer loudly with the provider's own words, and hand
/// back the JSON body (Null when the provider answers empty, which
/// several stop calls do). The one executor behind every recipe call
/// (socket mints, subscribe/unsubscribe), wherever it runs. This is a
/// service's own call, on its process's list; one made for a program's
/// signal goes through [`run_connect_call_on`].
pub async fn run_connect_call<A: AnswerReader>(
    call: &crate::access::spec::ConnectCall<A>,
    values: &BTreeMap<String, String>,
) -> Result<serde_json::Value, ConnectCallError> {
    run_connect_call_on(crate::outside::process(), call, values).await
}

/// [`run_connect_call`] checked against the list `hosts`.
pub async fn run_connect_call_on<A: AnswerReader>(
    hosts: &std::sync::Arc<crate::outside::PrivateHosts>,
    call: &crate::access::spec::ConnectCall<A>,
    values: &BTreeMap<String, String>,
) -> Result<serde_json::Value, ConnectCallError> {
    use crate::access::spec::TestMethod;
    let url = call.url.resolve_url(values).map_err(ConnectCallError::Unbuildable)?;
    // Errors name the call by its TEMPLATE, never the resolved URL: a
    // recipe may interpolate a secret into the query, and these strings
    // travel to logs and the user.
    let shown = &call.url.0;
    let steps = resolve_steps(&call.auth, values).map_err(ConnectCallError::Unbuildable)?;
    // The call's address is the recipe's own, so its steps open none.
    let client = connection_client_with(hosts, Vec::new(), steps, TypedBy::AVisitor);
    let mut req = match call.method {
        TestMethod::Get => client.get(&url),
        TestMethod::Post => client.post(&url),
    }
    .timeout(CONNECT_CALL_TIMEOUT);
    if let Some(body) = &call.body {
        req = req.json(&crate::access::spec::resolve_body(body, values).map_err(ConnectCallError::Unbuildable)?);
    }
    if !call.form.is_empty() {
        let form = call
            .form
            .iter()
            .map(|(name, template)| Ok((name.as_str(), template.resolve(values)?)))
            .collect::<Result<Vec<_>, String>>()
            .map_err(ConnectCallError::Unbuildable)?;
        req = req.form(&form);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| ConnectCallError::Unreached(format!("the call to {shown} failed: {}", send_error(e))))?;
    let status = resp.status();
    // A body that stops arriving (the call's deadline) is an answer that
    // never came, not an empty one.
    let body_text = resp
        .text()
        .await
        .map_err(|e| ConnectCallError::Unreached(format!("the answer from {shown} did not arrive: {}", e.without_url())))?;
    let body: serde_json::Value = serde_json::from_str(&body_text).unwrap_or(serde_json::Value::Null);
    let paths = call.answer.refusal_paths();
    // The client id is public, and naming it helps.
    let said = |text: &str| without_values(text, values.iter().filter(|(name, _)| *name != "client_id").map(|(_, value)| value.as_str()));
    if !status.is_success() {
        return Err(ConnectCallError::Refused {
            kind: RefusalKind::of(status, paths, &body),
            why: format!("{shown} answered {status}: {}", crate::truncate_user_string(&said(&body_text), 300)),
        });
    }
    // A refusal answered with a success status, where the call's reader
    // says it sits: the one check of every declared call.
    if let Some(why) = paths.refusal(&body) {
        return Err(ConnectCallError::Refused { kind: RefusalKind::of(status, paths, &body), why: format!("{shown} refused: {}", said(&why.to_string())) });
    }
    Ok(body)
}

/// The refused address inside a send failure, when that is why it failed.
pub fn refusal_in(e: &reqwest_middleware::Error) -> Option<&crate::outside::Refused> {
    match e {
        reqwest_middleware::Error::Reqwest(e) => crate::outside::Refused::in_error(e),
        reqwest_middleware::Error::Middleware(e) => e.chain().find_map(|cause| crate::outside::Refused::in_error(cause)),
    }
}

/// A send failure's text with the URL stripped: reqwest prints the full
/// URL (query and path included) in its errors, and by the time a send
/// fails the auth steps have landed on the request, so that URL can
/// carry a credential (a query token, a path-prefix token). A call
/// refused for its address (`crate::outside`) reads as that refusal
/// alone, which names the host and how to allow it.
pub fn send_error(e: reqwest_middleware::Error) -> String {
    if let Some(refused) = refusal_in(&e) {
        return refused.to_string();
    }
    match e {
        reqwest_middleware::Error::Reqwest(e) => e.without_url().to_string(),
        e => e.to_string(),
    }
}

/// GET `url` expecting a JSON answer, failing loudly with the
/// provider's own words. The one-call shape of what every API node
/// repeats (send, refuse a non-success status quoting the body, parse):
/// `what` names the attempt so the error reads
/// "<what>: ..." / "the service answered <status> trying to <what>".
#[cfg(feature = "runtime")]
pub async fn get_json(
    client: &reqwest_middleware::ClientWithMiddleware,
    url: &str,
    what: &str,
) -> crate::WeftResult<serde_json::Value> {
    json_call(client.get(url), what).await
}

/// POST `body` as JSON to `url` expecting a JSON answer; the POST
/// twin of [`get_json`].
#[cfg(feature = "runtime")]
pub async fn post_json(
    client: &reqwest_middleware::ClientWithMiddleware,
    url: &str,
    body: &serde_json::Value,
    what: &str,
) -> crate::WeftResult<serde_json::Value> {
    json_call(client.post(url).json(body), what).await
}

/// Send a prepared request, any status an answer: the cancelled error
/// when the run was cancelled under it, a node failure naming `what`
/// (without the URL) when it never got one. For a node whose answer is
/// the status itself; [`checked_send`] refuses a non-success one.
#[cfg(feature = "runtime")]
pub async fn send(req: reqwest_middleware::RequestBuilder, what: &str) -> crate::WeftResult<reqwest::Response> {
    req.send().await.map_err(|e| {
        let cancelled = match &e {
            reqwest_middleware::Error::Middleware(e) => {
                matches!(e.downcast_ref::<crate::WeftError>(), Some(crate::WeftError::Cancelled))
            }
            reqwest_middleware::Error::Reqwest(e) => crate::cancellation::is_cancel(e),
        };
        if cancelled {
            crate::WeftError::Cancelled
        } else {
            crate::error::node_error(format!("{what}: {}", send_error(e)))
        }
    })
}

/// Send a prepared request and refuse a non-success status, quoting
/// the provider's own words (see [`error_detail`]). The success
/// response comes back unread, for callers whose answer is not JSON (a
/// download, a raw text body); [`json_call`] is this plus the parse.
#[cfg(feature = "runtime")]
pub async fn checked_send(
    req: reqwest_middleware::RequestBuilder,
    what: &str,
) -> crate::WeftResult<reqwest::Response> {
    use crate::error::node_error;
    let resp = send(req, what).await?;
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let body = resp.text().await.map_err(|e| body_error(what, e))?;
    Err(node_error(format!(
        "the service answered {status} trying to {what}: {}",
        error_detail(&body)
    )))
}

/// A failed read of an answer's body: the cancelled error when the run
/// was cancelled under it, a node failure naming `what` otherwise.
#[cfg(feature = "runtime")]
pub fn body_error(what: &str, e: reqwest::Error) -> crate::WeftError {
    if crate::cancellation::is_cancel(&e) {
        crate::WeftError::Cancelled
    } else {
        crate::error::node_error(format!("{what}: {e}"))
    }
}

/// The provider's own words in a failure body, when it carries one of
/// the common JSON error envelopes: `{"error": {"message": ...}}` /
/// `{"error": "..."}` (Google, and most JSON APIs), top-level
/// `{"message": ...}` (GitHub), `{"detail": ...}` as a string or as an
/// object with a `message` (FastAPI services, ElevenLabs), FastAPI's
/// validation list (`{"detail": [{"loc": [...], "msg": ...}]}`), or
/// top-level `{"description": ...}` (Telegram); or the XML error S3 and
/// the stores that speak its API answer (`<Error><Code>NoSuchKey</Code>
/// <Message>...</Message></Error>`, read as `NoSuchKey: ...`). Otherwise
/// the raw body (truncated), so an HTML 502 from a proxy is still
/// legible.
pub fn error_detail(body: &str) -> String {
    let nested = serde_json::from_str::<serde_json::Value>(body).ok().and_then(|v| {
        v["error"]["message"]
            .as_str()
            .or_else(|| v["error"].as_str())
            .or_else(|| v["message"].as_str())
            .or_else(|| v["detail"].as_str())
            .or_else(|| v["detail"]["message"].as_str())
            .or_else(|| v["description"].as_str())
            .map(str::to_string)
            .or_else(|| validation_errors(&v["detail"]))
    });
    nested
        .or_else(|| xml_error(body))
        .unwrap_or_else(|| body.chars().take(500).collect::<String>())
}

/// The code and message of an S3-style XML error body, `Code: Message`
/// (either alone when the other is missing), or `None` for a body that
/// is no `<Error>` document.
fn xml_error(body: &str) -> Option<String> {
    let error = element(body, "Error")?;
    let code = element(error, "Code").map(xml_text).filter(|c| !c.is_empty());
    let message = element(error, "Message").map(xml_text).filter(|m| !m.is_empty());
    match (code, message) {
        (Some(code), Some(message)) => Some(format!("{code}: {message}")),
        (Some(one), None) | (None, Some(one)) => Some(one),
        (None, None) => None,
    }
}

/// The text between `<tag>` (or `<tag attr..>`) and `</tag>`, the first
/// such element in `xml`.
fn element<'x>(xml: &'x str, tag: &str) -> Option<&'x str> {
    let open = format!("<{tag}");
    let mut from = 0;
    let start = loop {
        let at = from + xml[from..].find(&open)?;
        let after = at + open.len();
        match xml[after..].chars().next()? {
            '>' => break after + 1,
            c if c.is_whitespace() => break after + xml[after..].find('>')? + 1,
            // `<ErrorCode>` when `<Error>` was asked for.
            _ => from = after,
        }
    };
    let end = start + xml[start..].find(&format!("</{tag}>"))?;
    Some(&xml[start..end])
}

/// An XML element's text with its entities read.
fn xml_text(raw: &str) -> String {
    raw.trim()
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// A FastAPI validation list as one line, each entry where it is and
/// what is wrong there: `body.resolution: Input should be '480p' or
/// '720p'; body.seed: Extra inputs are not permitted`. `None` when
/// `detail` is not such a list.
#[cfg(feature = "runtime")]
fn validation_errors(detail: &serde_json::Value) -> Option<String> {
    let entries = detail.as_array().filter(|entries| !entries.is_empty())?;
    let lines = entries
        .iter()
        .map(|entry| {
            let msg = entry["msg"].as_str()?;
            let loc = entry["loc"]
                .as_array()
                .map(|parts| {
                    parts
                        .iter()
                        .map(|part| part.as_str().map(str::to_string).unwrap_or_else(|| part.to_string()))
                        .collect::<Vec<_>>()
                        .join(".")
                })
                .unwrap_or_default();
            Some(if loc.is_empty() { msg.to_string() } else { format!("{loc}: {msg}") })
        })
        .collect::<Option<Vec<_>>>()?;
    Some(lines.join("; "))
}

/// Send a prepared request expecting a JSON answer: refuse a
/// non-success status quoting the provider's own words (through
/// [`checked_send`]), then parse. The one status-and-bail shape behind
/// [`get_json`] / [`post_json`]; public for callers whose request
/// needs its own preparation (a custom content type, a raw multipart
/// body) but the same contract.
#[cfg(feature = "runtime")]
pub async fn json_call(
    req: reqwest_middleware::RequestBuilder,
    what: &str,
) -> crate::WeftResult<serde_json::Value> {
    use crate::error::NodeErrExt;
    let body = checked_send(req, what).await?.text().await.map_err(|e| body_error(what, e))?;
    serde_json::from_str(&body).node_err(what)
}

/// Refuse a JSON answer whose success flag is not `true`. Some services
/// answer every call 200 and say whether it worked inside the body
/// (Slack: `ok` / `error`, Telegram: `ok` / `description`): `ok_field`
/// names the flag, `detail_field` the string naming what went wrong.
/// A missing or non-`true` flag fails loudly with that detail (or the
/// whole answer, truncated, when the detail is absent too); a passing
/// answer comes back for the caller to read.
#[cfg(feature = "runtime")]
pub fn require_ok_flag(
    answer: serde_json::Value,
    ok_field: &str,
    detail_field: &str,
    what: &str,
) -> crate::WeftResult<serde_json::Value> {
    if answer.get(ok_field).and_then(serde_json::Value::as_bool) == Some(true) {
        return Ok(answer);
    }
    let detail = answer
        .get(detail_field)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| answer.to_string().chars().take(500).collect());
    Err(crate::error::node_error(format!("the service refused to {what}: {detail}")))
}

/// The most pages [`cursor_paged`] follows before failing: a bound on a
/// degenerate query or a cursor that loops, so a node fails loudly
/// instead of growing without bound or draining a rate budget.
pub const MAX_PAGES: usize = 50;

/// How a cursor-paged list endpoint speaks: where each page's items
/// sit, where the next cursor sits, and which query parameter carries
/// it back, if one does. Both locations are JSON pointers (`/files`,
/// `/response_metadata/next_cursor`). A cursor that is absent, not a
/// string, or empty ends the listing.
#[derive(Debug, Clone, Copy)]
pub struct CursorPaging<'a> {
    /// Pointer to the page's items array.
    pub items: &'a str,
    /// Pointer to the next page's cursor.
    pub next: &'a str,
    /// The query parameter the cursor is sent back in. `None` for a
    /// service that takes it elsewhere (a field of a POST body), which
    /// the request closure of [`cursor_paged`] puts there itself.
    pub param: Option<&'a str>,
    /// Whether a page may leave the items array out. Some services drop
    /// an empty array from the answer (a Google list with no hits);
    /// for the others a missing array is a malformed answer and fails.
    pub items_may_be_absent: bool,
    /// What the user should do instead when the listing runs past
    /// [`MAX_PAGES`], said to them in the failure ("narrow `query`",
    /// "paste the channel id instead of its name"). Each caller words
    /// it, because only the node knows which of its inputs shrinks the
    /// listing, or that none does.
    pub past_cap_hint: &'a str,
}

/// Page a cursor-paged endpoint: `request` builds the page's request
/// (called once per page, so nothing is cloned) and is handed the
/// cursor (`None` for the first page), which also rides as
/// `paging.param` from the second page on when the paging names one; a
/// service that takes it in a POST body puts it there in `request`
/// (`|cursor| http.post(url).json(&json!({ "start_cursor": cursor }))`).
/// `check` vets each parsed
/// answer (pass `Ok` when the status code says it all, or a closure
/// over [`require_ok_flag`] for a service that answers 200 with an
/// `ok` flag), and `visit` sees each page's items. `visit` returns
/// `Some(t)` to stop early with that answer; a listing that ends
/// without one returns `Ok(None)`. Past [`MAX_PAGES`] pages it fails
/// loudly, telling the user `paging.past_cap_hint`.
#[cfg(feature = "runtime")]
pub async fn cursor_paged<T>(
    paging: CursorPaging<'_>,
    what: &str,
    mut request: impl FnMut(Option<&str>) -> reqwest_middleware::RequestBuilder,
    check: impl Fn(serde_json::Value) -> crate::WeftResult<serde_json::Value>,
    mut visit: impl FnMut(&[serde_json::Value]) -> crate::WeftResult<Option<T>>,
) -> crate::WeftResult<Option<T>> {
    use crate::error::node_error;
    let mut cursor: Option<String> = None;
    for _page in 0..MAX_PAGES {
        let mut req = request(cursor.as_deref());
        if let (Some(param), Some(c)) = (paging.param, &cursor) {
            req = req.query(&[(param, c.as_str())]);
        }
        let answer = check(json_call(req, what).await?)?;
        let page: &[serde_json::Value] = match answer.pointer(paging.items) {
            Some(serde_json::Value::Array(items)) => items,
            None if paging.items_may_be_absent => &[],
            _ => {
                return Err(node_error(format!(
                    "{what}: the answer carries no {} array",
                    paging.items
                )))
            }
        };
        if let Some(found) = visit(page)? {
            return Ok(Some(found));
        }
        cursor = answer
            .pointer(paging.next)
            .and_then(serde_json::Value::as_str)
            .filter(|c| !c.is_empty())
            .map(str::to_string);
        if cursor.is_none() {
            return Ok(None);
        }
    }
    Err(node_error(format!(
        "{what}: more than {MAX_PAGES} pages of results; {}",
        paging.past_cap_hint
    )))
}

/// A REQUIRED string field of a JSON answer: absent or non-string fails
/// the node loudly naming the call and the field, so a blank id never
/// travels downstream to surface later as a confusing failure on an
/// empty value. `what` names what answered (the method, the call).
#[cfg(feature = "runtime")]
pub fn required_str<'a>(
    answer: &'a serde_json::Value,
    what: &str,
    name: &str,
) -> crate::WeftResult<&'a str> {
    use crate::error::NodeErrExt;
    answer
        .get(name)
        .and_then(serde_json::Value::as_str)
        .node_err(format!("the {what} answer carries no {name}"))
}

/// A hand-framed multipart body: `multipart/form-data` for the
/// name-addressed field shape (an upload endpoint's named fields plus
/// a file part), `multipart/related` for the typed-part shape (a JSON
/// metadata part plus the bytes, Drive-style). Collect the parts, then
/// send it with [`StoredBodyExt::multipart`], which streams every part a
/// stored file fills ([`Self::stored`]) straight out of storage.
///
/// The boundary is minted at random PER BODY and verified absent from
/// every part's headers and in-memory payload (multipart framing
/// truncates at the first match, and part content is arbitrary workflow
/// data); the astronomically rare collision re-mints. The scan looks for
/// the BARE `--<boundary>` (no leading CRLF): the part header's own
/// CRLF-CRLF terminator donates a newline right before the payload's
/// first byte, so a payload STARTING with the delimiter would frame a
/// boundary a CRLF-prefixed scan would miss. A streamed part is never
/// read ahead to be scanned: its bytes meet a boundary carrying 122
/// random bits nobody outside this process saw.
pub struct Multipart {
    subtype: &'static str,
    parts: Vec<MultipartPart>,
}

/// One framed part: its header lines (everything between the boundary
/// line and the blank line) and its payload.
struct MultipartPart {
    headers: String,
    payload: Payload,
}

/// What a part carries: bytes in hand, or a stored file streamed out of
/// storage as the body is sent.
enum Payload {
    Bytes(Vec<u8>),
    Stored(crate::storage::StoredBody),
}

/// A value placed inside a quoted-string parameter (a filename in a
/// Content-Disposition): quotes and backslashes escape, and the CR/LF
/// bytes that would break the header line become '_'.
fn quoted_param(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace(['\r', '\n'], "_")
}

/// Whether `--<boundary>` occurs in any part's headers or in-memory
/// payload.
fn boundary_collides(parts: &[MultipartPart], boundary: &str) -> bool {
    let marker = format!("--{boundary}");
    parts.iter().any(|p| {
        p.headers.contains(&marker)
            || match &p.payload {
                Payload::Bytes(bytes) => bytes.windows(marker.len()).any(|w| w == marker.as_bytes()),
                Payload::Stored(_) => false,
            }
    })
}

impl Multipart {
    /// A `multipart/form-data` body ([`Self::text`] / [`Self::file`] /
    /// [`Self::stored`] parts).
    pub fn form_data() -> Self {
        Self { subtype: "form-data", parts: Vec::new() }
    }

    /// A `multipart/related` body ([`Self::part`] / [`Self::stored_part`]
    /// parts).
    pub fn related() -> Self {
        Self { subtype: "related", parts: Vec::new() }
    }

    /// A named text field (form-data).
    pub fn text(mut self, name: &str, value: &str) -> Self {
        assert_eq!(self.subtype, "form-data", "named fields belong to a form-data body");
        self.parts.push(MultipartPart {
            headers: format!(
                "Content-Disposition: form-data; name=\"{}\"",
                quoted_param(name)
            ),
            payload: Payload::Bytes(value.as_bytes().to_vec()),
        });
        self
    }

    /// A named file field with filename and content type (form-data),
    /// of bytes in hand.
    pub fn file(
        mut self,
        name: &str,
        filename: &str,
        content_type: &str,
        bytes: impl Into<Vec<u8>>,
    ) -> Self {
        assert_eq!(self.subtype, "form-data", "named fields belong to a form-data body");
        self.parts.push(MultipartPart {
            headers: file_field_headers(name, filename, content_type),
            payload: Payload::Bytes(bytes.into()),
        });
        self
    }

    /// A named file field (form-data) filled by a stored file, under its
    /// stored name and type, streamed out of storage as the body is sent
    /// (`StorageHandle::body`).
    pub fn stored(mut self, name: &str, file: crate::storage::StoredBody) -> Self {
        assert_eq!(self.subtype, "form-data", "named fields belong to a form-data body");
        self.parts.push(MultipartPart {
            headers: file_field_headers(name, file.filename(), file.mime_type()),
            payload: Payload::Stored(file),
        });
        self
    }

    /// A typed part, addressed by position (related), of bytes in hand.
    pub fn part(mut self, content_type: &str, bytes: impl Into<Vec<u8>>) -> Self {
        assert_eq!(self.subtype, "related", "typed parts belong to a related body");
        self.parts.push(MultipartPart {
            headers: format!("Content-Type: {content_type}"),
            payload: Payload::Bytes(bytes.into()),
        });
        self
    }

    /// A typed part (related) filled by a stored file under its stored
    /// type, streamed out of storage as the body is sent.
    pub fn stored_part(mut self, file: crate::storage::StoredBody) -> Self {
        assert_eq!(self.subtype, "related", "typed parts belong to a related body");
        self.parts.push(MultipartPart { headers: format!("Content-Type: {}", file.mime_type()), payload: Payload::Stored(file) });
        self
    }

    /// The boundary this body is framed with: minted, then verified
    /// absent from every part it can see.
    fn boundary(&self) -> String {
        loop {
            let candidate = format!("weft-{}", uuid::Uuid::new_v4().simple());
            if !boundary_collides(&self.parts, &candidate) {
                return candidate;
            }
        }
    }

    /// Frame a body every part of which is in memory: the Content-Type
    /// header value plus the body bytes. A part a stored file fills is
    /// sent with [`StoredBodyExt::multipart`] instead, which never holds
    /// it in memory; framing one here is a bug in the calling code.
    pub fn build(self) -> (String, Vec<u8>) {
        let boundary = self.boundary();
        let mut body: Vec<u8> = Vec::new();
        for part in &self.parts {
            body.extend_from_slice(format!("--{boundary}\r\n{}\r\n\r\n", part.headers).as_bytes());
            match &part.payload {
                Payload::Bytes(bytes) => body.extend_from_slice(bytes),
                Payload::Stored(_) => panic!("a part a stored file fills is streamed with `multipart`, never framed in memory"),
            }
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        (format!("multipart/{}; boundary={boundary}", self.subtype), body)
    }

    /// Frame the body as a stream: the Content-Type header value, the
    /// body's length, and its bytes, a stored part's read out of storage
    /// as the body is sent.
    fn stream(self) -> (String, u64, crate::storage::ByteStream) {
        use futures::StreamExt;
        let boundary = self.boundary();
        let mut len: u64 = 0;
        let mut pieces: Vec<crate::storage::ByteStream> = Vec::new();
        let fixed = |text: String, len: &mut u64, pieces: &mut Vec<crate::storage::ByteStream>| {
            *len += text.len() as u64;
            pieces.push(crate::storage::bytes_stream(bytes::Bytes::from(text)));
        };
        for part in self.parts {
            fixed(format!("--{boundary}\r\n{}\r\n\r\n", part.headers), &mut len, &mut pieces);
            match part.payload {
                Payload::Bytes(bytes) => {
                    len += bytes.len() as u64;
                    pieces.push(crate::storage::bytes_stream(bytes::Bytes::from(bytes)));
                }
                Payload::Stored(file) => {
                    len += file.len();
                    pieces.push(file.into_stream());
                }
            }
            fixed("\r\n".to_string(), &mut len, &mut pieces);
        }
        fixed(format!("--{boundary}--\r\n"), &mut len, &mut pieces);
        (format!("multipart/{}; boundary={boundary}", self.subtype), len, futures::stream::iter(pieces).flatten().boxed())
    }
}

/// The header lines of a named file field.
fn file_field_headers(name: &str, filename: &str, content_type: &str) -> String {
    format!(
        "Content-Disposition: form-data; name=\"{}\"; filename=\"{}\"\r\n\
         Content-Type: {content_type}",
        quoted_param(name),
        quoted_param(filename),
    )
}

/// Bodies that stream out of storage, on a request a node builds.
pub trait StoredBodyExt {
    /// Send `body` (`StorageHandle::body`) as the whole request body,
    /// streamed out of storage with its `Content-Length` from the file's
    /// record. The content type is the caller's to state (the file's is
    /// `body.mime_type()`).
    fn stored_body(self, body: crate::storage::StoredBody) -> Self;

    /// Send `form` as the request body, with its `Content-Type` and
    /// `Content-Length`, every stored part streamed out of storage.
    fn multipart(self, form: Multipart) -> Self;
}

impl StoredBodyExt for reqwest_middleware::RequestBuilder {
    fn stored_body(self, body: crate::storage::StoredBody) -> Self {
        let len = body.len();
        self.header(reqwest::header::CONTENT_LENGTH, len).body(reqwest::Body::wrap_stream(body.into_stream()))
    }

    fn multipart(self, form: Multipart) -> Self {
        let (content_type, len, stream) = form.stream();
        self.header(reqwest::header::CONTENT_TYPE, content_type)
            .header(reqwest::header::CONTENT_LENGTH, len)
            .body(reqwest::Body::wrap_stream(stream))
    }
}

/// A URL built out of values: a base, then path segments each
/// percent-encoded whole ([`super::spec::percent_encode`]), so an id
/// holding `/`, `?` or `#` stays one segment of the address it was meant
/// for, then query pairs, encoded the same way.
///
/// ```ignore
/// let url = client::url(API, &["files", &id, "copy"])?.query("q", &q).query("pageSize", 50);
/// http.get(url.as_str())
/// // a path for an endpoint: `endpoint.call(Get, client::url("", &["media", &id])?.as_str(), None)`
/// ```
///
/// A segment that is empty, `.` or `..` is refused (an input error):
/// encoding cannot hold it, since an address reads `%2E%2E` as `..` too,
/// so a wired id of `..` would climb out of the path to another address.
///
/// The base is taken as written (a trailing `/` dropped), so it is a
/// constant of the node or an address weft handed it, never a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Url {
    built: String,
    has_query: bool,
}

/// [`Url`]: `base` followed by `segments`.
pub fn url(base: &str, segments: &[&str]) -> crate::WeftResult<Url> {
    let mut url = Url { built: base.trim_end_matches('/').to_string(), has_query: false };
    for segment in segments {
        url = url.segment(segment)?;
    }
    Ok(url)
}

impl Url {
    /// One more path segment, encoded, refused as [`url`] says. Only
    /// before the first query pair.
    pub fn segment(mut self, segment: &str) -> crate::WeftResult<Self> {
        assert!(!self.has_query, "a path segment goes before the query");
        if matches!(segment, "" | "." | "..") {
            return Err(crate::WeftError::Input(format!(
                "`{segment}` cannot be part of an address: an empty, `.` or `..` part would call another address than the one meant"
            )));
        }
        self.built.push('/');
        self.built.push_str(&super::spec::percent_encode(segment));
        Ok(self)
    }

    /// A value whose `/` separate parts the address keeps, such as an
    /// object store key (`photos/2024/a.jpg`, or `photos/`, a folder
    /// marker): each part encoded, an empty part kept since it is part of
    /// the name, a `.` or `..` part refused, and an empty value refused
    /// like an empty segment. Only before the first query pair.
    pub fn key_path(mut self, key: &str) -> crate::WeftResult<Self> {
        assert!(!self.has_query, "a path goes before the query");
        if key.is_empty() || key.split('/').any(|part| matches!(part, "." | "..")) {
            return Err(crate::WeftError::Input(format!(
                "`{key}` cannot be part of an address: an empty value, or a `.` or `..` part, would call another address than the one meant"
            )));
        }
        for part in key.split('/') {
            self.built.push('/');
            self.built.push_str(&super::spec::percent_encode(part));
        }
        Ok(self)
    }

    /// One query pair, both halves encoded (a space is `%20`).
    pub fn query(mut self, name: &str, value: impl std::fmt::Display) -> Self {
        self.built.push(if self.has_query { '&' } else { '?' });
        self.has_query = true;
        self.built.push_str(&super::spec::percent_encode(name));
        self.built.push('=');
        self.built.push_str(&super::spec::percent_encode(&value.to_string()));
        self
    }

    /// [`Self::query`] when `value` is set, the URL unchanged otherwise:
    /// for an optional input that is a query parameter.
    pub fn query_opt(self, name: &str, value: Option<impl std::fmt::Display>) -> Self {
        match value {
            Some(value) => self.query(name, value),
            None => self,
        }
    }

    pub fn as_str(&self) -> &str {
        &self.built
    }
}

impl std::fmt::Display for Url {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.built)
    }
}

impl From<Url> for String {
    fn from(url: Url) -> String {
        url.built
    }
}

/// One auth step with its templates RESOLVED against the grant's
/// stored values: what actually gets applied to a request.
#[derive(Clone, PartialEq)]
pub enum AppliedStep {
    Header { name: String, value: String },
    Query { name: String, value: String },
    Basic { username: String, password: String },
    PathPrefix { value: String },
    BaseUrl { value: String },
    SigV4 { service: String, region: String, access_key_id: String, secret_access_key: String },
    OAuth1a { consumer_key: String, consumer_secret: String, token: String, token_secret: String },
}

impl std::fmt::Debug for AppliedStep {
    /// Redacted: an applied step's values are credentials.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self {
            AppliedStep::Header { .. } => "header",
            AppliedStep::Query { .. } => "query",
            AppliedStep::Basic { .. } => "basic",
            AppliedStep::PathPrefix { .. } => "path_prefix",
            AppliedStep::BaseUrl { .. } => "base_url",
            AppliedStep::SigV4 { .. } => "sigv4",
            AppliedStep::OAuth1a { .. } => "oauth1a",
        };
        write!(f, "AppliedStep::{kind}(<redacted>)")
    }
}

/// Resolve a spec's auth steps against the grant's stored values.
/// Pure; loud on an unknown value name (never an empty substitution).
pub fn resolve_steps(
    steps: &[AuthStep],
    values: &BTreeMap<String, String>,
) -> Result<Vec<AppliedStep>, String> {
    let r = |t: &Template| t.resolve(values);
    steps
        .iter()
        .map(|step| {
            Ok(match step {
                AuthStep::Header { name, value } => {
                    let name = r(name)?;
                    if !super::spec::is_header_name(&name) {
                        return Err(format!(
                            "the connection's header name '{name}' is not a legal HTTP header \
                             name; reconnect with a valid one"
                        ));
                    }
                    AppliedStep::Header { name, value: r(value)? }
                }
                AuthStep::Query { name, value } => {
                    AppliedStep::Query { name: name.clone(), value: r(value)? }
                }
                AuthStep::Basic { username, password } => {
                    AppliedStep::Basic { username: r(username)?, password: r(password)? }
                }
                AuthStep::PathPrefix { value } => AppliedStep::PathPrefix { value: r(value)? },
                AuthStep::BaseUrl { value } => AppliedStep::BaseUrl { value: r(value)? },
                AuthStep::Sign { with } => match with {
                    SignKind::SigV4 { service, region, access_key_id, secret_access_key } => {
                        AppliedStep::SigV4 {
                            service: service.clone(),
                            region: r(region)?,
                            access_key_id: r(access_key_id)?,
                            secret_access_key: r(secret_access_key)?,
                        }
                    }
                    SignKind::OAuth1a { consumer_key, consumer_secret, token, token_secret } => {
                        AppliedStep::OAuth1a {
                            consumer_key: r(consumer_key)?,
                            consumer_secret: r(consumer_secret)?,
                            token: r(token)?,
                            token_secret: r(token_secret)?,
                        }
                    }
                },
            })
        })
        .collect()
}

/// Apply one non-signing step to a URL + header set, the one step
/// application behind every transport (an HTTP request, a socket
/// handshake). Credential-bearing header values are marked sensitive so
/// they never print. Signing steps have no meaning here; the caller
/// routes them (HTTP signs after the plain steps, a handshake refuses
/// them) and handing one in is a caller bug.
pub fn apply_plain_step(
    url: &mut url::Url,
    headers: &mut reqwest::header::HeaderMap,
    step: &AppliedStep,
) -> Result<(), String> {
    match step {
        AppliedStep::Header { name, value } => {
            let name: reqwest::header::HeaderName =
                name.parse().map_err(|_| format!("bad auth header name '{name}'"))?;
            let mut value: reqwest::header::HeaderValue = value
                .parse()
                .map_err(|_| format!("auth header '{name:?}' value is not a legal header"))?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        AppliedStep::Query { name, value } => {
            url.query_pairs_mut().append_pair(name, value);
        }
        AppliedStep::Basic { username, password } => {
            let raw = format!("{username}:{password}");
            let encoded = base64::engine::general_purpose::STANDARD.encode(raw);
            let mut value: reqwest::header::HeaderValue =
                format!("Basic {encoded}").parse().map_err(|_| {
                    "basic auth credentials contain bytes illegal in a header".to_string()
                })?;
            value.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, value);
        }
        AppliedStep::PathPrefix { value } => {
            let path = format!("{}{}", value, url.path());
            url.set_path(&path);
        }
        AppliedStep::BaseUrl { value } => {
            let base: url::Url = value
                .parse()
                .map_err(|e| format!("the access's base URL does not parse: {e}"))?;
            // A stored base decides where this connection's credential
            // travels, so plain http may carry it only inside a private
            // network (this machine, a local or internal S3-compatible
            // store, a LAN service); any host reachable from the public
            // internet must be https.
            let private = crate::outside::HostEntry::of_url(&base).is_some_and(|host| host.is_private_as_written());
            if base.scheme() != "https" && !private {
                return Err(format!(
                    "the access's base URL must be https (its scheme is '{}'); a stored \
                     base decides where this connection's credential travels, and only a \
                     private-network host may receive it over plain http",
                    base.scheme()
                ));
            }
            let node_path = url.path().to_string();
            url.set_scheme(base.scheme())
                .map_err(|_| "the access's base URL has an unusable scheme".to_string())?;
            url.set_host(base.host_str())
                .map_err(|e| format!("the access's base URL has an unusable host: {e}"))?;
            url.set_port(base.port()).map_err(|_| "cannot set port".to_string())?;
            // A base path (https://host/api/v2) prefixes the path
            // the node wrote; a bare host keeps it verbatim.
            let base_path = base.path().trim_end_matches('/');
            if !base_path.is_empty() {
                url.set_path(&format!("{base_path}{node_path}"));
            }
        }
        AppliedStep::SigV4 { .. } | AppliedStep::OAuth1a { .. } => {
            unreachable!("signing steps are routed by the caller, never applied here")
        }
    }
    Ok(())
}

/// Apply the resolved steps to one request, in declaration order.
/// Signing steps run LAST regardless of order (a signature must cover
/// the final URL and headers), which is enforced here rather than
/// trusted to spec authors. `now`/`nonce` feed the signers; production
/// passes the clock and a fresh nonce, tests pass the vector's.
pub fn apply_steps(
    req: &mut reqwest::Request,
    steps: &[AppliedStep],
    now: chrono::DateTime<chrono::Utc>,
    nonce: &str,
) -> Result<(), String> {
    let (signing, plain): (Vec<&AppliedStep>, Vec<&AppliedStep>) = steps
        .iter()
        .partition(|s| matches!(s, AppliedStep::SigV4 { .. } | AppliedStep::OAuth1a { .. }));
    // The request cannot lend its URL and headers at once, so the plain
    // steps stage their headers aside and land in one extend (same
    // insert semantics: a staged name replaces the request's).
    let mut staged = reqwest::header::HeaderMap::new();
    for step in plain {
        apply_plain_step(req.url_mut(), &mut staged, step)?;
    }
    req.headers_mut().extend(staged);
    for step in signing {
        match step {
            AppliedStep::SigV4 { service, region, access_key_id, secret_access_key } => {
                sigv4::sign_request(req, service, region, access_key_id, secret_access_key, now)?;
            }
            AppliedStep::OAuth1a { consumer_key, consumer_secret, token, token_secret } => {
                oauth1a::sign_request(
                    req,
                    consumer_key,
                    consumer_secret,
                    token,
                    token_secret,
                    now.timestamp(),
                    nonce,
                )?;
            }
            _ => unreachable!(),
        }
    }
    Ok(())
}

/// An HTTP client that applies `steps` (already resolved against the
/// connection's values) to every request. What the store uses for test
/// calls and lookups; the worker composes [`AuthMiddleware`] with its
/// metering middleware instead.
pub fn authed_client(steps: Vec<AppliedStep>, typed_by: TypedBy) -> reqwest_middleware::ClientWithMiddleware {
    connection_client_with(crate::outside::process(), Vec::new(), steps, typed_by)
}

/// A middleware-shaped client with NO auth at all, for a node whose
/// optional connection input is absent (the address it calls serves
/// link-shared resources anonymously). Same hygiene base as every
/// connection client, same type, so node code has one client shape.
pub fn plain_client() -> reqwest_middleware::ClientWithMiddleware {
    client_with(Vec::new())
}

/// The auth application as a composable middleware, so the worker can
/// stack it with metering (auth and measurement on ONE client).
pub struct AuthMiddleware {
    steps: Vec<AppliedStep>,
    follows: bool,
}

impl AuthMiddleware {
    /// The sign-in of one connection. It follows redirects itself, so
    /// it sits on a client that follows none
    /// ([`connection_client_with`]).
    pub fn new(steps: Vec<AppliedStep>) -> Self {
        Self { steps, follows: true }
    }

    /// The same sign-in following no redirect: an answer that redirects
    /// is handed back as it is, for a caller that only ever addresses
    /// fixed origins.
    pub fn following_nothing(steps: Vec<AppliedStep>) -> Self {
        Self { steps, follows: false }
    }
}

/// The headers every HTTP tool drops when a redirect leaves the origin,
/// whoever set them.
const NEVER_CARRIED_ELSEWHERE: [reqwest::header::HeaderName; 4] = [
    reqwest::header::AUTHORIZATION,
    reqwest::header::COOKIE,
    reqwest::header::PROXY_AUTHORIZATION,
    reqwest::header::WWW_AUTHENTICATE,
];

/// Where `answer` to a request for `asked` redirects to, when it does.
fn redirect_of(answer: &reqwest::Response, asked: &url::Url) -> Option<url::Url> {
    if !matches!(answer.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
        return None;
    }
    let to = asked.join(answer.headers().get(reqwest::header::LOCATION)?.to_str().ok()?).ok()?;
    matches!(to.scheme(), "http" | "https").then_some(to)
}

/// Whether the redirect `status` of a `method` request is followed with
/// a GET and no body.
fn becomes_get(status: u16, method: &reqwest::Method) -> bool {
    match status {
        301 | 302 => method == reqwest::Method::POST,
        303 => method != reqwest::Method::HEAD,
        _ => false,
    }
}

/// `req` without its body, for a hop that carries none.
fn without_body(req: &reqwest::Request) -> reqwest::Request {
    let mut bare = reqwest::Request::new(req.method().clone(), req.url().clone());
    *bare.headers_mut() = req.headers().clone();
    *bare.timeout_mut() = req.timeout().copied();
    *bare.version_mut() = req.version();
    bare
}

/// The request that follows `sent` (a copy of the one just answered
/// `status`) to `to`. A hop to another origin (another host, port or
/// scheme, so https going down to http too) loses every header the
/// connection's sign-in `added` and the ones no tool carries elsewhere:
/// a credential travels to the origin it was made for and nowhere else.
/// A POST answered 301 or 302, and anything but a HEAD answered 303, is
/// followed with a GET and no body, as reqwest's own client does.
pub fn redirected(mut sent: reqwest::Request, status: u16, to: url::Url, added: &[reqwest::header::HeaderName]) -> reqwest::Request {
    if becomes_get(status, sent.method()) {
        *sent.method_mut() = reqwest::Method::GET;
        *sent.body_mut() = None;
        for name in [
            reqwest::header::CONTENT_TYPE,
            reqwest::header::CONTENT_LENGTH,
            reqwest::header::CONTENT_ENCODING,
            reqwest::header::TRANSFER_ENCODING,
        ] {
            sent.headers_mut().remove(name);
        }
    }
    if sent.url().origin() != to.origin() {
        for name in added.iter().chain(&NEVER_CARRIED_ELSEWHERE) {
            sent.headers_mut().remove(name);
        }
    }
    *sent.url_mut() = to;
    sent
}

#[async_trait::async_trait]
impl reqwest_middleware::Middleware for AuthMiddleware {
    async fn handle(
        &self,
        mut req: reqwest::Request,
        extensions: &mut http::Extensions,
        next: reqwest_middleware::Next<'_>,
    ) -> reqwest_middleware::Result<reqwest::Response> {
        let before = req.headers().clone();
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        apply_steps(&mut req, &self.steps, chrono::Utc::now(), &nonce)
            .map_err(|e| reqwest_middleware::Error::Middleware(anyhow::anyhow!(e)))?;
        let added: Vec<reqwest::header::HeaderName> =
            req.headers().keys().filter(|name| before.get(*name) != req.headers().get(*name)).cloned().collect();
        for _ in 0..crate::outside::MAX_REDIRECTS {
            // A body that streams cannot be sent twice, so a redirect
            // that keeps it is handed to the node as the answer it is;
            // one that drops it is followed.
            let copy = req.try_clone();
            let streamed = copy.is_none();
            let again = copy.unwrap_or_else(|| without_body(&req));
            let asked = req.url().clone();
            let answer = next.clone().run(req, extensions).await?;
            if !self.follows {
                return Ok(answer);
            }
            let Some(to) = redirect_of(&answer, &asked) else { return Ok(answer) };
            if streamed && !becomes_get(answer.status().as_u16(), again.method()) {
                return Ok(answer);
            }
            req = redirected(again, answer.status().as_u16(), to, &added);
        }
        Err(reqwest_middleware::Error::Middleware(anyhow::anyhow!(
            "the request was redirected more than {} times, the last time to {}",
            crate::outside::MAX_REDIRECTS,
            req.url().host_str().unwrap_or("an address with no host")
        )))
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}


/// AWS Signature Version 4 (S3, R2, every S3-compatible store).
///
/// The pure core ([`sigv4::signature`]) takes every input explicitly
/// and is pinned to the official AWS documentation vector; the request
/// wrapper adds the `x-amz-date` / `x-amz-content-sha256` headers and
/// the `Authorization` header.
pub mod sigv4 {
    use super::*;

    /// The AWS "uri-encode" charset: unreserved chars stay, everything
    /// else percent-encodes (uppercase hex), '/' included. The only
    /// caller is the canonical query, where a slash inside a value is
    /// data, never a segment separator.
    fn uri_encode(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        for b in s.bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                    out.push(b as char)
                }
                _ => out.push_str(&format!("%{b:02X}")),
            }
        }
        out
    }

    /// The canonical query string: pairs sorted by encoded name then
    /// encoded value.
    fn canonical_query(url: &url::Url) -> String {
        let mut pairs: Vec<(String, String)> = url
            .query_pairs()
            .map(|(k, v)| (uri_encode(&k), uri_encode(&v)))
            .collect();
        pairs.sort();
        pairs.into_iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&")
    }

    /// The pure SigV4 signature over explicit inputs. `headers` are the
    /// SIGNED headers as (lowercase name, trimmed value), pre-sorted by
    /// name; `payload_hash` is hex(sha256(body)) or `UNSIGNED-PAYLOAD`.
    /// Returns (signature hex, credential scope, signed-headers list).
    #[allow(clippy::too_many_arguments)]
    pub fn signature(
        method: &str,
        url: &url::Url,
        headers: &[(String, String)],
        payload_hash: &str,
        service: &str,
        region: &str,
        secret_access_key: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> (String, String, String) {
        let date = at.format("%Y%m%d").to_string();
        let timestamp = at.format("%Y%m%dT%H%M%SZ").to_string();
        let canonical_headers: String =
            headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
        let signed_headers =
            headers.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>().join(";");
        // S3's single-encode convention: the canonical URI is the path
        // EXACTLY as it goes on the wire (`url.path()` is already
        // percent-encoded once; reqwest sends those bytes verbatim).
        // Re-encoding here would double-encode every escaped byte
        // (`%20` -> `%2520`) and sign a different path than the one
        // sent, so any key with a space, `+`, `&`, or non-ASCII would
        // answer 403 SignatureDoesNotMatch.
        let canonical_request = format!(
            "{method}\n{}\n{}\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
            url.path(),
            canonical_query(url),
        );
        let scope = format!("{date}/{region}/{service}/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
            sha256_hex(canonical_request.as_bytes())
        );
        let k_date = hmac_sha256(format!("AWS4{secret_access_key}").as_bytes(), date.as_bytes());
        let k_region = hmac_sha256(&k_date, region.as_bytes());
        let k_service = hmac_sha256(&k_region, service.as_bytes());
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let sig = hex_of(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
        (sig, scope, signed_headers)
    }

    /// Sign a request in place: stamps `x-amz-date`,
    /// `x-amz-content-sha256`, and `Authorization`. A buffered body is
    /// hashed; a streaming body signs as `UNSIGNED-PAYLOAD` (the S3
    /// streaming convention).
    pub fn sign_request(
        req: &mut reqwest::Request,
        service: &str,
        region: &str,
        access_key_id: &str,
        secret_access_key: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), String> {
        let timestamp = at.format("%Y%m%dT%H%M%SZ").to_string();
        let payload_hash = match req.body() {
            None => sha256_hex(b""),
            Some(body) => match body.as_bytes() {
                Some(bytes) => sha256_hex(bytes),
                None => "UNSIGNED-PAYLOAD".to_string(),
            },
        };
        let host = req
            .url()
            .host_str()
            .map(|h| match req.url().port() {
                Some(p) => format!("{h}:{p}"),
                None => h.to_string(),
            })
            .ok_or("sigv4: request URL has no host")?;
        // The three headers every S3-class request signs. Sorted by name.
        let headers = vec![
            ("host".to_string(), host),
            ("x-amz-content-sha256".to_string(), payload_hash.clone()),
            ("x-amz-date".to_string(), timestamp.clone()),
        ];
        let (sig, scope, signed_headers) = signature(
            req.method().as_str(),
            req.url(),
            &headers,
            &payload_hash,
            service,
            region,
            secret_access_key,
            at,
        );
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, \
             SignedHeaders={signed_headers}, Signature={sig}"
        );
        let h = req.headers_mut();
        h.insert("x-amz-date", timestamp.parse().expect("timestamp is ascii"));
        h.insert(
            "x-amz-content-sha256",
            payload_hash.parse().expect("hash is ascii"),
        );
        let mut auth_value: reqwest::header::HeaderValue =
            auth.parse().expect("signature is ascii");
        auth_value.set_sensitive(true);
        h.insert(reqwest::header::AUTHORIZATION, auth_value);
        Ok(())
    }
}

/// OAuth 1.0a request signing, HMAC-SHA1 (X/Twitter). Pure core pinned
/// to the RFC/Twitter documentation vector; the request wrapper
/// collects query (and form-body) parameters and sets `Authorization`.
pub mod oauth1a {
    use super::*;
    use sha1::Sha1;

    /// RFC 3986 percent-encode (the OAuth 1.0a rule).
    fn pct(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        for b in s.bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                    out.push(b as char)
                }
                _ => out.push_str(&format!("%{b:02X}")),
            }
        }
        out
    }

    /// The pure signature: base string over method, base URL (no
    /// query), and ALL parameters (query + form body + oauth params),
    /// signed HMAC-SHA1, base64. Returns (signature, oauth params used)
    /// so the wrapper can assemble the header without recomputing.
    #[allow(clippy::too_many_arguments)]
    pub fn signature(
        method: &str,
        base_url: &str,
        request_params: &[(String, String)],
        consumer_key: &str,
        consumer_secret: &str,
        token: &str,
        token_secret: &str,
        timestamp: i64,
        nonce: &str,
    ) -> (String, Vec<(String, String)>) {
        let oauth_params: Vec<(String, String)> = vec![
            ("oauth_consumer_key".into(), consumer_key.into()),
            ("oauth_nonce".into(), nonce.into()),
            ("oauth_signature_method".into(), "HMAC-SHA1".into()),
            ("oauth_timestamp".into(), timestamp.to_string()),
            ("oauth_token".into(), token.into()),
            ("oauth_version".into(), "1.0".into()),
        ];
        let mut all: Vec<(String, String)> = request_params
            .iter()
            .chain(oauth_params.iter())
            .map(|(k, v)| (pct(k), pct(v)))
            .collect();
        all.sort();
        let param_string =
            all.into_iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");
        let base_string =
            format!("{}&{}&{}", method.to_uppercase(), pct(base_url), pct(&param_string));
        let signing_key = format!("{}&{}", pct(consumer_secret), pct(token_secret));
        let mut mac = Hmac::<Sha1>::new_from_slice(signing_key.as_bytes())
            .expect("hmac accepts any key length");
        mac.update(base_string.as_bytes());
        let sig = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
        (sig, oauth_params)
    }

    /// Sign a request in place: sets the `Authorization: OAuth ...`
    /// header. Query parameters are always part of the signature; a
    /// form-encoded body's parameters are too (the OAuth 1.0a rule);
    /// other body kinds (JSON) are excluded by the spec.
    pub fn sign_request(
        req: &mut reqwest::Request,
        consumer_key: &str,
        consumer_secret: &str,
        token: &str,
        token_secret: &str,
        timestamp: i64,
        nonce: &str,
    ) -> Result<(), String> {
        let mut params: Vec<(String, String)> = req
            .url()
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let is_form = req
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/x-www-form-urlencoded"));
        if is_form {
            if let Some(bytes) = req.body().and_then(|b| b.as_bytes()) {
                for (k, v) in url::form_urlencoded::parse(bytes) {
                    params.push((k.into_owned(), v.into_owned()));
                }
            }
        }
        let mut base_url = req.url().clone();
        base_url.set_query(None);
        base_url.set_fragment(None);
        let (sig, oauth_params) = signature(
            req.method().as_str(),
            base_url.as_str(),
            &params,
            consumer_key,
            consumer_secret,
            token,
            token_secret,
            timestamp,
            nonce,
        );
        let mut header_params: Vec<(String, String)> = oauth_params;
        header_params.push(("oauth_signature".into(), sig));
        header_params.sort();
        let header = format!(
            "OAuth {}",
            header_params
                .into_iter()
                .map(|(k, v)| format!("{k}=\"{}\"", pct(&v)))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let mut value: reqwest::header::HeaderValue =
            header.parse().map_err(|_| "oauth1a header assembly produced illegal bytes")?;
        value.set_sensitive(true);
        req.headers_mut().insert(reqwest::header::AUTHORIZATION, value);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::spec::{AuthStep, SignKind, Template};
    use chrono::TimeZone;

    fn values(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    fn get(url: &str) -> reqwest::Request {
        reqwest::Request::new(reqwest::Method::GET, url.parse().unwrap())
    }

    fn t0() -> chrono::DateTime<chrono::Utc> {
        chrono::Utc.with_ymd_and_hms(2015, 8, 30, 12, 36, 0).unwrap()
    }

    #[tokio::test]
    async fn a_failed_declared_call_never_echoes_interpolated_values() {
        // A port held bound but never listened on refuses at once, and no
        // other test's server can take it meanwhile (one freed by dropping
        // a listener was, by a test running beside this one, which
        // answered); the send fails, and the error must name the call by
        // its TEMPLATE, never the resolved URL (the query interpolates a
        // secret here).
        let held = tokio::net::TcpSocket::new_v4().unwrap();
        held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let port = held.local_addr().unwrap().port();
        let call: crate::access::spec::ConnectCall = serde_json::from_value(serde_json::json!({
            "url": format!("http://127.0.0.1:{port}/exchange?client_secret={{client_secret}}"),
        }))
        .unwrap();
        let err = run_connect_call(&call, &values(&[("client_secret", "s3cr3t-value")]))
            .await
            .unwrap_err();
        assert!(matches!(err, ConnectCallError::Unreached(_)), "a provider not reached is not a refusal: {err:?}");
        let err = err.to_string();
        assert!(err.contains("{client_secret}"), "names the template: {err}");
        assert!(!err.contains("s3cr3t-value"), "echoed the secret: {err}");
        drop(held);
    }

    /// A provider that quotes the request back in its refusal does not
    /// hand the secret on: not as sent, not percent-encoded.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn a_refusal_that_quotes_the_request_back_hides_its_secrets() {
        let refusing = serve_raw(|head| {
            let asked = head.split(' ').nth(1).unwrap_or_default();
            let said = format!("bad request: {asked} with s3cr3t/value for app-id-1 in eu");
            format!("HTTP/1.1 400 Bad Request\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{said}", said.len())
        })
        .await;
        let call: crate::access::spec::ConnectCall = serde_json::from_value(serde_json::json!({
            "url": format!("http://{refusing}/exchange?secret={{client_secret}}"),
        }))
        .unwrap();
        let err = run_connect_call(&call, &values(&[("client_secret", "s3cr3t/value"), ("client_id", "app-id-1"), ("region", "eu")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(!err.contains("s3cr3t"), "{err}");
        assert!(err.contains("[hidden]") && err.contains("app-id-1") && err.contains("in eu"), "the rest still reads: {err}");
    }

    /// A declared call's refusal carries what fixes it: a credential
    /// refused (401/403, Slack's `invalid_auth`), a provider that could not
    /// answer now (429, 5xx, Slack's `ratelimited`), or the request itself.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn a_declared_calls_refusal_says_what_kind_it_is() {
        let cases = [
            (401, "{}", RefusalKind::Auth),
            (403, "{}", RefusalKind::Auth),
            (200, r#"{"ok":false,"error":"invalid_auth"}"#, RefusalKind::Auth),
            (200, r#"{"ok":false,"error":"not_authed"}"#, RefusalKind::Auth),
            (200, r#"{"ok":false,"error":"missing_scope"}"#, RefusalKind::Auth),
            (408, "{}", RefusalKind::Temporary),
            (429, "{}", RefusalKind::Temporary),
            (503, "{}", RefusalKind::Temporary),
            (200, r#"{"ok":false,"error":"ratelimited"}"#, RefusalKind::Temporary),
            (403, r#"{"error":{"code":403,"status":"PERMISSION_DENIED","errors":[{"reason":"rateLimitExceeded"}]}}"#, RefusalKind::Temporary),
            (400, "{}", RefusalKind::Other),
            (404, "{}", RefusalKind::Other),
            (200, r#"{"ok":false,"error":"channel_not_found"}"#, RefusalKind::Other),
        ];
        for (status, body, expected) in cases {
            let (base, _) = serve(move |_| (status, body.to_string())).await;
            // Slack's reader: a success flag at `ok`, its code at `error`.
            let call: crate::access::spec::ConnectCall =
                serde_json::from_value(serde_json::json!({ "url": base, "okPath": "ok", "errorPath": "error" })).unwrap();
            match run_connect_call(&call, &values(&[])).await {
                Err(ConnectCallError::Refused { kind, .. }) => assert_eq!(kind, expected, "{status} {body}"),
                other => panic!("{status} {body}: expected a refusal, got {other:?}"),
            }
        }
    }

    /// A success answer refuses only where the call's reader says: an
    /// undeclared `ok: false` or `error` is just data, and a refusal at a
    /// declared error path is classified by the code found there.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn a_declared_call_refuses_only_where_its_reader_says() {
        let (base, _) = serve(|_| (200, r#"{"ok":false,"error":{"code":"ok"},"url":"wss://x"}"#.to_string())).await;
        let plain: crate::access::spec::ConnectCall = serde_json::from_value(serde_json::json!({ "url": base })).unwrap();
        assert!(run_connect_call(&plain, &values(&[])).await.is_ok(), "nothing declared, nothing refused");

        let (base, _) = serve(|_| (200, r#"{"status":"failed","why":"ratelimited","error":"invalid_auth"}"#.to_string())).await;
        let declared: crate::access::spec::ConnectCall =
            serde_json::from_value(serde_json::json!({ "url": base, "errorPath": "why" })).unwrap();
        match run_connect_call(&declared, &values(&[])).await {
            Err(ConnectCallError::Refused { kind, why }) => {
                assert_eq!(kind, RefusalKind::Temporary, "classified by the code at `why`, not at `error`");
                assert!(why.ends_with("refused: ratelimited"), "{why}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    /// An error code says what fixes it, whichever answer carried it
    /// (Slack's `ok: false`, an OAuth token endpoint's `error`).
    #[test]
    fn an_error_code_says_what_fixes_it() {
        let ok = reqwest::StatusCode::OK;
        let slack = |code: &str| serde_json::json!({ "ok": false, "error": code });
        for code in ["invalid_auth", "token_revoked", "missing_scope", "not_allowed_token_type"] {
            assert_eq!(RefusalKind::of_answer(ok, &slack(code)), RefusalKind::Auth, "{code}");
        }
        for code in ["ratelimited", "service_unavailable", "temporarily_unavailable", "server_error"] {
            assert_eq!(RefusalKind::of_answer(ok, &slack(code)), RefusalKind::Temporary, "{code}");
        }
        for code in ["channel_not_found", "invalid_grant", "unknown error"] {
            assert_eq!(RefusalKind::of_answer(ok, &slack(code)), RefusalKind::Other, "{code}");
        }
        let oauth = |code: &str| serde_json::json!({ "error": code, "error_description": "no" });
        let bad_request = reqwest::StatusCode::BAD_REQUEST;
        assert_eq!(RefusalKind::of_answer(bad_request, &oauth("invalid_grant")), RefusalKind::Other);
        assert_eq!(RefusalKind::of_answer(bad_request, &oauth("temporarily_unavailable")), RefusalKind::Temporary);
        assert_eq!(RefusalKind::of_answer(bad_request, &oauth("invalid_auth")), RefusalKind::Auth, "a code a reconnect fixes, on any status");
    }

    /// A code in the body wins over the status it came with: Google
    /// answers a rate limit 403, which alone reads as a refused credential.
    #[test]
    fn a_code_saying_busy_wins_over_the_status() {
        let forbidden = reqwest::StatusCode::FORBIDDEN;
        let google = |status: &str, reason: &str| {
            serde_json::json!({ "error": { "code": 403, "message": "no", "status": status, "errors": [{ "reason": reason }] } })
        };
        for reason in ["rateLimitExceeded", "userRateLimitExceeded", "backendError"] {
            assert_eq!(RefusalKind::of_answer(forbidden, &google("PERMISSION_DENIED", reason)), RefusalKind::Temporary, "{reason}");
        }
        let exhausted = serde_json::json!({ "error": { "code": 429, "status": "RESOURCE_EXHAUSTED" } });
        assert_eq!(RefusalKind::of_answer(forbidden, &exhausted), RefusalKind::Temporary);
        assert_eq!(RefusalKind::of_answer(forbidden, &google("PERMISSION_DENIED", "insufficientPermissions")), RefusalKind::Auth);
        assert_eq!(
            RefusalKind::of_answer(forbidden, &google("PERMISSION_DENIED", "accessNotConfigured")),
            RefusalKind::Other,
            "an API not switched on is no credential's fault"
        );
        assert_eq!(RefusalKind::of_answer(forbidden, &google("PERMISSION_DENIED", "forbidden")), RefusalKind::Auth, "unknown codes leave it to the status");
        assert_eq!(RefusalKind::of_answer(forbidden, &serde_json::Value::Null), RefusalKind::Auth, "a plain 403");
        assert_eq!(RefusalKind::of_answer(forbidden, &serde_json::json!({ "error": "ratelimited" })), RefusalKind::Temporary);
    }

    #[test]
    fn header_query_basic_and_path_prefix_apply() {
        let steps = resolve_steps(
            &[
                AuthStep::Header {
                    name: "Authorization".into(),
                    value: Template::new("Bearer {token}"),
                },
                AuthStep::Query { name: "key".into(), value: Template::new("{token}") },
                AuthStep::PathPrefix { value: Template::new("/bot{token}") },
            ],
            &values(&[("token", "xoxb-1")]),
        )
        .unwrap();
        let mut req = get("https://api.telegram.org/sendMessage?chat_id=5");
        apply_steps(&mut req, &steps, t0(), "n").unwrap();
        assert_eq!(req.headers()["authorization"], "Bearer xoxb-1");
        assert_eq!(req.url().path(), "/botxoxb-1/sendMessage");
        assert!(req.url().query().unwrap().contains("key=xoxb-1"));
        assert!(req.headers()["authorization"].is_sensitive());

        let steps = resolve_steps(
            &[AuthStep::Basic {
                username: Template::new("{sid}"),
                password: Template::new("{secret}"),
            }],
            &values(&[("sid", "AC1"), ("secret", "s3")]),
        )
        .unwrap();
        let mut req = get("https://api.twilio.com/x");
        apply_steps(&mut req, &steps, t0(), "n").unwrap();
        // base64("AC1:s3")
        assert_eq!(req.headers()["authorization"], "Basic QUMxOnMz");
    }

    /// base_url re-aims the node's stand-in base at the stored one,
    /// keeping the node's path + query; a base carrying its own path
    /// prefixes it. Signing declared alongside covers the final URL.
    #[test]
    fn base_url_reaims_the_request() {
        let steps = resolve_steps(
            &[AuthStep::BaseUrl { value: Template::new("{endpoint}") }],
            &values(&[("endpoint", "https://minio.example:9000")]),
        )
        .unwrap();
        let mut req = get("https://service/bucket/key.txt?list-type=2");
        apply_steps(&mut req, &steps, t0(), "n").unwrap();
        assert_eq!(req.url().as_str(), "https://minio.example:9000/bucket/key.txt?list-type=2");

        let steps = resolve_steps(
            &[AuthStep::BaseUrl { value: Template::new("{instance}") }],
            &values(&[("instance", "https://acme.my.salesforce.com/services/data")]),
        )
        .unwrap();
        let mut req = get("https://service/v60.0/query");
        apply_steps(&mut req, &steps, t0(), "n").unwrap();
        assert_eq!(
            req.url().as_str(),
            "https://acme.my.salesforce.com/services/data/v60.0/query"
        );
    }

    /// A stored base carries the credential's destination, so a plain
    /// http base is refused for any publicly reachable host; a
    /// private-network host (loopback, RFC-1918: a local MinIO, an
    /// internal SeaweedFS) is where cleartext never crosses the
    /// public internet.
    #[test]
    fn a_base_url_must_be_https_unless_private() {
        let apply_base = |base: &str| {
            let steps = resolve_steps(
                &[AuthStep::BaseUrl { value: Template::new("{endpoint}") }],
                &values(&[("endpoint", base)]),
            )
            .unwrap();
            let mut req = get("https://service/bucket/key.txt");
            apply_steps(&mut req, &steps, t0(), "n").map(|_| req.url().to_string())
        };

        let err = apply_base("http://minio.example:9000").unwrap_err();
        assert!(err.contains("must be https") && err.contains("'http'"), "{err}");
        let err = apply_base("http://8.8.8.8:9000").unwrap_err();
        assert!(err.contains("must be https"), "{err}");

        assert_eq!(
            apply_base("http://127.0.0.1:9000").unwrap(),
            "http://127.0.0.1:9000/bucket/key.txt"
        );
        assert_eq!(
            apply_base("http://172.18.0.1:14115").unwrap(),
            "http://172.18.0.1:14115/bucket/key.txt"
        );
        assert_eq!(
            apply_base("http://192.168.1.20:9000").unwrap(),
            "http://192.168.1.20:9000/bucket/key.txt"
        );
        assert_eq!(
            apply_base("https://minio.example:9000").unwrap(),
            "https://minio.example:9000/bucket/key.txt"
        );
    }

    /// The built body frames each payload verbatim, and the minted
    /// boundary occurs ONLY as framing: parts + 1 bare `--<boundary>`
    /// markers, none contributed by content.
    #[test]
    fn multipart_boundary_is_absent_from_every_payload() {
        let payload = b"binary \xff\x00 --weft-looks-like-a-marker".to_vec();
        let (content_type, body) = Multipart::form_data()
            .text("purpose", "ocr")
            .file("file", "doc.pdf", "application/pdf", payload.clone())
            .build();
        let boundary = content_type
            .strip_prefix("multipart/form-data; boundary=")
            .expect("the content type carries the boundary");
        let marker = format!("--{boundary}");
        let hits = body
            .windows(marker.len())
            .filter(|w| *w == marker.as_bytes())
            .count();
        assert_eq!(hits, 3, "two part openers + the terminator, nothing from content");
        assert!(
            body.windows(payload.len()).any(|w| w == payload.as_slice()),
            "the file bytes ride verbatim"
        );
        // The collision scan itself, pinned deterministically: a
        // boundary occurring in a payload (or a header) is refused.
        let parts = [MultipartPart {
            headers: "Content-Type: text/plain".into(),
            payload: Payload::Bytes(b"data --clash data".to_vec()),
        }];
        assert!(boundary_collides(&parts, "clash"));
        assert!(!boundary_collides(&parts, "no-clash"));
    }

    /// A filename with quotes, backslashes, and CR/LF lands escaped in
    /// the Content-Disposition instead of breaking the header framing.
    #[test]
    fn multipart_filenames_escape_quotes_and_backslashes() {
        let (_, body) = Multipart::form_data()
            .file("file", "a\"b\\c\r\nd.pdf", "application/pdf", b"x".to_vec())
            .build();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains(r#"filename="a\"b\\c__d.pdf""#), "{text}");
    }

    /// form-data parts are name-addressed; related parts are typed and
    /// positional (no Content-Disposition at all).
    #[test]
    fn multipart_related_and_form_data_frame_their_shapes() {
        let (content_type, body) = Multipart::related()
            .part("application/json; charset=UTF-8", b"{\"name\":\"x\"}".to_vec())
            .part("application/pdf", b"bytes".to_vec())
            .build();
        assert!(content_type.starts_with("multipart/related; boundary="));
        let text = String::from_utf8_lossy(&body);
        assert!(!text.contains("Content-Disposition"), "{text}");
        assert!(text.contains("Content-Type: application/json; charset=UTF-8\r\n\r\n{\"name\":\"x\"}\r\n"), "{text}");
        assert!(text.ends_with("--\r\n"), "{text}");

        let (content_type, body) =
            Multipart::form_data().text("chat_id", "42").build();
        assert!(content_type.starts_with("multipart/form-data; boundary="));
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("Content-Disposition: form-data; name=\"chat_id\"\r\n\r\n42\r\n"), "{text}");
    }

    /// A one-route loopback HTTP server for the paging and status
    /// tests: every request's target (path and query) is recorded, and
    /// `answer` maps it to a status and a body.
    #[cfg(feature = "runtime")]
    async fn serve(
        answer: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = std::sync::Arc::new(answer);
        let log = seen.clone();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let head = String::from_utf8_lossy(&buf[..n]).to_string();
                let target = head.split(' ').nth(1).unwrap_or("").to_string();
                log.lock().unwrap().push(target.clone());
                let (status, body) = answer(&target);
                let reply = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        (base, seen)
    }

    /// A declared call's URL carries each interpolated value whole: a
    /// secret holding `&` or `=` arrives as ONE query value, never as
    /// extra parameters.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn a_declared_call_encodes_the_values_in_its_url() {
        let (base, seen) = serve(|_| (200, "{}".to_string())).await;
        let call: crate::access::spec::ConnectCall = serde_json::from_value(serde_json::json!({
            "url": format!("{base}/x/{{id}}?client_secret={{client_secret}}&grant_type=g"),
        }))
        .unwrap();
        run_connect_call(&call, &values(&[("client_secret", "a&b=c"), ("id", "1/2")])).await.unwrap();
        let target = seen.lock().unwrap()[0].clone();
        assert!(target.starts_with("/x/1%2F2?"), "{target}");
        assert_eq!(query_param(&target, "client_secret").as_deref(), Some("a&b=c"));
        assert_eq!(query_param(&target, "grant_type").as_deref(), Some("g"));
    }

    /// A query parameter of a recorded request target.
    #[cfg(feature = "runtime")]
    fn query_param(target: &str, name: &str) -> Option<String> {
        url::Url::parse(&format!("http://x{target}"))
            .unwrap()
            .query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    }

    /// The Google shape: the token sits top-level as `nextPageToken`,
    /// goes back as `pageToken`, the base URL's own query survives, and
    /// a page with no items array is an empty page.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn cursor_paged_follows_a_top_level_token_back_as_a_query_param() {
        let (base, seen) = serve(|target| {
            let body = match query_param(target, "pageToken").as_deref() {
                None => r#"{"files":[1,2],"nextPageToken":"p2"}"#,
                Some("p2") => r#"{"nextPageToken":"p3"}"#,
                Some(_) => r#"{"files":[3]}"#,
            };
            (200, body.to_string())
        })
        .await;
        let http = plain_client();
        let paging = CursorPaging {
            items: "/files",
            next: "/nextPageToken",
            param: Some("pageToken"),
            items_may_be_absent: true,
            past_cap_hint: "narrow the query",
        };
        let mut all = Vec::new();
        let none: Option<()> = cursor_paged(
            paging,
            "list files",
            |_| http.get(format!("{base}/list?pageSize=2")),
            Ok,
            |page| {
                all.extend(page.iter().cloned());
                Ok(None)
            },
        )
        .await
        .unwrap();
        assert!(none.is_none());
        assert_eq!(all, vec![serde_json::json!(1), serde_json::json!(2), serde_json::json!(3)]);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert!(seen.iter().all(|t| query_param(t, "pageSize").as_deref() == Some("2")), "{seen:?}");
        assert_eq!(query_param(&seen[2], "pageToken").as_deref(), Some("p3"));
    }

    /// The Slack shape: the cursor is nested, goes back as `cursor`, an
    /// empty cursor ends the listing, `visit` stops early, the ok flag
    /// is checked per page, and a missing items array fails loudly.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn cursor_paged_follows_a_nested_cursor_and_stops_early() {
        let (base, seen) = serve(|target| {
            let body = match query_param(target, "cursor").as_deref() {
                None => r#"{"ok":true,"channels":["a"],"response_metadata":{"next_cursor":"c2"}}"#,
                Some(_) => r#"{"ok":true,"channels":["b","c"],"response_metadata":{"next_cursor":"c3"}}"#,
            };
            (200, body.to_string())
        })
        .await;
        let http = plain_client();
        let paging = CursorPaging {
            items: "/channels",
            next: "/response_metadata/next_cursor",
            param: Some("cursor"),
            items_may_be_absent: false,
            past_cap_hint: "paste the channel id instead of its name",
        };
        let found = cursor_paged(
            paging,
            "list channels",
            |_| http.get(format!("{base}/conversations.list")),
            |a| require_ok_flag(a, "ok", "error", "list channels"),
            |page| Ok(page.iter().find(|c| *c == "c").cloned()),
        )
        .await
        .unwrap();
        assert_eq!(found, Some(serde_json::json!("c")));
        assert_eq!(seen.lock().unwrap().len(), 2, "stopped once found");

        let (base, _) = serve(|_| (200, r#"{"ok":true}"#.to_string())).await;
        let err = cursor_paged::<()>(paging, "list channels", |_| http.get(&base), Ok, |_| Ok(None))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("/channels"), "{err}");
    }

    /// A cursor that never ends fails loudly past the page cap.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn cursor_paged_fails_loudly_past_the_page_cap() {
        let (base, seen) = serve(|_| (200, r#"{"items":[],"next":"again"}"#.to_string())).await;
        let http = plain_client();
        let paging = CursorPaging {
            items: "/items",
            next: "/next",
            param: Some("c"),
            items_may_be_absent: false,
            past_cap_hint: "pick one folder",
        };
        let err = cursor_paged::<()>(paging, "list things", |_| http.get(&base), Ok, |_| Ok(None))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("more than 50 pages") && err.contains("list things"), "{err}");
        assert!(err.ends_with("; pick one folder"), "the caller's hint is the advice: {err}");
        assert_eq!(seen.lock().unwrap().len(), MAX_PAGES);
    }

    /// A service that takes its cursor elsewhere than a query parameter
    /// (a field of a POST body) names no `param`: the request closure is
    /// handed the cursor, `None` on the first page, and puts it where the
    /// service wants it; nothing is added to the query.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn cursor_paged_hands_the_cursor_to_the_request() {
        let (base, seen) = serve(|target| {
            let body = match target {
                "/query/first" => r#"{"results":[1],"next_cursor":"c2"}"#,
                _ => r#"{"results":[2],"next_cursor":null}"#,
            };
            (200, body.to_string())
        })
        .await;
        let http = plain_client();
        let paging = CursorPaging { items: "/results", next: "/next_cursor", param: None, items_may_be_absent: false, past_cap_hint: "narrow the filter" };
        let mut all = Vec::new();
        cursor_paged::<()>(
            paging,
            "query the database",
            |cursor| http.post(format!("{base}/query/{}", cursor.unwrap_or("first"))).json(&serde_json::json!({ "start_cursor": cursor })),
            Ok,
            |page| {
                all.extend(page.iter().cloned());
                Ok(None)
            },
        )
        .await
        .unwrap();
        assert_eq!(all, vec![serde_json::json!(1), serde_json::json!(2)]);
        assert_eq!(*seen.lock().unwrap(), ["/query/first", "/query/c2"], "the cursor went where the closure put it, and nowhere else");
    }

    /// `require_ok_flag` passes `ok: true`, and otherwise fails quoting
    /// the named detail field, or the answer itself when it has none.
    #[cfg(feature = "runtime")]
    #[test]
    fn require_ok_flag_names_the_refusal() {
        let ok = serde_json::json!({ "ok": true, "x": 1 });
        assert_eq!(require_ok_flag(ok.clone(), "ok", "error", "post").unwrap(), ok);
        let err = require_ok_flag(serde_json::json!({ "ok": false, "description": "chat not found" }), "ok", "description", "send")
            .unwrap_err()
            .to_string();
        assert!(err.contains("send") && err.contains("chat not found"), "{err}");
        let err = require_ok_flag(serde_json::json!({ "weird": 1 }), "ok", "error", "post").unwrap_err().to_string();
        assert!(err.contains("weird"), "{err}");
    }

    /// A non-success status is refused through `checked_send` with the
    /// provider's words, Telegram's `description` included.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn checked_send_quotes_the_failure_detail() {
        let (base, _) = serve(|_| (400, r#"{"ok":false,"description":"Bad Request: chat not found"}"#.to_string())).await;
        let http = plain_client();
        let err = json_call(http.get(&base), "send a message").await.unwrap_err().to_string();
        assert!(err.contains("400") && err.contains("send a message") && err.contains("chat not found"), "{err}");
        let (base, _) = serve(|_| (200, "plain".to_string())).await;
        let resp = checked_send(http.get(&base), "fetch").await.unwrap();
        assert_eq!(resp.text().await.unwrap(), "plain");
    }

    /// The provider's words come out of every common envelope: a
    /// `detail` object carrying a `message` (ElevenLabs), and FastAPI's
    /// validation list, each entry where it is and what is wrong there.
    /// Anything else stays the raw body.
    #[cfg(feature = "runtime")]
    #[test]
    fn error_detail_reads_detail_objects_and_validation_lists() {
        let elevenlabs = r#"{"detail":{"type":"payment_required","code":"paid_plan_required","message":"The Image & Video API requires a Pro plan or above."}}"#;
        assert_eq!(error_detail(elevenlabs), "The Image & Video API requires a Pro plan or above.");
        let fastapi = r#"{"detail":[{"loc":["body","veo-3.1-generate-001","resolution"],"msg":"Input should be '720p', '1080p' or '4K'","type":"literal_error"},{"loc":["body","veo-3.1-generate-001","seedx"],"msg":"Extra inputs are not permitted","type":"extra_forbidden"}]}"#;
        assert_eq!(
            error_detail(fastapi),
            "body.veo-3.1-generate-001.resolution: Input should be '720p', '1080p' or '4K'; \
             body.veo-3.1-generate-001.seedx: Extra inputs are not permitted"
        );
        let indexed = r#"{"detail":[{"loc":["body","images",0],"msg":"Unsupported image type"}]}"#;
        assert_eq!(error_detail(indexed), "body.images.0: Unsupported image type");
        assert_eq!(error_detail(r#"{"detail":"bad key"}"#), "bad key");
        let unknown = r#"{"detail":[{"what":"no msg here"}]}"#;
        assert_eq!(error_detail(unknown), unknown, "an entry with no msg leaves the raw body");
    }

    /// An S3-style XML error reads as its code and message, entities and
    /// all; a lookalike element (`<ErrorCode>`) is not taken for one, and
    /// an XML body that is no error stays the raw body.
    #[test]
    fn error_detail_reads_an_s3_xml_error() {
        let s3 = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>NoSuchKey</Code><Message>The key &quot;a&amp;b&quot; does not exist.</Message><Key>a&amp;b</Key></Error>"#;
        assert_eq!(error_detail(s3), r#"NoSuchKey: The key "a&b" does not exist."#);
        assert_eq!(error_detail("<Error><Code>AccessDenied</Code></Error>"), "AccessDenied");
        assert_eq!(error_detail(r#"<Error xmlns="x"><Message>slow down</Message></Error>"#), "slow down");
        let other = "<ErrorCode>7</ErrorCode>";
        assert_eq!(error_detail(other), other);
        assert_eq!(error_detail(r#"{"message":"json first"}"#), "json first");
    }

    /// Every path segment is encoded whole, so an id holding `/`, `?`,
    /// `#`, a space or a letter outside ASCII stays one segment of the
    /// address meant; query pairs are encoded the same way, an absent
    /// optional one leaves the URL as it was, and a base's trailing slash
    /// does not double.
    #[test]
    fn the_url_builder_encodes_every_segment_and_pair() {
        let url = url("https://api.example.com/v1/", &["pages", "a/b?c#d", "copy"]).unwrap();
        assert_eq!(url.as_str(), "https://api.example.com/v1/pages/a%2Fb%3Fc%23d/copy");
        let url = url.segment("é ü").unwrap().query("q", "name = 'x y'").query("pageSize", 50).query_opt("pageToken", None::<&str>);
        assert_eq!(
            url.as_str(),
            "https://api.example.com/v1/pages/a%2Fb%3Fc%23d/copy/%C3%A9%20%C3%BC?q=name%20%3D%20%27x%20y%27&pageSize=50"
        );
        let url = url.query_opt("pageToken", Some("t&1"));
        assert!(url.as_str().ends_with("&pageToken=t%261"), "{url}");
        assert_eq!(super::url("", &["media", "id 1"]).unwrap().as_str(), "/media/id%201", "a path for an endpoint");
        assert_eq!(String::from(super::url("http://svc", &[]).unwrap()), "http://svc");
    }

    /// A segment no encoding can keep in place (empty, `.`, `..`: an
    /// address reads `%2E%2E` as `..`) is refused as an input error.
    #[test]
    fn the_url_builder_refuses_a_segment_that_would_leave_its_place() {
        for bad in ["", ".", ".."] {
            let err = url("https://api.example.com/v1", &["pages", bad]).unwrap_err();
            assert!(matches!(err, crate::WeftError::Input(_)), "{bad:?}: {err}");
        }
        assert!(url("https://api.example.com/v1", &["pages", "..a"]).is_ok(), "only a whole `..` is a dot segment");
    }

    /// A key keeps its slashes as the address's own, empty parts
    /// included (a folder marker), and refuses a dot part or no key.
    #[test]
    fn a_key_path_keeps_its_parts_and_refuses_a_dot_part() {
        let base = || url("https://s3.example.com", &["bucket"]).unwrap();
        assert_eq!(base().key_path("photos/2024/a b.jpg").unwrap().as_str(), "https://s3.example.com/bucket/photos/2024/a%20b.jpg");
        assert_eq!(base().key_path("photos/").unwrap().as_str(), "https://s3.example.com/bucket/photos/");
        assert_eq!(base().key_path("a//b").unwrap().as_str(), "https://s3.example.com/bucket/a//b");
        for bad in ["", "a/../b", "./a", "a/."] {
            assert!(matches!(base().key_path(bad), Err(crate::WeftError::Input(_))), "{bad:?}");
        }
    }

    /// `required_str` hands back a present string field and fails loud
    /// (naming the call and the field) on absence or a non-string.
    #[cfg(feature = "runtime")]
    #[test]
    fn required_str_reads_or_names_the_missing_field() {
        let answer = serde_json::json!({ "id": "f1", "n": 7 });
        assert_eq!(required_str(&answer, "copy", "id").unwrap(), "f1");
        let err = required_str(&answer, "copy", "webViewLink").unwrap_err().to_string();
        assert!(err.contains("copy") && err.contains("webViewLink"), "{err}");
        assert!(required_str(&answer, "copy", "n").is_err());
    }

    #[test]
    fn resolve_steps_fails_loud_on_unknown_value() {
        let e = resolve_steps(
            &[AuthStep::Header { name: "A".into(), value: Template::new("{nope}") }],
            &values(&[("token", "t")]),
        )
        .unwrap_err();
        assert!(e.contains("'nope'"), "{e}");
    }

    /// A templated header name resolves from the stored values, and a
    /// resolved name that is no header name is refused before any
    /// request is built.
    #[test]
    fn resolve_steps_fills_a_templated_header_name() {
        let step = [AuthStep::Header { name: "{header}".into(), value: Template::new("{value}") }];
        let steps =
            resolve_steps(&step, &values(&[("header", "X-Api-Key"), ("value", "k")])).unwrap();
        assert!(steps == [AppliedStep::Header { name: "X-Api-Key".into(), value: "k".into() }]);
        let e = resolve_steps(&step, &values(&[("header", "X Api"), ("value", "k")])).unwrap_err();
        assert!(e.contains("'X Api'"), "{e}");
    }

    /// The official AWS documentation vector (GET iam ListUsers,
    /// 2015-08-30, us-east-1): pins the canonicalization, the key
    /// derivation, and the final signature exactly.
    #[test]
    fn sigv4_matches_the_aws_documentation_vector() {
        let url: url::Url =
            "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08".parse().unwrap();
        let headers = vec![
            (
                "content-type".to_string(),
                "application/x-www-form-urlencoded; charset=utf-8".to_string(),
            ),
            ("host".to_string(), "iam.amazonaws.com".to_string()),
            ("x-amz-date".to_string(), "20150830T123600Z".to_string()),
        ];
        let (sig, scope, signed) = sigv4::signature(
            "GET",
            &url,
            &headers,
            &sha256_hex(b""),
            "iam",
            "us-east-1",
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            t0(),
        );
        assert_eq!(scope, "20150830/us-east-1/iam/aws4_request");
        assert_eq!(signed, "content-type;host;x-amz-date");
        assert_eq!(sig, "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7");
    }

    /// A key with a space and a `+` signs over the path EXACTLY as it
    /// goes on the wire (`/bkt/a%20b%2Bc.txt`, encoded once). The hex
    /// is a pinned regression vector: re-encoding the already-encoded
    /// path in the canonical request (`%20` -> `%2520`) flips it, and
    /// that double-encode is precisely the bug that made every
    /// non-trivial S3 key answer 403 SignatureDoesNotMatch.
    #[test]
    fn sigv4_signs_the_wire_path_once_for_encoded_keys() {
        let url: url::Url = "https://bkt.s3.amazonaws.com/bkt/a%20b%2Bc.txt".parse().unwrap();
        assert_eq!(url.path(), "/bkt/a%20b%2Bc.txt", "the wire path keeps the single encode");
        let headers = vec![
            ("host".to_string(), "bkt.s3.amazonaws.com".to_string()),
            ("x-amz-date".to_string(), "20150830T123600Z".to_string()),
        ];
        let (sig, ..) = sigv4::signature(
            "GET",
            &url,
            &headers,
            &sha256_hex(b""),
            "s3",
            "us-east-1",
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            t0(),
        );
        assert_eq!(sig, "f77ded97ed653b5aa527347295b0c735877e7e040996f070cbe677f8816efd22");
    }

    #[test]
    fn sigv4_request_wrapper_stamps_the_three_headers() {
        let steps = resolve_steps(
            &[AuthStep::Sign {
                with: SignKind::SigV4 {
                    service: "s3".into(),
                    region: Template::new("{region}"),
                    access_key_id: Template::new("{accessKeyId}"),
                    secret_access_key: Template::new("{secretAccessKey}"),
                },
            }],
            &values(&[
                ("region", "us-east-1"),
                ("accessKeyId", "AKIDEXAMPLE"),
                ("secretAccessKey", "shh"),
            ]),
        )
        .unwrap();
        let mut req = get("https://bucket.s3.amazonaws.com/key.txt");
        apply_steps(&mut req, &steps, t0(), "n").unwrap();
        assert_eq!(req.headers()["x-amz-date"], "20150830T123600Z");
        assert_eq!(req.headers()["x-amz-content-sha256"], sha256_hex(b"").as_str());
        let auth = req.headers()["authorization"].to_str().unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/s3/aws4_request"), "{auth}");
        assert!(auth.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date"), "{auth}");
        assert!(req.headers()["authorization"].is_sensitive());
    }

    /// The X/Twitter API documentation vector ("creating a signature"):
    /// pins parameter collection (query + form body + oauth params),
    /// the base string, and the HMAC-SHA1 signature.
    #[test]
    fn oauth1a_matches_the_twitter_documentation_vector() {
        let params = vec![
            ("include_entities".to_string(), "true".to_string()),
            (
                "status".to_string(),
                "Hello Ladies + Gentlemen, a signed OAuth request!".to_string(),
            ),
        ];
        let (sig, _) = oauth1a::signature(
            "POST",
            "https://api.twitter.com/1.1/statuses/update.json",
            &params,
            "xvz1evFS4wEEPTGEFPHBog",
            "kAcSOqF21Fu85e7zjz7ZN2U4ZRhfV3WpwPAoE3Z7kBw",
            "370773112-GmHxMAgYyLbNEtIKZeRNFsMKPR9EyMZeS9weJAEb",
            "LswwdoUaIvS8ltyTt5jkRh4J50vUPVVHtR2YPi5kE",
            1318622958,
            "kYjzVBB8Y0ZFabxSWbWovY3uYSQ2pTgmZeNu2VS4cg",
        );
        assert_eq!(sig, "hCtSmYh+iHYCEqBWrE7C7hYmtUk=");
    }

    #[test]
    fn oauth1a_request_wrapper_signs_query_and_form_body() {
        let steps = resolve_steps(
            &[AuthStep::Sign {
                with: SignKind::OAuth1a {
                    consumer_key: Template::new("{ck}"),
                    consumer_secret: Template::new("{cs}"),
                    token: Template::new("{t}"),
                    token_secret: Template::new("{ts}"),
                },
            }],
            &values(&[("ck", "k"), ("cs", "s"), ("t", "tk"), ("ts", "tss")]),
        )
        .unwrap();
        let mut req = get("https://api.twitter.com/2/tweets?max_results=5");
        apply_steps(&mut req, &steps, t0(), "fixed-nonce").unwrap();
        let auth = req.headers()["authorization"].to_str().unwrap();
        assert!(auth.starts_with("OAuth "), "{auth}");
        assert!(auth.contains("oauth_consumer_key=\"k\""), "{auth}");
        assert!(auth.contains("oauth_nonce=\"fixed-nonce\""), "{auth}");
        assert!(auth.contains("oauth_signature=\""), "{auth}");
    }

    /// Signing runs LAST even when declared first, so the signature
    /// covers a path-prefix rewrite.
    #[test]
    fn signing_covers_prior_transforms() {
        let vals = values(&[
            ("region", "r"),
            ("accessKeyId", "id"),
            ("secretAccessKey", "sec"),
            ("token", "tok"),
        ]);
        let steps = resolve_steps(
            &[
                AuthStep::Sign {
                    with: SignKind::SigV4 {
                        service: "s3".into(),
                        region: Template::new("{region}"),
                        access_key_id: Template::new("{accessKeyId}"),
                        secret_access_key: Template::new("{secretAccessKey}"),
                    },
                },
                AuthStep::PathPrefix { value: Template::new("/p{token}") },
            ],
            &vals,
        )
        .unwrap();
        let mut req = get("https://h.example/obj");
        apply_steps(&mut req, &steps, t0(), "n").unwrap();
        assert_eq!(req.url().path(), "/ptok/obj");
        // Recompute what the signature over the REWRITTEN path would be;
        // the request must carry exactly that (i.e. the prefix was
        // applied before signing).
        let headers = vec![
            ("host".to_string(), "h.example".to_string()),
            ("x-amz-content-sha256".to_string(), sha256_hex(b"")),
            ("x-amz-date".to_string(), "20150830T123600Z".to_string()),
        ];
        let (expected, ..) = sigv4::signature(
            "GET",
            req.url(),
            &headers,
            &sha256_hex(b""),
            "s3",
            "r",
            "sec",
            t0(),
        );
        let auth = req.headers()["authorization"].to_str().unwrap();
        assert!(auth.ends_with(&format!("Signature={expected}")), "{auth}");
    }

    fn typed(base: &str) -> Vec<AppliedStep> {
        vec![
            AppliedStep::BaseUrl { value: base.to_string() },
            AppliedStep::Header { name: "x-api-key".into(), value: "s3cret".into() },
        ]
    }

    /// An address typed in a connection opens for that connection's own
    /// list, and only when whoever runs the program typed it: a
    /// visitor's opens nothing, and neither reaches the list under it.
    #[test]
    fn a_typed_address_opens_for_its_own_connection_and_never_for_a_visitors() {
        let on = std::sync::Arc::new(crate::outside::PrivateHosts::default());
        let there = url::Url::parse("http://192.168.1.20:9000/v1/models").unwrap();
        let steps = typed("http://192.168.1.20:9000/v1");
        let own = connection_hosts(&on, &steps, TypedBy::WhoRunsTheProgram);
        assert!(own.check_url(&there).is_ok());
        assert!(own.check_url(&url::Url::parse("http://192.168.1.20:22/").unwrap()).is_err(), "its port only");
        assert!(on.check_url(&there).is_err(), "the list under it opens nothing");
        let other = connection_hosts(&on, &typed("http://10.0.0.5:8080"), TypedBy::WhoRunsTheProgram);
        assert!(other.check_url(&there).is_err(), "another connection does not reach it");
        let visitors = connection_hosts(&on, &steps, TypedBy::AVisitor);
        assert!(std::sync::Arc::ptr_eq(&visitors, &on), "a visitor's address opens nothing");
        assert!(visitors.check_url(&there).is_err());

        use crate::access::CredentialOwner;
        assert_eq!(TypedBy::of(&CredentialOwner::Platform), TypedBy::WhoRunsTheProgram);
        assert_eq!(TypedBy::of(&CredentialOwner::Author), TypedBy::WhoRunsTheProgram);
        assert_eq!(TypedBy::of(&CredentialOwner::own(Some("i1".parse().unwrap()))), TypedBy::AVisitor);
    }

    /// An address filled in somewhere else than the connection opens only
    /// when the connection holds its port too; one built from the
    /// connection's own fields opens on the host alone.
    #[test]
    fn a_host_alone_opens_no_port_somebody_else_chose() {
        let on = std::sync::Arc::new(crate::outside::PrivateHosts::default());
        let url = "ws://192.168.1.20:9000/live";
        let opens = |hosts: &std::sync::Arc<crate::outside::PrivateHosts>| {
            hosts.check_url(&url::Url::parse(&url.replace("ws", "http")).unwrap()).is_ok()
        };
        let through = |held: &[(&str, &str)], typed_by| opens(&dialed_url_hosts(&on, &values(held), typed_by, url));
        let author = TypedBy::WhoRunsTheProgram;
        assert!(!through(&[("host", "192.168.1.20")], author), "the port is not the connection's");
        assert!(!through(&[("host", "192.168.1.20"), ("port", "22")], author));
        for held in [
            &[("host", "192.168.1.20"), ("port", "9000")][..],
            &[("server", "192.168.1.20:9000")],
            &[("endpoint", "http://192.168.1.20:9000/v1")],
        ] {
            assert!(through(held, author), "{held:?}");
            assert!(!through(held, TypedBy::AVisitor), "{held:?}");
        }
        assert!(opens(&dialed_hosts(&on, &values(&[("host", "192.168.1.20")]), author, "192.168.1.20", 9000)));
    }

    /// The address a recipe writes opens when the connection storing that
    /// recipe is the author's. A visitor's opens nothing, and neither does
    /// a recipe a node put in the signal's settings.
    #[test]
    fn a_recipe_opens_its_address_only_from_the_authors_connection() {
        let on = std::sync::Arc::new(crate::outside::PrivateHosts::default());
        let mint = |url: &str| -> crate::access::spec::ConnectCall { serde_json::from_value(serde_json::json!({ "url": url })).unwrap() };
        let there = url::Url::parse("http://192.168.1.20:9000/mint").unwrap();
        let opens = |url: &str, held: &[(&str, &str)], typed_by, recipe| {
            connect_call_hosts(&on, &mint(url), &values(held), typed_by, recipe).check_url(&there).is_ok()
        };
        use {RecipeFrom::*, TypedBy::*};
        let (written, built, host) = ("http://192.168.1.20:9000/mint", "http://{host}:9000/mint", &[("host", "192.168.1.20")][..]);
        for (url, held) in [(written, &[][..]), (built, host)] {
            assert!(opens(url, held, WhoRunsTheProgram, TheConnection), "{url}");
            assert!(!opens(url, held, AVisitor, TheConnection), "{url}");
            assert!(!opens(url, held, WhoRunsTheProgram, TheSignal), "{url}");
            assert!(!opens(url, held, AVisitor, TheSignal), "{url}");
        }
        assert!(opens("http://{host}:{port}/mint", &[("host", "192.168.1.20"), ("port", "9000")], WhoRunsTheProgram, TheSignal));
    }

    /// A hop to another origin loses what the sign-in added and the
    /// headers no tool carries elsewhere; https going down to http on
    /// the same host is another origin too. A hop within the origin
    /// keeps them.
    #[test]
    fn a_redirect_to_another_origin_loses_what_the_sign_in_added() {
        let added = [reqwest::header::HeaderName::from_static("x-api-key")];
        let sent = || {
            let mut req = reqwest::Request::new(reqwest::Method::POST, "https://api.example.com/v1/jobs".parse().unwrap());
            for (name, value) in [("x-api-key", "s3cret"), ("authorization", "Bearer t"), ("cookie", "c=1"), ("accept", "text/csv")] {
                req.headers_mut().insert(name, value.parse().unwrap());
            }
            *req.body_mut() = Some("{}".into());
            req
        };
        let names = |req: &reqwest::Request| {
            let mut names: Vec<String> = req.headers().keys().map(|name| name.to_string()).collect();
            names.sort();
            names
        };
        let within = redirected(sent(), 307, "https://api.example.com/v2/jobs".parse().unwrap(), &added);
        assert_eq!(names(&within), ["accept", "authorization", "cookie", "x-api-key"]);
        assert_eq!(within.method(), reqwest::Method::POST);
        assert!(within.body().is_some(), "a 307 sends the body again");
        for elsewhere in ["https://files.example.net/x", "http://api.example.com/v1/jobs", "https://api.example.com:8443/v1/jobs"] {
            let hop = redirected(sent(), 307, elsewhere.parse().unwrap(), &added);
            assert_eq!(names(&hop), ["accept"], "{elsewhere}");
            assert_eq!(hop.url().as_str(), elsewhere);
        }
        // A 303 is followed with a GET and no body.
        let mut posted = sent();
        posted.headers_mut().insert("content-type", "application/json".parse().unwrap());
        let got = redirected(posted, 303, "https://api.example.com/done".parse().unwrap(), &added);
        assert_eq!(got.method(), reqwest::Method::GET);
        assert!(got.body().is_none());
        assert!(!got.headers().contains_key("content-type"));
    }

    /// A loopback server answering each request with what `answer`
    /// makes of its head: a whole HTTP answer, written as it is.
    #[cfg(feature = "runtime")]
    async fn serve_raw(answer: impl Fn(&str) -> String + Send + Sync + 'static) -> std::net::SocketAddr {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let reply = answer(&String::from_utf8_lossy(&buf[..n]));
                sock.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        addr
    }

    #[cfg(feature = "runtime")]
    fn ok(body: &str) -> String {
        format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len())
    }

    #[cfg(feature = "runtime")]
    fn hop(to: &str) -> String {
        format!("HTTP/1.1 302 Found\r\nlocation: {to}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
    }

    /// The connection's client, end to end on a list that guards: the
    /// typed address is reached by its owner's connection and by no
    /// visitor's, a redirect from it to another private address is
    /// refused, and a redirect to another origin arrives without the
    /// connection's key.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn a_connections_client_reaches_its_typed_address_and_follows_no_hop_inside() {
        let heads: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let log = heads.clone();
        let inside = serve_raw(move |head| {
            log.lock().unwrap().push(head.to_string());
            ok("inside")
        })
        .await;
        let front = serve_raw(move |head| match head.split(' ').nth(1) {
            Some("/hop") => hop(&format!("http://{inside}/secret")),
            _ => ok("front"),
        })
        .await;
        let on = std::sync::Arc::new(crate::outside::PrivateHosts::default());
        let steps = || typed(&format!("http://{front}"));

        let visitors = connection_client_with(&on, Vec::new(), steps(), TypedBy::AVisitor);
        let err = visitors.get("https://service.example/x").send().await.unwrap_err();
        let refused = refusal_in(&err).unwrap_or_else(|| panic!("a refusal, not {err:?}"));
        assert_eq!(refused.entry.as_ref().unwrap().to_string(), front.to_string());

        let own = connection_client_with(&on, Vec::new(), steps(), TypedBy::WhoRunsTheProgram);
        let body = own.get("https://service.example/x").send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "front");
        // Where the typed address sends the call next is not opened by it.
        let err = own.get("https://service.example/hop").send().await.unwrap_err();
        let refused = refusal_in(&err).unwrap_or_else(|| panic!("a refusal, not {err:?}"));
        assert_eq!(refused.entry.as_ref().unwrap().to_string(), inside.to_string());
        // The connection's meter asks on the same reach, so a figure read
        // from the typed store is read, and no visitor's is.
        let asks = |typed_by| {
            let reach = crate::outside::Reach::of(&connection_hosts(&on, &steps(), typed_by));
            follow_up_client(&reach, steps(), std::time::Duration::from_secs(5)).get("https://service.example/usage").send()
        };
        assert_eq!(asks(TypedBy::WhoRunsTheProgram).await.unwrap().text().await.unwrap(), "front");
        let err = asks(TypedBy::AVisitor).await.unwrap_err();
        assert!(refusal_in(&err).is_some(), "{err:?}");
        assert!(heads.lock().unwrap().is_empty(), "nothing reached the address behind the hop");
        // A plain client on the same list reaches neither.
        let err = client_on(&on, Vec::new()).get(format!("http://{front}/x")).send().await.unwrap_err();
        assert!(refusal_in(&err).is_some(), "{err:?}");

        // With the address behind the hop opened by the program, the hop
        // is followed, and the connection's key stays behind: it is
        // another origin.
        on.allow(&inside.to_string()).unwrap();
        let body = own.get("https://service.example/hop").send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "inside");
        let head = heads.lock().unwrap()[0].to_ascii_lowercase();
        assert!(head.starts_with("get /secret"), "{head}");
        assert!(!head.contains("x-api-key") && !head.contains("s3cret"), "{head}");
    }

    /// A name that leads inside, and a redirect that does, print as the
    /// refusal itself, line to add included: a node prints the error with
    /// `{e}`, and reqwest's own text says only that sending failed.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn a_refusal_is_the_whole_error_whatever_refused() {
        crate::net::install_crypto_provider();
        struct Inside;
        impl reqwest::dns::Resolve for Inside {
            fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
                let refused = crate::outside::PrivateHosts::default()
                    .admit_resolved(name.as_str(), vec!["10.0.0.1:0".parse().unwrap()])
                    .unwrap_err();
                Box::pin(async move { Err(Box::new(refused) as Box<dyn std::error::Error + Send + Sync>) })
            }
        }
        let named = reqwest::Client::builder().dns_resolver(std::sync::Arc::new(Inside)).build().unwrap();
        let err = named.get("http://models.example/v1").send().await.unwrap_err();
        assert!(!err.to_string().contains("private_hosts"), "reqwest says nothing of it: {err}");
        let asked = crate::outside::HostEntry::of_url(&"http://models.example/v1".parse().unwrap());
        let said = said_as_refusal(err.into(), asked).to_string();
        assert!(said.contains("the name leads to an address on a private network (10.0.0.1)"), "{said}");
        assert!(said.contains("private_hosts = [\"models.example:80\"]"), "{said}");

        let inside = serve_raw(|_| ok("inside")).await;
        let front = serve_raw(move |_| hop(&format!("http://{inside}/"))).await;
        let on = std::sync::Arc::new(crate::outside::PrivateHosts::of([front.to_string().as_str()]).unwrap());
        let said = client_on(&on, Vec::new()).get(format!("http://{front}/")).send().await.unwrap_err().to_string();
        assert!(said.contains(&format!("private_hosts = [\"{inside}\"]")), "{said}");
    }

    /// An upload that streams cannot be sent twice, and a 301, 302 or 303
    /// after it asks for no such thing: it is followed with a GET and no
    /// body. A 307 asks for the body again, so it is handed back.
    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn a_streamed_upload_follows_a_redirect_that_drops_its_body() {
        let front = serve_raw(|head| match head.split(' ').nth(1) {
            Some("/done") => ok(head.split(' ').next().unwrap()),
            Some(status) => format!(
                "HTTP/1.1 {} Moved\r\nlocation: /done\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                status.trim_start_matches('/')
            ),
            None => unreachable!("a request names a path"),
        })
        .await;
        let on = std::sync::Arc::new(crate::outside::PrivateHosts::default());
        let client = connection_client_with(&on, Vec::new(), typed(&format!("http://{front}")), TypedBy::WhoRunsTheProgram);
        let upload = |status: u16| {
            let body = reqwest::Body::wrap_stream(futures::stream::iter([Ok::<_, std::io::Error>("part")]));
            client.post(format!("https://service.example/{status}")).body(body).send()
        };
        for status in [301, 302, 303] {
            let answer = upload(status).await.unwrap();
            assert_eq!((answer.status().as_u16(), answer.text().await.unwrap().as_str()), (200, "GET"), "after a {status}");
        }
        assert_eq!(upload(307).await.unwrap().status().as_u16(), 307);
    }
}
