//! Provider-side event subscriptions: the rows behind
//! `routeBy: subscription` services, and the declared subscribe /
//! renew / unsubscribe calls that keep them alive.
//!
//! One subscription serves one registered signal. Weft mints the id
//! and the token, tells the provider both plus the receiver address
//! through the service's declared subscribe call, and records what
//! the provider answered. Renewal is a FRESH subscription (new id,
//! new token) started before the old one dies, with the old one
//! stopped only after the new one lives: an overlap window where the
//! provider may deliver on both is normal and both route correctly.
//!
//! The outbound calls run here (the store side) like every other
//! declared call against a tenant-influenced URL (test calls, token
//! exchanges).

use std::collections::BTreeMap;

use serde_json::Value;
use weft_task_store::db::{Client as _, JsonText, Pool};

use weft_core::access::client::{run_connect_call as core_run_connect_call, ConnectCallError, RefusalKind};
use weft_core::access::events::{
    SubscriptionCalls, EXPIRES_AT, MINTED_ID, MINTED_TOKEN, MINTED_VALUE_NAMES, RECEIVER_URL,
};
use weft_core::access::spec::{AnswerReader, ConnectCall};
use weft_core::outside::services::{on_behalf_of, Outside};

use crate::flows::{apply_captures, AnswerOf};
use crate::resolve::resolve_event_source;
use crate::AccessError;

/// One stored subscription, as the receiver and the renewal loop
/// read it.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Subscription {
    /// The id weft minted and the provider echoes on every push.
    pub id: String,
    pub tenant_id: String,
    pub service: String,
    /// The event topic this subscription is on.
    pub topic: String,
    pub access_id: uuid::Uuid,
    /// The registered signal this subscription feeds.
    pub signal_token: String,
    /// The instance whose signal it is (the connection is its own); `None`
    /// for a shared signal.
    pub for_instance: Option<weft_core::instance::InstanceScope>,
    /// The secret weft minted; what a token-echo verification
    /// compares against.
    pub token: String,
    /// What the provider's subscribe answer captured.
    pub captures: BTreeMap<String, String>,
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// What `ensure_subscription` needs: which signal, through which
/// connection, plus the node-supplied values the service's subscribe
/// call interpolates (the file to watch, the mailbox's label filter).
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct EnsureSubscription {
    pub tenant: String,
    /// The instance whose signal this serves (its trigger reading
    /// through their own connection); `None`: a shared signal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub for_instance: Option<weft_core::instance::InstanceScope>,
    pub service: String,
    /// Which of the service's event topics to subscribe on.
    pub topic: String,
    pub access_id: uuid::Uuid,
    pub signal_token: String,
    /// Values the subscribe call's templates name beyond the
    /// connection's stored values and the minted ones (from the
    /// subscription's `params`).
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

/// The answer: when the provider will stop sending (`None` = never),
/// so the serving loop knows when to come back.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct EnsuredSubscription {
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// What subscribing `req` takes, out of the connection's `source`: the
/// calls it makes and the values their templates read (the trigger's
/// params under the connection's own values, which params may not
/// replace), or `None` when the provider pushes without being asked (an
/// app-level events URL). A topic the service does not declare, one with
/// no webhook transport, or params naming a stored value, are refused.
/// Pure, so a check and a subscribe decide it the same way.
fn subscribe_plan<'a>(
    source: &'a weft_core::access::events::ResolvedEventSource,
    req: &EnsureSubscription,
) -> anyhow::Result<Option<(&'a weft_core::access::events::SubscriptionCalls, BTreeMap<String, String>)>> {
    let Some(topic) = source.events.get(&req.topic) else {
        return Err(AccessError::Invalid(format!("'{}' declares no event topic named '{}'", req.service, req.topic)).into());
    };
    let Some(webhook) = &topic.webhook else {
        return Err(AccessError::Invalid(format!(
            "'{}.{}' declares no webhook transport, so there is nothing to subscribe",
            req.service, req.topic
        ))
        .into());
    };
    let Some(calls) = &webhook.subscribe else { return Ok(None) };
    Ok(Some((calls, call_values(&source.values, &source.recipe_values, &req.params)?)))
}

/// Whether [`ensure_subscription`] could subscribe `req` on this install,
/// decided without subscribing or writing anything: what it takes is what
/// the connection's service declares ([`subscribe_plan`]), and, when the
/// provider must be told where to send, this weft has an address the
/// internet can reach (`receiver_url`). What only the provider can say (a
/// refusal of the subscribe itself) is not known until it is asked.
pub async fn check_subscription<F, Fut>(
    pool: &Pool,
    install: weft_core::install::InstallKind,
    req: &EnsureSubscription,
    receiver_url: F,
) -> anyhow::Result<()>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Option<String>>>,
{
    let source = resolve_event_source(pool, install, &req.tenant, crate::GrantUser::of(req.for_instance.as_ref()), req.access_id, &req.service, &[]).await?;
    if subscribe_plan(&source, req)?.is_some() && receiver_url().await?.is_none() {
        return Err(AccessError::Invalid(no_public_url_error(&req.service)).into());
    }
    Ok(())
}

/// Make sure a live provider subscription serves this signal:
/// subscribe when none exists, renew (fresh id + token, then stop the
/// old channel) when the recorded one is inside its renewal margin,
/// and answer the current expiry either way. A service whose recipe
/// declares no subscribe call needs nothing and answers `None`.
///
/// Idempotent per (signal, healthy subscription): the serving loop
/// calls it at spawn and again at each renewal wake without tracking
/// which case it is in.
///
/// `receiver_url` reads the public address the provider should post to,
/// from the caller's deployment configuration, and is called only right
/// before a subscribe call. `None` = this weft has no address the
/// internet can reach; a topic that must TELL the provider where to
/// send then refuses with the teaching error.
pub async fn ensure_subscription<F, Fut>(
    pool: &Pool,
    locks: &Pool,
    install: weft_core::install::InstallKind,
    req: &EnsureSubscription,
    receiver_url: F,
) -> anyhow::Result<EnsuredSubscription>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Option<String>>>,
{
    let source = resolve_event_source(pool, install, &req.tenant, crate::GrantUser::of(req.for_instance.as_ref()), req.access_id, &req.service, &[]).await?;
    let outside = on_behalf_of(source.connected_by.as_ref());
    let Some((calls, planned)) = subscribe_plan(&source, req)? else {
        // The provider pushes without being asked (an app-level
        // events URL); nothing to keep alive.
        return Ok(EnsuredSubscription { expires_at: None });
    };

    // One change to this signal's subscriptions at a time, held to the
    // end: two copies woken for one renewal would otherwise both read the
    // same rows, both subscribe, and leave two live channels firing every
    // event twice; and a drop running meanwhile could take the channel
    // this one just decided to keep.
    with_signal_locked(locks, &req.tenant, &req.signal_token, || async {
        // Every row already serving this signal, newest first. The newest
        // decides whether anything needs doing; the REST are strays a
        // crash between insert and cleanup left behind, and the renewal
        // below stops all of them, not just the one it replaces.
        let existing = list_for_signal(pool, &req.tenant, &req.signal_token).await?;
        if let Some(sub) = existing.first() {
            if !needs_renewal(sub.expires_at, calls.renew_margin_secs, chrono::Utc::now()) {
                return Ok(EnsuredSubscription { expires_at: sub.expires_at });
            }
        }

        // Subscribe fresh: a new id + token every time, because a renewal
        // is a NEW provider-side channel (the surveyed providers have no
        // extend verb), and reusing the token would make the old channel
        // and the new one indistinguishable.
        let Some(receiver_url) = receiver_url().await? else {
            return Err(AccessError::Invalid(no_public_url_error(&req.service)).into());
        };
        let minted_id = uuid::Uuid::new_v4().to_string();
        let minted_token = mint_token();
        let mut values = planned.clone();
        values.insert(MINTED_ID.to_string(), minted_id.clone());
        values.insert(MINTED_TOKEN.to_string(), minted_token.clone());
        values.insert(RECEIVER_URL.to_string(), receiver_url);

        let resp = run_connect_call(outside, &req.service, &calls.subscribe, &values).await?;
        apply_captures(&calls.subscribe.captures, &resp, &mut values, AnswerOf::First)?;
        let expires_at = match calls.renew_margin_secs {
            None => None,
            Some(_) => Some(parse_expiry(values.get(EXPIRES_AT).map(String::as_str).ok_or_else(
                || {
                    AccessError::Invalid(format!(
                        "the '{}' subscribe answered without the expiry its recipe captures",
                        req.service
                    ))
                },
            )?)?),
        };

        // Record the new channel FIRST, so a crash between here and the
        // old channel's stop leaves both routable (the overlap window)
        // rather than a live provider channel no row knows about.
        let captures: BTreeMap<String, String> = calls
            .subscribe
            .captures
            .iter()
            .filter_map(|c| values.get(&c.name).map(|v| (c.name.clone(), v.clone())))
            .collect();
        pool.execute(
            "INSERT INTO signal_subscription
               (id, tenant_id, service, topic, access_id, signal_token, token_sealed,
                captures_json, expires_at, project_id, instance_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            &[
                &minted_id,
                &req.tenant,
                &req.service,
                &req.topic,
                &req.access_id,
                &req.signal_token,
                &crate::seal_str(&minted_token),
                &JsonText(&captures),
                &expires_at,
                &req.for_instance.as_ref().map(|m| m.project_id),
                &req.for_instance.as_ref().map(|m| m.instance.as_str()),
            ],
        )
        .await?;

        // Now stop EVERY channel this one replaces: the newest, and any
        // stray an earlier crash between insert and cleanup left behind.
        // Best-effort by design: the old channels expire on their own
        // shortly (that is why we are renewing), so a provider refusal
        // here must not fail a renewal that already succeeded.
        for old in existing {
            if let Err(e) = stop_subscription(pool, &source, calls, &old, &req.params).await {
                tracing::warn!(
                    target: "weft_access_store::subscriptions",
                    service = %req.service, old_id = %old.id, error = %format!("{e:#}"),
                    "stopping the replaced subscription failed; it will lapse on its own expiry"
                );
                // The row still dies: the provider channel outlives it
                // briefly, and a push on it simply finds no row (dropped,
                // logged), which is the overlap window's normal shape.
                delete_row(pool, &old.id).await?;
            }
        }

        Ok(EnsuredSubscription { expires_at })
    })
    .await
}

/// Run `body` while no other change to `signal_token`'s subscriptions
/// runs, install-wide. The lock is held on `locks`, a pool of its own:
/// its connection does no work for as long as the change waits on the
/// provider, and taken from the pool the change writes through, enough
/// changes at once would hold every connection and wait for one more. A
/// waiter holds no connection while it waits
/// (`weft_task_store::locks::with_lock_waiting`).
async fn with_signal_locked<T, F, Fut>(locks: &Pool, tenant: &str, signal_token: &str, body: F) -> anyhow::Result<T>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    let key = weft_task_store::locks::advisory_key("weft_signal_subscription", &format!("{tenant}/{signal_token}"));
    let waiting_for = format!("another change to signal {signal_token}'s provider subscriptions");
    weft_task_store::locks::with_lock_waiting(locks, key, &waiting_for, body).await
}

/// Stop and forget every subscription serving `signal_token`: the
/// signal is unregistering, so pushes for it must stop at the
/// provider, not just be dropped here. A provider refusal on the stop
/// call still deletes the row (the channel lapses on its own expiry;
/// keeping an untracked row would be junk nobody can act on) and is
/// logged loudly.
pub async fn drop_subscriptions_for_signal(
    pool: &Pool,
    locks: &Pool,
    install: weft_core::install::InstallKind,
    tenant: &str,
    signal_token: &str,
) -> anyhow::Result<u64> {
    with_signal_locked(locks, tenant, signal_token, || async {
        let rows: Vec<Subscription> = list_for_signal(pool, tenant, signal_token).await?;
        let count = rows.len() as u64;
        for sub in rows {
            let stopped = async {
                let source =
                    resolve_event_source(pool, install, &sub.tenant_id, crate::GrantUser::of(sub.for_instance.as_ref()), sub.access_id, &sub.service, &[])
                        .await?;
                let calls = source
                    .events
                    .get(&sub.topic)
                    .and_then(|t| t.webhook.as_ref())
                    .and_then(|w| w.subscribe.as_ref())
                    .ok_or_else(|| {
                        anyhow::anyhow!("the service no longer declares subscribe calls")
                    })?
                    .clone();
                stop_subscription(pool, &source, &calls, &sub, &BTreeMap::new()).await
            }
            .await;
            if let Err(e) = stopped {
                tracing::warn!(
                    target: "weft_access_store::subscriptions",
                    service = %sub.service, id = %sub.id, error = %format!("{e:#}"),
                    "provider unsubscribe failed while unregistering; the channel will lapse \
                     on its own expiry"
                );
                delete_row(pool, &sub.id).await?;
            }
        }
        Ok(count)
    })
    .await
}

/// The subscription a push names, for `routeBy: subscription`
/// routing. Keyed by the minted id (an unguessable UUID weft minted;
/// the token check on top of it is the verification) AND the
/// endpoint's service + topic, so a push replayed at another
/// service's or topic's endpoint finds nothing and drops.
pub async fn subscription_by_id(
    pool: &Pool,
    minted_id: &str,
    service: &str,
    topic: &str,
) -> anyhow::Result<Option<Subscription>> {
    let row: Option<SubscriptionRow> = pool
        .opt(
            "SELECT id, tenant_id, service, topic, access_id, signal_token, token_sealed, captures_json,
                    expires_at, project_id, instance_id
             FROM signal_subscription WHERE id = $1 AND service = $2 AND topic = $3",
            &[&minted_id, &service, &topic],
        )
        .await?;
    row.map(row_to_subscription).transpose()
}

/// Run the provider's unsubscribe call (when one is declared) and
/// delete the row. The call's templates read the connection's values
/// plus everything the subscribe captured (the resource id the stop
/// call needs).
async fn stop_subscription(
    pool: &Pool,
    source: &crate::resolve::ResolvedEventSource,
    calls: &SubscriptionCalls,
    sub: &Subscription,
    params: &BTreeMap<String, String>,
) -> anyhow::Result<()> {
    if let Some(unsub) = &calls.unsubscribe {
        let mut values = call_values(&source.values, &source.recipe_values, params)?;
        values.insert(MINTED_ID.to_string(), sub.id.clone());
        values.insert(MINTED_TOKEN.to_string(), sub.token.clone());
        for (k, v) in &sub.captures {
            values.insert(k.clone(), v.clone());
        }
        run_connect_call(on_behalf_of(source.connected_by.as_ref()), &sub.service, unsub, &values).await?;
    }
    delete_row(pool, &sub.id).await
}

async fn delete_row(pool: &Pool, id: &str) -> anyhow::Result<()> {
    pool.execute("DELETE FROM signal_subscription WHERE id = $1", &[&id]).await?;
    Ok(())
}

/// Every subscription serving `signal_token`, tenant-walled like
/// every read, newest first (the first row is the live channel; any
/// others are strays a crash left behind). The ONE reader for both
/// the renewal path and the drop path.
async fn list_for_signal(
    pool: &Pool,
    tenant: &str,
    signal_token: &str,
) -> anyhow::Result<Vec<Subscription>> {
    let rows: Vec<SubscriptionRow> = pool
        .all(
            "SELECT id, tenant_id, service, topic, access_id, signal_token, token_sealed, captures_json,
                    expires_at, project_id, instance_id
             FROM signal_subscription WHERE tenant_id = $1 AND signal_token = $2
             ORDER BY created_at DESC",
            &[&tenant, &signal_token],
        )
        .await?;
    rows.into_iter().map(row_to_subscription).collect()
}

/// The raw row tuple; one alias so the three readers cannot drift.
type SubscriptionRow = (
    String,
    String,
    String,
    String,
    uuid::Uuid,
    String,
    String,
    JsonText<BTreeMap<String, String>>,
    Option<chrono::DateTime<chrono::Utc>>,
    Option<uuid::Uuid>,
    Option<String>,
);

fn row_to_subscription(
    (id, tenant_id, service, topic, access_id, signal_token, token_sealed, captures_json, expires_at, project_id, instance_id):
        SubscriptionRow,
) -> anyhow::Result<Subscription> {
    let for_instance = match (project_id, instance_id) {
        (Some(project_id), Some(instance)) => Some(weft_core::instance::InstanceScope {
            project_id,
            instance: weft_core::instance::InstanceId::new(instance).map_err(anyhow::Error::msg)?,
        }),
        _ => None,
    };
    Ok(Subscription {
        for_instance,
        id,
        tenant_id,
        service,
        topic,
        access_id,
        signal_token,
        token: crate::open_str(&token_sealed)?,
        captures: captures_json.0,
        expires_at,
    })
}

/// The error a dial-in trigger meets on a weft the internet cannot
/// reach, as it is switched on or, on, as its subscription is made
/// again (the signal then stops until it is registered again): states
/// the need, the risk-accepting fix and the way back for either case,
/// and the door to the full explanation. A trigger already on is left
/// alone by `weft activate`, and `weft resync` moves only a trigger that
/// is behind its build, so one that is on is set up again by turning it
/// off and on. The doc path is stable on purpose; the editor renders it
/// as a link.
// SYNC: no_public_url_error <-> docs/src/connections/events.md (the section
//       '"This trigger needs your weft to be reachable..."')
pub fn no_public_url_error(service: &str) -> String {
    format!(
        "this trigger needs '{service}' to deliver events TO your weft, which requires \
         your weft to be reachable from the internet, and it is not. If you accept \
         making its public trigger surface reachable, rerun `./setup.sh --public-url`, \
         then `weft activate`, or, when the trigger is already on, turn it off and on again \
         (`weft deactivate --trigger <name>`, then `weft activate --trigger <name>`); \
         or use a connection that supports dialing out (your own \
         provider app), where the service offers one. \
         See https://weavemindai.github.io/weft/connections/events.html"
    )
}

/// Should this subscription be renewed now? Pure. A subscription with
/// no recorded expiry never renews; one with an expiry renews once
/// now is inside the margin before it (or past it entirely: a lapsed
/// one is re-made the same way).
pub fn needs_renewal(
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    renew_margin_secs: Option<u64>,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    match (expires_at, renew_margin_secs) {
        (Some(at), Some(margin)) => now + chrono::Duration::seconds(margin as i64) >= at,
        // An expiry with no declared margin cannot happen past spec
        // validation; renewing is the safe read if it somehow does.
        (Some(at), None) => now >= at,
        (None, _) => false,
    }
}

/// One declared authenticated call for a `service` connection, executed
/// through the shared core executor, with its failure carried as the
/// store's error class: a credential the provider refused needs a
/// reconnect, a provider not reached or not answering now is one to try
/// again, and any other refusal is the caller's to read.
pub async fn run_connect_call<A: AnswerReader>(
    outside: &Outside,
    service: &str,
    call: &ConnectCall<A>,
    values: &BTreeMap<String, String>,
) -> anyhow::Result<Value> {
    core_run_connect_call(outside, call, values).await.map_err(|e| {
        match e {
            ConnectCallError::Refused { kind, why } => crate::refusal(kind, why, |reason| {
                if kind == RefusalKind::Auth {
                    AccessError::NeedsReconnect { service: service.to_string(), reason }
                } else {
                    AccessError::Invalid(reason)
                }
            }),
            ConnectCallError::Unreached(why) => AccessError::Unreached(why),
            ConnectCallError::Unbuildable(why) => AccessError::Invalid(why),
        }
        .into()
    })
}

/// The value map a recipe call resolves against: the caller's
/// per-subscription params, the recipe's extra stored values, and the
/// connection's auth-step values, with params LOWEST. A param whose
/// name collides with a stored value or a weft-minted name is refused
/// loudly: node-supplied params fill the call's own blanks (the file
/// to watch, a label filter) and may never replace what the
/// connection or weft supplies.
fn call_values(
    auth_values: &BTreeMap<String, String>,
    recipe_values: &BTreeMap<String, String>,
    params: &BTreeMap<String, String>,
) -> anyhow::Result<BTreeMap<String, String>> {
    for name in params.keys() {
        if auth_values.contains_key(name)
            || recipe_values.contains_key(name)
            || MINTED_VALUE_NAMES.contains(&name.as_str())
        {
            return Err(AccessError::Invalid(format!(
                "the trigger's params may not replace the connection's stored value '{name}'"
            ))
            .into());
        }
    }
    let mut values = params.clone();
    for (k, v) in recipe_values {
        values.insert(k.clone(), v.clone());
    }
    for (k, v) in auth_values {
        values.insert(k.clone(), v.clone());
    }
    Ok(values)
}

/// An unguessable per-subscription secret.
fn mint_token() -> String {
    weft_core::access::hex_of(&rand::random::<[u8; 32]>())
}

/// Parse the expiry a subscribe answer captured: RFC3339, epoch
/// seconds, or epoch milliseconds (the surveyed providers answer all
/// three; millis are told apart by magnitude).
fn parse_expiry(raw: &str) -> anyhow::Result<chrono::DateTime<chrono::Utc>> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Ok(dt.with_timezone(&chrono::Utc));
    }
    let n: i64 = raw.trim().parse().map_err(|_| {
        AccessError::Invalid(format!(
            "the subscribe answered an expiry '{raw}' that is neither a date nor a number"
        ))
    })?;
    // Epoch seconds run out of 10 digits in 2286; every current
    // millisecond epoch has 13. The magnitude split is unambiguous
    // for any date this code will see.
    let secs = if n > 100_000_000_000 { n / 1000 } else { n };
    chrono::DateTime::from_timestamp(secs, 0)
        .ok_or_else(|| AccessError::Invalid(format!("unrepresentable expiry '{raw}'")).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renewal_fires_inside_the_margin_and_not_before() {
        let now = chrono::Utc::now();
        let in_two_hours = Some(now + chrono::Duration::hours(2));
        assert!(!needs_renewal(in_two_hours, Some(3600), now), "well before the margin");
        assert!(needs_renewal(in_two_hours, Some(3 * 3600), now), "inside the margin");
        assert!(
            needs_renewal(Some(now - chrono::Duration::hours(1)), Some(3600), now),
            "a lapsed subscription is re-made"
        );
        assert!(!needs_renewal(None, Some(3600), now), "no expiry, nothing to renew");
    }

    #[test]
    fn expiries_parse_in_all_three_provider_shapes() {
        let rfc = parse_expiry("2030-01-02T03:04:05Z").unwrap();
        assert_eq!(rfc.timestamp(), 1893553445);
        assert_eq!(parse_expiry("1893553445").unwrap().timestamp(), 1893553445);
        // Google answers epoch milliseconds as a string.
        assert_eq!(parse_expiry("1893553445000").unwrap().timestamp(), 1893553445);
        assert!(parse_expiry("soon").is_err());
    }

    /// Params fill the call's own blanks and never replace what the
    /// connection or weft supplies: a collision with a stored value
    /// or a minted name is refused naming the param; a fresh name
    /// merges beneath the stored values.
    #[test]
    fn params_never_replace_stored_or_minted_values() {
        let auth = BTreeMap::from([("token".to_string(), "t1".to_string())]);
        let recipe = BTreeMap::from([("appToken".to_string(), "xapp".to_string())]);

        let fresh = BTreeMap::from([("target".to_string(), "file-9".to_string())]);
        let v = call_values(&auth, &recipe, &fresh).unwrap();
        assert_eq!(v["token"], "t1");
        assert_eq!(v["appToken"], "xapp");
        assert_eq!(v["target"], "file-9");

        for stolen in ["token", "appToken", MINTED_TOKEN] {
            let params = BTreeMap::from([(stolen.to_string(), "override".to_string())]);
            let err = call_values(&auth, &recipe, &params).unwrap_err().to_string();
            assert!(err.contains(stolen), "{err}");
            assert!(err.contains("may not replace"), "{err}");
        }
    }
}
