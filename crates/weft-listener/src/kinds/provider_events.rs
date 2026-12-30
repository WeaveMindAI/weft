//! The transport-neutral event subscription, served. A registered
//! `provider_events` signal names a connection, a topic and a filter;
//! this handler decides which transport serves it and runs it:
//!
//!   - **dial-in**: the service pushes to the install's public events
//!     surface. This side's job is only the provider subscription
//!     (subscribe, renew before expiry, unsubscribe at unregister),
//!     driven through the broker on the signal's wakes; the fires arrive
//!     through the receiver. Nothing stays up for it, so a cloud install,
//!     where a held connection costs money, chooses it whenever the service
//!     offers it for a subscription of one account.
//!   - **dial-out**: the service declares a socket recipe and the
//!     connection holds every value its mint call needs. A holder keeps
//!     ONE socket per credential (what the mint call signs in with,
//!     [`socket_identity`]), whatever topics and connections subscribe
//!     through it: a provider hands each frame to one open socket of a
//!     credential, so a second socket would take frames away from the
//!     first. Each frame goes to the subscriptions of the topic that
//!     declares it (`socket.frames`); the engine re-mints the address on
//!     every reconnect, with a connection as the process keeps it
//!     (`crate::reach`).
//!
//! The registration settles the transport ([`KindHandler::settle`]) and
//! records it on the row, so activating a trigger that cannot be served
//! fails loudly right there, naming what is missing, and the row says
//! where the signal runs: dial-in wakes, dial-out is held. A fresh
//! dial-in subscribes at once, so a provider refusal is that
//! activation's error. A row registered before its transport was
//! settled is held, and its holder decides on the way up, retrying
//! resolution until it can.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use anyhow::Result;
use async_trait::async_trait;
use dashmap::DashMap;
use futures_util::FutureExt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use weft_broker_client::protocol::{
    SubscriptionDropRequest, SubscriptionEnsureRequest, SubscriptionEnsureResponse,
};
use weft_core::access::events::EventsSpec;
use weft_core::instance::InstanceId;
use weft_core::outside::services::on_behalf_of;
use weft_core::primitive::{AccessRef, SignalAuth, SignalRouting, SignalSpec, SignalSurface};
use weft_core::signal::{EventScope, ProviderEvents, Signal};

use crate::config::Holders;
use weft_core::signal::listener_protocol::{ProcessOutcome, ProcessTarget, PushEvent};
use crate::registry::{RegisteredSignal, Registrations, TaskGuard, Transport};
use crate::socket_engine::{self, CyclePlan, PrepareError};

use super::{BetweenFires, KindHandler, LiveCtx, SpawnCtx, WakeFrom, Woke, Woken};
use weft_core::live::{LiveFeed, LiveItem};

pub struct ProviderEventsHandler;

#[async_trait]
impl KindHandler for ProviderEventsHandler {
    fn tag(&self) -> &'static str {
        ProviderEvents::TAG
    }

    fn between_fires(&self, _spec: &SignalSpec, kind_state: &Value) -> Result<BetweenFires> {
        Ok(match Settled::read(kind_state)?.transport {
            Some(SettledTransport::Webhook) => BetweenFires::Wakes,
            Some(SettledTransport::Socket) | None => BetweenFires::Holds,
        })
    }

    /// Resolve the connection and decide the transport, refusing a
    /// subscription no transport can serve.
    async fn settle(&self, spec: &SignalSpec, kind_state: Value, ctx: &SpawnCtx) -> Result<Value> {
        let (cfg, access) = parse_spec(spec)?;
        let decided = resolve_and_decide(&cfg, &access, None, ctx).await?;
        let settled = match decided.transport {
            Transport::Socket => Settled { transport: Some(SettledTransport::Socket), ..Settled::default() },
            Transport::Webhook => Settled {
                transport: Some(SettledTransport::Webhook),
                renew_margin_secs: renew_margin_secs(&decided.resolved.topic),
                ..Settled::default()
            },
            Transport::Unservable(reason) => {
                anyhow::bail!("this trigger cannot be served on the '{}' connection: {reason}", access.service)
            }
        };
        settled.into_state(kind_state)
    }

    fn wakes_at_once_when_fresh(&self) -> bool {
        // The first subscribe: a provider refusal fails the activation.
        true
    }

    /// A subscription pushed to the install asks the broker whether its
    /// first subscribe could be made here (the topic declared, and an
    /// address the internet reaches when the provider must be told where
    /// to send), subscribing nothing. A socket it dials needs nothing
    /// more than settling found.
    async fn check_coming_up(&self, spec: &SignalSpec, kind_state: &Value, ctx: &SpawnCtx) -> Result<()> {
        if Settled::read(kind_state)?.transport != Some(SettledTransport::Webhook) {
            return Ok(());
        }
        let (cfg, access) = parse_spec(spec)?;
        ctx.events_broker.subscription_check(&subscription_request(ctx, &access, &cfg)).await
    }

    /// A dial-in subscription wakes to subscribe as it comes up (at the
    /// next whole second, so every arming within one second sets one
    /// wake), then before each expiry to renew.
    fn next_wake(&self, _spec: &SignalSpec, state: &Value, from: WakeFrom, now_ms: i64) -> Result<Option<i64>> {
        let settled = Settled::read(state)?;
        if settled.transport != Some(SettledTransport::Webhook) {
            return Ok(None);
        }
        Ok(match from {
            WakeFrom::Armed => Some(next_whole_second(now_ms)),
            WakeFrom::Woken { .. } => settled.renew_at_ms,
        })
    }

    /// Subscribe (or renew) through the broker, then claim the moment,
    /// recording when it was subscribed and when to renew.
    ///
    /// The ensure comes before the claim, and it is idempotent with the
    /// provider: it makes sure one live subscription serves this token,
    /// subscribing only when none does and renewing only inside the renewal
    /// margin. So two copies woken for one moment both ensure and still end
    /// on one subscription, and a copy that dies between the ensure and the
    /// claim leaves the row unclaimed for the alarm's retry, which ensures
    /// again. The claim has one winner, which records the subscription and
    /// sets the next wake; a copy whose claim lost ends quietly.
    async fn on_wake(&self, spec: &SignalSpec, woken: Woken, ctx: SpawnCtx) -> Result<Option<Woke>> {
        let (cfg, access) = parse_spec(spec).map_err(super::for_good)?;
        let super::RowState { state, seq } = woken.stored;
        let mut settled = Settled::read(&state).map_err(super::for_good)?;
        let ensured = ensure_via_broker(&ctx, &access, &cfg).await.map_err(crate::listener_access::for_good_when_answered)?;
        let margin_secs = settled.renew_margin_secs.unwrap_or(0);
        settled.renew_at_ms = ensured.expires_at_unix.map(|at| renew_at_ms(&ctx, &cfg, at, margin_secs, woken.now_ms));
        settled.subscribed = true;
        let after = settled.into_state(state)?;
        if !ctx.fire.claim_kind_state(after.clone(), seq).await? {
            tracing::debug!(
                target: "weft_listener::provider_events",
                token = %ctx.fire.token(), topic = %cfg.topic,
                "another copy claimed this subscription's moment first; its write and its next wake stand"
            );
            return Ok(None);
        }
        Ok(Some(Woke { state: after, seq: Some(seq + 1) }))
    }

    fn broad_push_routed(&self) -> bool {
        // Account-routed pushes match provider_events signals by
        // connection + topic, so a resume must carry a pinning
        // predicate (enforced at registration).
        true
    }

    /// A push arrives for one ACCOUNT and one topic, so this is where a
    /// subscription decides whether it was meant.
    ///
    /// The connection was already matched by the dispatcher (a push
    /// reaches this signal's process only because the signal hangs off one
    /// of the connections the broker named). What is left is this kind's
    /// own vocabulary, and it is the reason this decision cannot live
    /// anywhere else:
    ///
    ///   - the TOPIC. One connection can hold several, and their field
    ///     names overlap, so a mailbox push must not wake a file watch.
    ///   - the SCOPE. An `app` subscription means "every install of my
    ///     app", which a push aimed at one account can never be: serving
    ///     it here would half-serve it, so those are left to the
    ///     dial-out socket that really does see every install.
    ///
    /// The payload is the named event as it arrived. The event's shape
    /// is the topic's declared fields, which is exactly what the trigger
    /// declared it wakes with.
    fn match_push(&self, sig: &RegisteredSignal, push: &PushEvent) -> Option<Value> {
        let cfg = match parse_config(&sig.spec) {
            Ok(cfg) => cfg,
            Err(e) => {
                tracing::warn!(target: "weft_listener::provider_events", error = %format!("{e:#}"), "a held subscription's spec cannot be read; no push feeds it");
                return None;
            }
        };
        if cfg.topic != push.topic {
            return None;
        }
        if cfg.scope == EventScope::App {
            return None;
        }
        Some(push.event.clone())
    }

    fn compute_routing(&self, _spec: &SignalSpec) -> Result<SignalRouting> {
        // Fires arrive internally: from this process's shared socket, or
        // from the public events receiver (which routes by content,
        // not by a mount path).
        Ok(SignalRouting {
            surface: SignalSurface::Internal,
            auth: SignalAuth::None,
            auth_config: Value::Null,
        })
    }

    async fn spawn_task(
        &self,
        spec: &SignalSpec,
        stored: super::RowState,
        ctx: SpawnCtx,
    ) -> Result<Option<JoinHandle<()>>> {
        let (cfg, access) = parse_spec(spec)?;
        set_status(&ctx, "starting");
        let settled = Settled::read(&stored.state)?.transport.map(|t| match t {
            SettledTransport::Socket => Transport::Socket,
            SettledTransport::Webhook => Transport::Webhook,
        });
        Ok(Some(serve_subscription(cfg, access, settled, ctx)))
    }

    fn process_entry(&self, _sig: &RegisteredSignal, payload: Value) -> ProcessOutcome {
        ProcessOutcome { value: payload, target: ProcessTarget::Entry }
    }

    /// No register-time snapshot: the trigger's state is LIVE (which
    /// transport serves it, what the task is doing right now). It is
    /// read off the registry entry's serving slot when the node's
    /// display is asked for, never frozen onto the signal row.
    /// Nothing calls in, so there is no address to show: the display
    /// is what this signal is listening to and whether the loop
    /// holding it is healthy right now.
    fn live(&self, ctx: &LiveCtx<'_>) -> LiveFeed {
        let sig = ctx.sig;
        let cfg = match super::config_for_display::<ProviderEvents>(sig, "Topic") {
            Ok(cfg) => cfg,
            Err(feed) => return feed,
        };
        // A topic is a provider's own word ("messages", "files"), never
        // a credential, so it is shown plainly.
        let mut items = vec![LiveItem::text("Topic", cfg.topic)];
        // A dial-in subscription is read off its row, which says whether
        // it is subscribed and when it renews; a held one says what its
        // holder's task is doing.
        match sig.kind_state.as_ref().map(Settled::read) {
            Some(Ok(settled @ Settled { transport: Some(SettledTransport::Webhook), .. })) => {
                items.push(LiveItem::text("State", webhook_state(&settled)))
            }
            Some(Err(e)) => items.push(LiveItem::text("State", format!("{e:#}"))),
            _ => items.extend(super::serving_item(sig)),
        }
        LiveFeed::new(items)
    }

    fn render(&self, _token: &str, _sig: &RegisteredSignal) -> Result<Option<Value>> {
        Ok(None)
    }

    /// A dial-in subscription holds provider-side state (the provider
    /// keeps posting to a channel weft asked for); drop it at the
    /// provider too. A socket-served signal never subscribed, so there is
    /// nothing to drop. A signal that carries its state here is one served
    /// by wakes, which for this kind is the dial-in one (a held one's task
    /// owns its state and carries none); a held one that fell back to a
    /// webhook says so on its serving slot.
    async fn on_unregister(
        &self,
        token: &str,
        sig: &RegisteredSignal,
        events_broker: &Arc<weft_broker_client::BrokerEventsClient>,
    ) {
        let pushed = sig.serving.lock().transport == Some(Transport::Webhook) || sig.kind_state.is_some();
        if !pushed {
            return;
        }
        if let Err(e) = events_broker
            .subscription_drop(&SubscriptionDropRequest {
                tenant: sig.tenant_id.clone(),
                signal_token: token.to_string(),
            })
            .await
        {
            tracing::warn!(
                target: "weft_listener::provider_events",
                %token, error = %format!("{e:#}"),
                "provider subscription teardown failed at unregister; the provider \
                 channel lapses on its own expiry"
            );
        }
    }
}

inventory::submit!(&ProviderEventsHandler as &dyn KindHandler);

/// Write the signal's live serving status where the kind's `live` reads it.
fn set_status(ctx: &SpawnCtx, status: impl Into<String>) {
    super::set_serving_status(ctx, status);
}

/// Which transport serves a subscription, decided from the recipe,
/// the subscription's SCOPE, what the connection actually holds, and
/// where this install's holders run (`ListenerConfig::holders`): a pool's
/// takes a push over a held connection. Pure. Dial-in wins there when the
/// service pushes this topic for one account: it keeps nothing up between
/// events. Otherwise dial-out
/// when the connection can run the mint call (it needs no public
/// address); otherwise dial-in;
/// otherwise a reason naming exactly what is missing. An APP-wide
/// subscription is socket-only: the push receiver routes each event to
/// ONE account's connections, so it can never deliver "every install of
/// your app".
pub fn decide_transport(
    topic: &EventsSpec,
    scope: EventScope,
    available: &BTreeMap<String, String>,
    holders: Holders,
) -> Transport {
    if holders == Holders::Pool && scope == EventScope::Account && topic.webhook.is_some() {
        return Transport::Webhook;
    }
    if let Some(socket) = &topic.socket {
        let Some(connect) = &socket.minted.connect else {
            return Transport::Unservable("its socket recipe declares no connect call".into());
        };
        match connect.value_names() {
            Ok(names) => {
                let missing: Vec<&String> =
                    names.iter().filter(|n| !available.contains_key(*n)).collect();
                if missing.is_empty() {
                    return Transport::Socket;
                }
                if scope == EventScope::App {
                    return Transport::Unservable(format!(
                        "an app-wide subscription only works over the service's dial-out \
                         transport, which needs the stored value '{}'; reconnect the \
                         account and provide it",
                        missing[0]
                    ));
                }
                if topic.webhook.is_none() {
                    return Transport::Unservable(format!(
                        "its dial-out transport needs the stored value '{}', which the \
                         connection does not hold; reconnect and provide it",
                        missing[0]
                    ));
                }
                // Fall through to the webhook transport.
            }
            Err(e) => return Transport::Unservable(format!("its socket recipe is invalid: {e}")),
        }
    }
    if scope == EventScope::App {
        return Transport::Unservable(
            "an app-wide subscription only works over a dial-out transport, and this \
             topic declares none"
                .into(),
        );
    }
    if topic.webhook.is_some() {
        return Transport::Webhook;
    }
    Transport::Unservable("the service declares no transport for this topic".into())
}

/// What a `provider_events` spec subscribes to, and through which
/// connection.
fn parse_spec(spec: &SignalSpec) -> Result<(ProviderEvents, AccessRef)> {
    let cfg = parse_config(spec)?;
    let access = spec.access.clone().ok_or_else(|| anyhow::anyhow!("provider_events signal has no connection"))?;
    Ok((cfg, access))
}

/// What the signal subscribes to, without the connection it reads it
/// through (a push already arrived on one).
fn parse_config(spec: &SignalSpec) -> Result<ProviderEvents> {
    serde_json::from_value(spec.config.clone()).map_err(|e| anyhow::anyhow!("malformed provider_events spec: {e}"))
}

/// One topic of a resolved connection: its recipe, every value the
/// connection holds (its stored ones and its recipe's), and the
/// connection's own provider account.
struct ResolvedTopic {
    topic: EventsSpec,
    values: BTreeMap<String, String>,
    provider_account: Option<String>,
}

/// Resolve `access` through the broker and read its `topic`.
async fn resolve_topic(access: &AccessRef, topic: &str, ctx: &SpawnCtx) -> Result<ResolvedTopic> {
    let source = crate::listener_access::resolve(access, ctx).await?.source;
    let spec = source.events.get(topic).cloned().ok_or_else(|| {
        super::for_good(anyhow::anyhow!(
            "'{}' declares no event topic named '{topic}'; reconnect the account (an older connection may predate the topic)",
            access.service
        ))
    })?;
    let mut values = source.values;
    values.extend(source.recipe_values);
    Ok(ResolvedTopic { topic: spec, values, provider_account: source.provider_account })
}

/// The transport decision plus what it was decided FROM, which the
/// serving task needs: the topic as the connection resolved it.
struct DecidedServing {
    transport: Transport,
    resolved: ResolvedTopic,
}

/// Resolve the subscription's connection and the transport that serves
/// it: `settled` when the registration recorded one, otherwise decided
/// from what the connection holds ([`decide_transport`]).
async fn resolve_and_decide(
    cfg: &ProviderEvents,
    access: &AccessRef,
    settled: Option<Transport>,
    ctx: &SpawnCtx,
) -> Result<DecidedServing> {
    let resolved = resolve_topic(access, &cfg.topic, ctx).await?;
    let transport =
        settled.unwrap_or_else(|| decide_transport(&resolved.topic, cfg.scope, &resolved.values, ctx.config.holders));
    Ok(DecidedServing { transport, resolved })
}

/// [`resolve_and_decide`], tried again on the ladder until it answers
/// (one unreachable broker must not keep a subscription down for good).
/// `None` once the signal was given up: asking again repeats the failure
/// ([`super::held_attempt_failed`]).
async fn decide_on_ladder(
    cfg: &ProviderEvents,
    access: &AccessRef,
    settled: Option<Transport>,
    ctx: &SpawnCtx,
) -> Option<DecidedServing> {
    let mut backoff = crate::kinds::event_source::Backoff::new();
    let mut said = crate::kinds::event_source::Said::new(super::serving_sink(ctx));
    loop {
        match resolve_and_decide(cfg, access, settled.clone(), ctx).await {
            Ok(decided) => return Some(decided),
            Err(e) => {
                if super::held_attempt_failed("resolving the connection failed", e, &mut said, &mut backoff, &ctx.fire).await.is_break() {
                    return None;
                }
            }
        }
    }
}

/// The long-running per-signal task: serve the transport until the
/// signal stops (its abort drops the membership guard). It resolves the
/// connection (the topic and its own provider account) on the ladder
/// ([`decide_on_ladder`]), and serves the transport the
/// registration `settled`; a row registered before its transport was
/// settled decides it here. An unservable decision is TERMINAL: retrying
/// would re-derive the same facts. The signal is given up on, and comes
/// back, deciding again, when the account is reconnected (which lifts
/// the give-up of every held signal acting as it) or the trigger is set
/// up again (turned off and on, or a resync moving it onto a new build).
fn serve_subscription(
    cfg: ProviderEvents,
    access: AccessRef,
    settled: Option<Transport>,
    ctx: SpawnCtx,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let Some(decided) = decide_on_ladder(&cfg, &access, settled, &ctx).await else { return };
        ctx.serving.lock().transport = Some(decided.transport.clone());
        ctx.said.notify_one();
        match decided.transport {
            // The tail of the task: joins the shared socket and parks
            // until aborted at unregister.
            Transport::Socket => serve_socket(&cfg, &access, decided.resolved, &ctx).await,
            Transport::Webhook => serve_webhook(&cfg, &access, &decided.resolved.topic, &ctx).await,
            // Given up on; a reconnect of the account or the trigger set
            // up again brings it back, and the decision runs again.
            Transport::Unservable(reason) => ctx.fire.give_up(&format!("the subscription cannot be served: {reason}")).await,
        }
    })
}

// ---------- Dial-out: one shared socket per credential ----------

/// What tells one dial-out socket from another: how the topic's socket
/// is minted (its connect call, the capture carrying the address, its
/// replies) and the values that call signs in with. Topics and
/// connections that answer the same share ONE socket, because the
/// provider sees one client behind them and hands each frame to one
/// open socket of it. A digest, so no credential sits in a map key.
///
/// A topic with no socket recipe fails for now (the recipe is read again
/// on the ladder); a value the connect call names and the connection
/// does not hold fails for good.
fn socket_identity(topic: &EventsSpec, topic_name: &str, values: &BTreeMap<String, String>) -> Result<String> {
    let socket = topic.socket.as_ref().ok_or_else(|| anyhow::anyhow!("the '{topic_name}' topic declares no socket recipe"))?;
    let connect = socket
        .minted
        .connect
        .as_ref()
        .ok_or_else(|| super::for_good(anyhow::anyhow!("the '{topic_name}' topic's socket recipe declares no connect call")))?;
    let mut names =
        connect.value_names().map_err(|e| super::for_good(anyhow::anyhow!("the '{topic_name}' topic's socket recipe is invalid: {e}")))?;
    names.sort();
    let mut signs_in_with = Vec::with_capacity(names.len());
    for name in &names {
        let value = values.get(name).ok_or_else(|| {
            super::for_good(anyhow::anyhow!(
                "the '{topic_name}' topic's dial-out transport needs the stored value '{name}', which the \
                 connection does not hold; reconnect the account and provide it"
            ))
        })?;
        signs_in_with.push((name, value));
    }
    let described = serde_json::to_vec(&(&socket.minted, &signs_in_with)).expect("a socket recipe and its values always serialize");
    Ok(Sha256::digest(described).iter().map(|byte| format!("{byte:02x}")).collect())
}

/// One socket per credential ([`socket_identity`]) in this process,
/// handing each frame to the subscriptions of the topic it belongs to.
/// Keyed by the listener replica too, so several in-process listeners
/// (tests) never cross wires.
static SOCKETS: LazyLock<DashMap<String, SocketShare>> = LazyLock::new(DashMap::new);

/// Tells one share from the next under the same key.
static SHARES_MADE: AtomicU64 = AtomicU64::new(0);

/// By signal token.
type Subscribers = Arc<DashMap<String, Arc<Subscriber>>>;

/// One subscription on a shared socket: its fire plumbing, the topic it
/// subscribes to, and what it may hear. On a multi-install socket (the
/// recipe declares `multiAccount`) an account-scoped subscriber only
/// hears frames proven to be its own account's; an app-wide one hears
/// everything.
#[derive(Clone)]
struct Subscriber {
    /// Its fires, and its own display slot: the shared engine's state is
    /// fanned out to every subscriber's slot, so each panel says what
    /// the socket they all ride on is doing.
    ctx: SpawnCtx,
    access: AccessRef,
    topic_name: String,
    scope: EventScope,
    /// Its topic and its connection's provider account, as its
    /// connection last resolved them: at the join, then at every cycle
    /// of the socket.
    recipe: Arc<EventsSpec>,
    provider_account: Option<String>,
    /// Told when the engine found that it no longer belongs on this
    /// socket (its connection signs in with something else now), after
    /// taking it off: its task joins again from what the connection
    /// reads now.
    moved: Arc<Notify>,
    /// Its events, in the order the socket read them, on their way to its
    /// worker (`crate::event_queue`).
    queue: crate::event_queue::EventQueue,
}

impl Subscriber {
    fn token(&self) -> &str {
        self.ctx.fire.token()
    }

    fn registration(&self) -> i64 {
        self.ctx.fire.generation()
    }

    /// What one resolve answers for: subscribers that say the same read
    /// the same connection the same way, so a cycle asks once for them.
    fn resolves_as(&self) -> String {
        let fire = &self.ctx.fire;
        let instance = serde_json::to_string(&fire.for_instance()).expect("an instance scope always serializes");
        format!("{}\n{instance}\n{}\n{}", fire.tenant_id(), self.access.id, self.access.required_values.join(","))
    }

    /// Whether this registration still sits in `subscribers`.
    fn sits_in(&self, subscribers: &Subscribers) -> bool {
        subscribers.get(self.token()).is_some_and(|seat| seat.registration() == self.registration())
    }

    /// Take this registration off `subscribers`; whether it was there.
    fn leave(&self, subscribers: &Subscribers) -> bool {
        subscribers.remove_if(self.token(), |_, seat| seat.registration() == self.registration()).is_some()
    }

    /// Whether a frame its topic took is one it may hear. On a
    /// multi-install socket an account-scoped subscription fires ONLY on
    /// a frame PROVEN to be its own account's. Another install's frame
    /// is another party's (skipped quietly: normal routing); an unknown
    /// on either side is a shape mismatch that must surface, never a
    /// delivery.
    fn may_hear(&self, frame: &Value) -> bool {
        let multi_account = self.recipe.socket.as_ref().is_some_and(|s| s.multi_account);
        if !multi_account || self.scope != EventScope::Account {
            return true;
        }
        match (self.recipe.socket_frame_account(frame).as_deref(), self.provider_account.as_deref()) {
            (Some(of_frame), Some(own)) => of_frame == own,
            (of_frame, own) => {
                tracing::warn!(
                    target: "weft_listener::provider_events",
                    token = %self.token(), topic = %self.topic_name,
                    frame_account = of_frame.unwrap_or("<not in the frame>"),
                    subscriber_account = own.unwrap_or("<not on the connection>"),
                    "not delivering a shared-socket frame to an account-scoped \
                     subscription: the account is unknown on one side"
                );
                false
            }
        }
    }
}

struct SocketShare {
    id: u64,
    subscribers: Subscribers,
    /// The engine's latest report, so a subscription that joins after
    /// the socket settled starts from the truth rather than from
    /// "connecting".
    last: Arc<parking_lot::Mutex<String>>,
    /// Holds the shared engine alive: the [`TaskGuard`]'s drop aborts
    /// it when the share dies with its last subscriber. Load-bearing
    /// through its drop alone, which is why the lint sees no read.
    #[allow(dead_code)]
    engine: TaskGuard,
}

/// Membership in a socket share; dropping it (the per-signal task
/// aborted at unregister, or joining again) removes the subscription
/// and tears the shared socket down when it was the last one. The
/// engine resolves as one of its subscribers, so what the process keeps
/// of the connection under this one's token (`crate::reach`) is dropped
/// with it (this registration's only: a newer one keeps its own).
struct SubscriberGuard {
    key: String,
    share: u64,
    token: String,
    registration: i64,
    reach: Arc<crate::reach::Reach>,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        // A share of another id under the key is a later socket: this
        // membership was never in it.
        if let Some(share) = SOCKETS.get(&self.key).filter(|share| share.id == self.share) {
            share.subscribers.remove_if(&self.token, |_, seat| seat.registration() == self.registration);
            if share.subscribers.is_empty() {
                drop(share);
                // Remove-if-still-empty: a racing join re-creates the
                // share; losing that race only costs one reconnect.
                SOCKETS.remove_if(&self.key, |_, s| s.id == self.share && s.subscribers.is_empty());
            }
        }
        self.reach.forget(&self.token, Registrations::UpTo(self.registration));
    }
}

/// Sit on the socket its credential shares, joining again whenever the
/// engine finds the connection signs in with something else now, until
/// the signal is unregistered (the task's abort) or given up.
async fn serve_socket(cfg: &ProviderEvents, access: &AccessRef, first: ResolvedTopic, ctx: &SpawnCtx) {
    let mut resolved = Some(first);
    let mut backoff = crate::kinds::event_source::Backoff::new();
    let mut said = None;
    // One queue for as long as the signal is served, whichever socket it
    // sits on, so its events stay in order through a join again.
    let queue = ctx.queues.open(ctx.fire.clone(), "provider_events");
    loop {
        let seat = match resolved.take() {
            Some(seat) => seat,
            None => match decide_on_ladder(cfg, access, Some(Transport::Socket), ctx).await {
                Some(decided) => decided.resolved,
                None => return,
            },
        };
        let identity = match socket_identity(&seat.topic, &cfg.topic, &seat.values) {
            Ok(identity) => identity,
            Err(e) => {
                let said = said.get_or_insert_with(|| crate::kinds::event_source::Said::new(super::serving_sink(ctx)));
                if super::held_attempt_failed("joining the event socket failed", e, said, &mut backoff, &ctx.fire).await.is_break() {
                    return;
                }
                continue;
            }
        };
        let moved = Arc::new(Notify::new());
        let _membership = join_socket(
            &identity,
            Subscriber {
                ctx: ctx.clone(),
                access: access.clone(),
                topic_name: cfg.topic.clone(),
                scope: cfg.scope,
                recipe: Arc::new(seat.topic),
                provider_account: seat.provider_account,
                moved: moved.clone(),
                queue: queue.clone(),
            },
        );
        // Parked here until aborted (the guard's drop does the cleanup)
        // or told to join again.
        moved.notified().await;
    }
}

/// Put `sub` on the socket of `identity`, opening it when it is the
/// first there.
fn join_socket(identity: &str, sub: Subscriber) -> SubscriberGuard {
    let ctx = sub.ctx.clone();
    let key = format!("{}|{identity}", ctx.config.replica);
    let token = sub.token().to_string();
    let sub = Arc::new(sub);
    let share = SOCKETS.entry(key.clone()).or_insert_with(|| {
        let subscribers: Subscribers = Arc::new(DashMap::new());
        // Seated before the engine starts: its first cycle resolves as a
        // subscriber, and ends the socket when it finds none.
        subscribers.insert(token.clone(), sub.clone());
        let last: Arc<parking_lot::Mutex<String>> = Arc::new(parking_lot::Mutex::new(String::new()));
        // One socket serves every subscription on it, so what it is
        // doing is every subscription's state: each report lands in
        // every subscriber's slot, and is kept for whoever joins later.
        let report: super::ServingReport = {
            let subscribers = subscribers.clone();
            let last = last.clone();
            let said = ctx.said.clone();
            Arc::new(move |status: String| {
                *last.lock() = status.clone();
                for subscriber in subscribers.iter() {
                    subscriber.ctx.serving.lock().status = status.clone();
                }
                said.notify_one();
            })
        };
        let id = SHARES_MADE.fetch_add(1, Ordering::Relaxed);
        let engine = spawn_shared_engine(key.clone(), id, identity.to_string(), subscribers.clone(), report);
        SocketShare { id, subscribers, last, engine: TaskGuard::new(engine) }
    });
    share.subscribers.insert(token.clone(), sub);
    // Start from what the socket is doing NOW: a share that already
    // settled has said so, and a join must not paint "connecting" over it.
    let seen = share.last.lock().clone();
    set_status(&ctx, if seen.is_empty() { "joining the shared event socket".to_string() } else { seen });
    SubscriberGuard { key, share: share.id, token, registration: ctx.fire.generation(), reach: ctx.reach.clone() }
}

/// How one cycle of a shared socket failed to come up.
enum CycleFailed {
    /// May pass next time: waited out on the ladder.
    ForNow(anyhow::Error),
    /// The service refuses this credential's mint call the same every
    /// time: every subscription on the socket is given up on.
    Refused(anyhow::Error),
    /// No subscription is left to sign in as: each was given up on (its
    /// connection gone or refused) or sent to join again.
    NobodyLeft,
}

/// The shared engine: mint per cycle as one of the socket's subscribers,
/// then hand each frame to the subscriptions of the topic that takes it
/// (each subscriber's own FireContext evaluates its own filter).
fn spawn_shared_engine(
    key: String,
    id: u64,
    identity: String,
    subscribers: Subscribers,
    report: super::ServingReport,
) -> JoinHandle<()> {
    let prepare = {
        let subscribers = subscribers.clone();
        Box::new(move || {
            let (key, identity, subscribers) = (key.clone(), identity.clone(), subscribers.clone());
            async move {
                let ended = match prepare_shared_cycle(&identity, &subscribers).await {
                    Ok(plan) => return Ok(plan),
                    Err(CycleFailed::ForNow(e)) => return Err(PrepareError::Transient(e)),
                    Err(ended) => ended,
                };
                // The socket is over: a subscription arriving from here
                // on opens a new one. The share is held to the end of
                // this block, because dropping it aborts this very task
                // at its next wait.
                let _share = SOCKETS.remove_if(&key, |_, share| share.id == id);
                let seated: Vec<Arc<Subscriber>> = subscribers.iter().map(|seat| seat.value().clone()).collect();
                match ended {
                    // A credential refused or a recipe that cannot serve
                    // comes back with a reconnect of the account, or
                    // with the resync that moves the trigger onto the
                    // build with the fix (`weft resync`).
                    CycleFailed::Refused(e) => {
                        for sub in seated {
                            sub.ctx.fire.give_up(&format!("{e:#}")).await;
                        }
                        Err(PrepareError::Fatal(e))
                    }
                    // Whoever joined while the cycle found nobody joins
                    // again, on a new socket.
                    _ => {
                        for sub in seated {
                            sub.moved.notify_one();
                        }
                        // The engine's last report is for nobody: they
                        // are on their way to another socket.
                        subscribers.clear();
                        Err(PrepareError::Fatal(anyhow::anyhow!("no subscription is left on this socket")))
                    }
                }
            }
            .boxed()
        })
    };

    let on_event = Box::new(move |frame: Value| {
        let subscribers = subscribers.clone();
        async move { hand_out(&frame, &subscribers).await }.boxed()
    });

    // `report` fans the engine's state out to every subscription on the
    // socket (`join_socket`).
    socket_engine::spawn(prepare, on_event, "provider_events", report)
}

/// One cycle of the shared socket. Every connection subscribed through
/// it is resolved once, which refreshes its subscribers (their topic's
/// recipe, their provider account) and finds the ones that no longer
/// belong here: a connection gone or refused is given up on, alone; one
/// that signs in with something else now is sent to join again. The
/// address is then minted as the first subscriber still seated, one
/// signing in through the owner's connection before one through an
/// instance's: the socket is opened for whoever it is minted as.
async fn prepare_shared_cycle(identity: &str, subscribers: &Subscribers) -> Result<CyclePlan, CycleFailed> {
    let mut connections: BTreeMap<String, Vec<Arc<Subscriber>>> = BTreeMap::new();
    for seat in subscribers.iter() {
        connections.entry(seat.resolves_as()).or_default().push(seat.value().clone());
    }
    let mut mint_as: Option<(Arc<Subscriber>, _, _, _, Option<InstanceId>)> = None;
    let mut for_now = None;
    for mut seated in connections.into_values() {
        // The same one asks each cycle, so a credential the service
        // refused, dropped for it, is fetched again by the next.
        seated.sort_by(|a, b| a.token().cmp(b.token()));
        let asks = &seated[0];
        let resolved = crate::listener_access::resolve(&asks.access, &asks.ctx).await;
        if !asks.sits_in(subscribers) {
            // It left while its connection was read: nothing is kept
            // under a token no longer served here.
            asks.ctx.reach.forget(asks.token(), Registrations::UpTo(asks.registration()));
        }
        let resolved = match resolved {
            Ok(resolved) => resolved,
            Err(e) if super::repeats(&e) => {
                for sub in &seated {
                    if sub.leave(subscribers) {
                        sub.ctx.fire.give_up(&format!("{e:#}")).await;
                    }
                }
                continue;
            }
            Err(e) => {
                for_now.get_or_insert(e);
                continue;
            }
        };
        let mut values = resolved.source.values;
        values.extend(resolved.source.recipe_values);
        for sub in seated {
            let topic = resolved.source.events.get(&sub.topic_name);
            let Some(topic) = topic.filter(|t| socket_identity(t, &sub.topic_name, &values).is_ok_and(|now| now == identity)) else {
                if sub.leave(subscribers) {
                    sub.moved.notify_one();
                }
                continue;
            };
            let socket = topic.socket.as_ref().expect("a topic with a socket identity has a socket recipe");
            let connected_by = &resolved.source.connected_by;
            if mint_as.as_ref().is_none_or(|(.., held_by)| held_by.is_some() && connected_by.is_none()) {
                mint_as = Some((sub.clone(), socket.minted.clone(), values.clone(), resolved.fresh, connected_by.clone()));
            }
            if let Some(mut seat) = subscribers.get_mut(sub.token()).filter(|seat| seat.registration() == sub.registration()) {
                *seat = Arc::new(Subscriber {
                    recipe: Arc::new(topic.clone()),
                    provider_account: resolved.source.provider_account.clone(),
                    ..(*sub).clone()
                });
            }
        }
    }
    let Some((sub, minted, values, fresh, connected_by)) = mint_as else {
        return Err(for_now.map_or(CycleFailed::NobodyLeft, CycleFailed::ForNow));
    };
    let outside = on_behalf_of(connected_by.as_ref()).clone();
    let url = socket_engine::mint_signed_in(&outside, &minted, &values, fresh, &sub.ctx).await.map_err(|e| match e {
        PrepareError::Transient(e) => CycleFailed::ForNow(e),
        PrepareError::Fatal(e) => CycleFailed::Refused(e),
    })?;
    // The socket has one set of replies (its identity covers them), so a
    // frame is acknowledged once, whatever topics ride on it.
    Ok(CyclePlan { url, outside, handshake: None, heartbeat: None, heartbeat_secs: 30, replies: minted.replies })
}

/// Hand one frame to every subscription whose topic takes it
/// ([`EventsSpec::socket_frame_event`]: the topic's `frames`, then
/// something at its `eventPath`) and that may hear it, as the topic's
/// named fields. Each takes it into its own queue
/// (`crate::event_queue::EventQueue::take`),
/// so the socket goes on to its next frame without waiting on anybody's
/// worker.
async fn hand_out(frame: &Value, subscribers: &Subscribers) {
    // Copied out: nothing of the map is held while an event is taken.
    let seated: Vec<Arc<Subscriber>> = subscribers.iter().map(|seat| seat.value().clone()).collect();
    let mut taken = false;
    for sub in &seated {
        let Some(event) = sub.recipe.socket_frame_event(frame) else { continue };
        taken = true;
        if !sub.may_hear(frame) {
            continue;
        }
        let named = sub.recipe.named_event(event, &[]).expect("a socket frame has no headers, so no field is read twice");
        sub.queue.take(named).await;
    }
    if !taken {
        nobody_takes(frame, &seated);
    }
}

/// A frame that no topic subscribed on its socket takes. It goes to
/// nobody: there is no trigger it could start. When one of the socket's
/// replies answered it, the service counts it delivered and will not
/// send it again, so it is said loudly (the app is subscribed, at the
/// service, to something no trigger here listens for); a frame nothing
/// answered is the protocol's own talk (a hello, a notice).
fn nobody_takes(frame: &Value, seated: &[Arc<Subscriber>]) {
    let sockets = || seated.iter().filter_map(|sub| sub.recipe.socket.as_ref());
    let mut topics: Vec<&str> = seated.iter().map(|sub| sub.topic_name.as_str()).collect();
    topics.sort_unstable();
    topics.dedup();
    // What the topics tell frames apart by, as this frame carries it:
    // names of kinds, never an event's content.
    let mut reads: Vec<String> = sockets()
        .flat_map(|socket| &socket.frames)
        .map(|told_by| {
            let found = weft_core::access::spec::lookup_path(frame, &told_by.field).map(weft_core::signal::predicate::display_of);
            format!("{}={}", told_by.field, found.as_deref().unwrap_or("<absent>"))
        })
        .collect();
    reads.sort_unstable();
    reads.dedup();
    let (topics, reads) = (topics.join(","), reads.join(" "));
    if sockets().flat_map(|socket| &socket.minted.replies).any(|rule| rule.reply_to(frame).is_some()) {
        tracing::warn!(
            target: "weft_listener::provider_events",
            %topics, frame = %reads,
            "a frame the socket acknowledged belongs to no topic a trigger here subscribes to; it starts nothing"
        );
    } else {
        tracing::debug!(
            target: "weft_listener::provider_events",
            %topics, frame = %reads,
            "a frame no subscribed topic takes, and nothing acknowledged: the protocol's own"
        );
    }
}

// ---------- Dial-in: the provider subscription lifecycle ----------

/// The least time between two renewals, whatever expiry the provider
/// answers, so the wakes never spin.
const RENEW_FLOOR_MS: i64 = 60_000;

/// How long before an expiry the topic's subscription renews, when its
/// recipe says.
fn renew_margin_secs(topic: &EventsSpec) -> Option<u64> {
    topic.webhook.as_ref().and_then(|w| w.subscribe.as_ref()).and_then(|s| s.renew_margin_secs)
}

/// When a subscription that expires at `expires_at_unix` (unix seconds)
/// renews, in unix ms: half its `margin_secs` before the expiry, and never
/// sooner than [`RENEW_FLOOR_MS`] after `now_ms`. The broker renews
/// anything within the whole margin of its expiry, so aiming at the
/// middle of it leaves room for a wake that arrives early and for the
/// broker's clock running behind this one; aimed at the margin's edge, a
/// wake a moment early renews nothing. `floored` when the floor decided
/// it: the provider answered an expiry too close to renew before.
#[derive(Debug, PartialEq, Eq)]
struct Renewal {
    at_ms: i64,
    floored: bool,
}

fn renewal(expires_at_unix: i64, margin_secs: u64, now_ms: i64) -> Renewal {
    let wanted = expires_at_unix * 1000 - i64::try_from(margin_secs).unwrap_or(i64::MAX / 2_000) * 500;
    let floor = now_ms + RENEW_FLOOR_MS;
    Renewal { at_ms: wanted.max(floor), floored: wanted < floor }
}

/// [`renewal`]'s moment for one subscription, saying so when the floor
/// decided it.
fn renew_at_ms(ctx: &SpawnCtx, cfg: &ProviderEvents, expires_at_unix: i64, margin_secs: u64, now_ms: i64) -> i64 {
    let renewal = renewal(expires_at_unix, margin_secs, now_ms);
    if renewal.floored {
        tracing::warn!(
            target: "weft_listener::provider_events",
            token = %ctx.fire.token(), topic = %cfg.topic, expires_at_unix,
            "the provider answered an expiry too close to renew before it; renewing on the floor"
        );
    }
    renewal.at_ms
}

/// `ms` rounded up to a whole second.
fn next_whole_second(ms: i64) -> i64 {
    (ms + 999).div_euclid(1000) * 1000
}

/// What the registration settled about how a subscription is served,
/// kept in its kind state.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
struct Settled {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transport: Option<SettledTransport>,
    /// For dial-in: how long before an expiry the topic renews.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    renew_margin_secs: Option<u64>,
    /// For dial-in: when the subscription next renews (unix ms), `None`
    /// before the first subscribe and for one that never expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    renew_at_ms: Option<i64>,
    /// For dial-in: whether a subscription was made, which is what tells
    /// one that never expires from one not made yet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    subscribed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum SettledTransport {
    Socket,
    Webhook,
}

impl Settled {
    /// From a signal's state; a state that says nothing (a row
    /// registered before transports were settled) is an empty one, and
    /// one this kind did not write is an error.
    fn read(state: &Value) -> Result<Self> {
        if state.is_null() {
            return Ok(Self::default());
        }
        serde_json::from_value(state.clone()).map_err(|e| anyhow::anyhow!("this subscription's recorded state cannot be read: {e}"))
    }

    /// Written into `state`, alongside whatever else it holds.
    fn into_state(self, state: Value) -> Result<Value> {
        let mut state = match state {
            Value::Object(map) => map,
            Value::Null => serde_json::Map::new(),
            other => anyhow::bail!("a provider_events state is an object, not {other}"),
        };
        for key in ["transport", "renew_margin_secs", "renew_at_ms", "subscribed"] {
            state.remove(key);
        }
        if let Value::Object(settled) = serde_json::to_value(self)? {
            state.extend(settled);
        }
        Ok(Value::Object(state))
    }
}

/// What a dial-in subscription shows on its node, from its row.
fn webhook_state(settled: &Settled) -> String {
    match (settled.renew_at_ms, settled.subscribed) {
        (Some(at), _) => format!("subscribed, events arrive by push (webhook); renews at {}", unix_ms_text(at)),
        (None, true) => "subscribed, events arrive by push (webhook); the subscription does not expire".to_string(),
        (None, false) => "subscribing (webhook)".to_string(),
    }
}

/// A unix-ms moment as a person reads it.
fn unix_ms_text(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms).map(|t| t.format("%Y-%m-%d %H:%M UTC").to_string()).unwrap_or_else(|| ms.to_string())
}

async fn ensure_via_broker(
    ctx: &SpawnCtx,
    access: &AccessRef,
    cfg: &ProviderEvents,
) -> anyhow::Result<SubscriptionEnsureResponse> {
    ctx.events_broker.subscription_ensure(&subscription_request(ctx, access, cfg)).await
}

/// The broker's request for the subscription the signal `ctx` serves:
/// what keeping it alive and checking it could be made both ask.
fn subscription_request(ctx: &SpawnCtx, access: &AccessRef, cfg: &ProviderEvents) -> SubscriptionEnsureRequest {
    SubscriptionEnsureRequest {
        tenant: ctx.fire.tenant_id().to_string(),
        service: access.service.clone(),
        topic: cfg.topic.clone(),
        access_id: access.id.clone(),
        signal_token: ctx.fire.token().to_string(),
        for_instance: ctx.fire.for_instance().cloned(),
        params: cfg.params.clone(),
    }
}

/// Keep the provider subscription alive: ensure, sleep until the
/// renewal margin, re-ensure. A topic that never expires (or needs no
/// subscribing at all) parks forever after the first ensure. Returns
/// only once the signal is given up (a failure asking again repeats);
/// otherwise it ends through the task's abort.
async fn serve_webhook(
    cfg: &ProviderEvents,
    access: &AccessRef,
    topic: &EventsSpec,
    ctx: &SpawnCtx,
) {
    let margin_secs = renew_margin_secs(topic).unwrap_or(0);
    let mut backoff = crate::kinds::event_source::Backoff::new();
    let mut said = crate::kinds::event_source::Said::new(super::serving_sink(ctx));
    loop {
        match ensure_via_broker(ctx, access, cfg).await {
            Ok(ensured) => {
                said.up("subscribed; events arrive via push");
                match ensured.expires_at_unix {
                    None => std::future::pending::<()>().await,
                    Some(at) => {
                        let now_ms = chrono::Utc::now().timestamp_millis();
                        let wake_ms = renew_at_ms(ctx, cfg, at, margin_secs, now_ms);
                        // At least the floor ahead of now, so positive.
                        tokio::time::sleep(std::time::Duration::from_millis((wake_ms - now_ms) as u64)).await;
                    }
                }
            }
            Err(e) => {
                // The broker names the fix (no public address, a
                // provider refusal, a reconnect). An answer asking again
                // repeats stops the signal, as the dial-in wake does;
                // a broker not reached or a provider busy is tried again.
                if super::held_attempt_failed("subscription failed", e, &mut said, &mut backoff, &ctx.fire).await.is_break() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(json: serde_json::Value) -> EventsSpec {
        serde_json::from_value(json).unwrap()
    }

    fn slack_topic() -> EventsSpec {
        topic(serde_json::json!({
            "fields": { "type": "type" },
            "account": { "value": "team", "path": "team_id" },
            "socket": {
                "connect": {
                    "url": "https://slack.com/api/apps.connections.open",
                    "method": "POST",
                    "auth": [{ "kind": "header", "name": "Authorization",
                               "value": "Bearer {appToken}" }],
                    "captures": [{ "name": "url", "path": "url" }]
                }
            },
            "webhook": { "verify": { "kind": "hmac",
                                     "signature": { "in": "header:X-Slack-Signature", "pair": "=", "key": "v0" },
                                     "timestamp": { "in": "header:X-Slack-Request-Timestamp" },
                                     "concat": "v0:{timestamp}:{body}" } }
        }))
    }

    /// Dial-out wins when the connection holds what the mint call
    /// needs; a missing value falls to dial-in when one exists, and
    /// names the exact missing value when none does.
    #[test]
    fn the_transport_follows_the_connection() {
        let both = slack_topic();
        let with_token =
            BTreeMap::from([("appToken".to_string(), "xapp-1".to_string())]);
        assert_eq!(
            decide_transport(&both, EventScope::Account, &with_token, Holders::OnThisMachine),
            Transport::Socket
        );
        assert_eq!(
            decide_transport(&both, EventScope::Account, &BTreeMap::new(), Holders::OnThisMachine),
            Transport::Webhook
        );
        // An APP-wide subscription never falls to the push transport
        // (it routes per account, which can never mean "every
        // install"); without the dial-out value it refuses, naming it.
        assert_eq!(
            decide_transport(&both, EventScope::App, &with_token, Holders::OnThisMachine),
            Transport::Socket
        );
        match decide_transport(&both, EventScope::App, &BTreeMap::new(), Holders::OnThisMachine) {
            Transport::Unservable(reason) => {
                assert!(reason.contains("app-wide"), "{reason}");
                assert!(reason.contains("appToken"), "{reason}");
            }
            other => panic!("expected unservable, got {other:?}"),
        }

        let socket_only = topic(serde_json::json!({
            "fields": { "type": "type" },
            "account": { "value": "team", "path": "team_id" },
            "socket": {
                "connect": {
                    "url": "https://x/open", "method": "POST",
                    "auth": [{ "kind": "header", "name": "Authorization",
                               "value": "Bearer {appToken}" }],
                    "captures": [{ "name": "url", "path": "url" }]
                }
            }
        }));
        match decide_transport(&socket_only, EventScope::Account, &BTreeMap::new(), Holders::OnThisMachine) {
            Transport::Unservable(reason) => {
                assert!(reason.contains("appToken"), "{reason}")
            }
            other => panic!("expected unservable, got {other:?}"),
        }
    }

    /// Topics that mint their socket the same way, with the same values,
    /// answer one identity whatever else they declare (their event path,
    /// their frames) and whatever else the connection holds; another
    /// credential, or another connect call, is another socket.
    #[test]
    fn a_socket_is_told_apart_by_how_it_is_minted_and_what_it_signs_in_with() {
        let held = |token: &str| BTreeMap::from([("appToken".to_string(), token.to_string()), ("token".to_string(), "xoxb".to_string())]);
        let messages = slack_topic();
        let mut clicks = slack_topic();
        {
            let socket = clicks.socket.as_mut().unwrap();
            socket.event_path = "payload".into();
            socket.frames = vec![weft_core::signal::Predicate::eq("type", "interactive")];
        }
        let one = socket_identity(&messages, "messages", &held("xapp-1")).unwrap();
        assert_eq!(socket_identity(&clicks, "clicks", &held("xapp-1")).unwrap(), one, "two topics, one credential");
        let mut other_workspace = held("xapp-1");
        other_workspace.insert("token".into(), "xoxb-other".into());
        assert_eq!(socket_identity(&messages, "messages", &other_workspace).unwrap(), one, "a value the mint does not name changes nothing");
        assert_ne!(socket_identity(&messages, "messages", &held("xapp-2")).unwrap(), one, "another credential");
        assert!(!one.contains("xapp-1"), "the credential is not in the key");

        let mut elsewhere = slack_topic();
        elsewhere.socket.as_mut().unwrap().minted.connect.as_mut().unwrap().url =
            weft_core::access::spec::Template("https://slack.com/api/other.open".into());
        assert_ne!(socket_identity(&elsewhere, "messages", &held("xapp-1")).unwrap(), one, "another connect call");

        // A value the connect call names and the connection lacks fails
        // for good, naming it; a topic with no socket recipe fails for now.
        let e = socket_identity(&messages, "messages", &BTreeMap::new()).unwrap_err();
        assert!(crate::kinds::repeats(&e) && format!("{e:#}").contains("'appToken'"), "{e:#}");
        let mut pushed = slack_topic();
        pushed.socket = None;
        let e = socket_identity(&pushed, "messages", &held("xapp-1")).unwrap_err();
        assert!(!crate::kinds::repeats(&e) && format!("{e:#}").contains("no socket recipe"), "{e:#}");
    }

    /// On an install whose holders are a pool, a subscription of one
    /// account that the service pushes rides the push, even when the
    /// connection could dial out: nothing has to stay up for it. An
    /// app-wide one still dials out.
    #[test]
    fn an_install_whose_holders_are_a_pool_takes_the_push() {
        let both = slack_topic();
        let with_token = BTreeMap::from([("appToken".to_string(), "xapp-1".to_string())]);
        assert_eq!(decide_transport(&both, EventScope::Account, &with_token, Holders::Pool), Transport::Webhook);
        assert_eq!(decide_transport(&both, EventScope::App, &with_token, Holders::Pool), Transport::Socket);
    }

    /// A pushed subscription wakes (to subscribe, then to renew) and is
    /// never held; a dialed one, or one whose transport was never settled,
    /// is held.
    #[test]
    fn the_settled_transport_decides_where_a_subscription_runs() {
        let spec: SignalSpec = serde_json::from_value(serde_json::json!({
            "kind": "provider_events", "config": { "topic": "messages" }
        }))
        .unwrap();
        let handler = ProviderEventsHandler;
        let webhook = Settled {
            transport: Some(SettledTransport::Webhook),
            renew_margin_secs: Some(60),
            renew_at_ms: Some(5_000),
            subscribed: true,
        }
        .into_state(serde_json::json!({ "other": 1 }))
        .unwrap();
        assert_eq!(webhook["other"], 1, "the rest of the state stays");
        assert_eq!(handler.between_fires(&spec, &webhook).unwrap(), BetweenFires::Wakes);
        assert_eq!(handler.next_wake(&spec, &webhook, WakeFrom::Armed, 1_000).unwrap(), Some(1_000), "subscribe as it comes up");
        assert_eq!(handler.next_wake(&spec, &webhook, WakeFrom::Woken { aimed_at_ms: 1_000 }, 1_200).unwrap(), Some(5_000));
        let socket = Settled { transport: Some(SettledTransport::Socket), ..Settled::default() }.into_state(Value::Null).unwrap();
        assert_eq!(handler.between_fires(&spec, &socket).unwrap(), BetweenFires::Holds);
        assert_eq!(handler.next_wake(&spec, &socket, WakeFrom::Armed, 1_000).unwrap(), None);
        assert_eq!(handler.between_fires(&spec, &serde_json::json!({})).unwrap(), BetweenFires::Holds, "unsettled: decided on the way up");
        assert!(handler.between_fires(&spec, &serde_json::json!({ "transport": "carrier_pigeon" })).is_err(), "a state it did not write is an error");
    }

    /// Two armings within one second set one wake: the first subscribe is
    /// aimed at the next whole second.
    #[test]
    fn arming_a_subscription_aims_at_the_next_whole_second() {
        let spec: SignalSpec = serde_json::from_value(serde_json::json!({
            "kind": "provider_events", "config": { "topic": "messages" }
        }))
        .unwrap();
        let webhook = Settled { transport: Some(SettledTransport::Webhook), ..Settled::default() }.into_state(Value::Null).unwrap();
        let armed = |now_ms| ProviderEventsHandler.next_wake(&spec, &webhook, WakeFrom::Armed, now_ms).unwrap();
        assert_eq!((armed(1_001), armed(1_999), armed(2_000)), (Some(2_000), Some(2_000), Some(2_000)));
        assert_eq!(next_whole_second(-1), 0);
    }

    /// A subscription renews its margin before the expiry, and never
    /// sooner than the floor after now, saying when the floor decided it.
    #[test]
    fn a_subscription_renews_its_margin_before_expiry_on_a_floor() {
        let now_ms = 1_000_000;
        assert_eq!(renewal(10_000, 600, now_ms), Renewal { at_ms: 9_700_000, floored: false }, "in the middle of the margin");
        assert_eq!(renewal(10_000, 0, now_ms), Renewal { at_ms: 10_000_000, floored: false });
        assert_eq!(renewal(1_030, 0, now_ms), Renewal { at_ms: now_ms + RENEW_FLOOR_MS, floored: true }, "too close");
        assert_eq!(renewal(500, 0, now_ms), Renewal { at_ms: now_ms + RENEW_FLOOR_MS, floored: true }, "already past");
    }

    /// The display tells a subscription being made from one made that
    /// never expires, and from one that renews.
    #[test]
    fn a_dial_in_subscription_says_whether_it_is_subscribed() {
        let mut settled = Settled { transport: Some(SettledTransport::Webhook), ..Settled::default() };
        assert_eq!(webhook_state(&settled), "subscribing (webhook)");
        settled.subscribed = true;
        assert!(webhook_state(&settled).ends_with("does not expire"), "{}", webhook_state(&settled));
        settled.renew_at_ms = Some(0);
        assert!(webhook_state(&settled).ends_with("renews at 1970-01-01 00:00 UTC"), "{}", webhook_state(&settled));
    }

    /// A spec names its topic and its connection; one missing either is
    /// refused naming what is wrong.
    #[test]
    fn a_spec_names_its_topic_and_its_connection() {
        let whole: SignalSpec = serde_json::from_value(serde_json::json!({
            "kind": "provider_events", "config": { "topic": "messages" },
            "access": { "id": "a-1", "service": "slack" }
        }))
        .unwrap();
        let (cfg, access) = parse_spec(&whole).unwrap();
        assert_eq!((cfg.topic.as_str(), cfg.scope, access.id.as_str()), ("messages", EventScope::Account, "a-1"));
        let without_access: SignalSpec = serde_json::from_value(serde_json::json!({
            "kind": "provider_events", "config": { "topic": "messages" }
        }))
        .unwrap();
        let e = parse_spec(&without_access).unwrap_err().to_string();
        assert!(e.contains("no connection"), "{e}");
        let malformed: SignalSpec = serde_json::from_value(serde_json::json!({
            "kind": "provider_events", "config": { "topic": 5 }
        }))
        .unwrap();
        let e = parse_spec(&malformed).unwrap_err().to_string();
        assert!(e.contains("malformed provider_events spec"), "{e}");
    }
}
