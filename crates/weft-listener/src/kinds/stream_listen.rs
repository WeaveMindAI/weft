//! Raw-pipe handler: parses the kind's config and drives the shared
//! [`crate::stream_engine`]. The optional connection
//! (`SignalSpec.access`) supplies the values the address and frames
//! interpolate, as the process keeps them (`crate::reach`), so
//! credentials ride the dialogue without ever sitting in the spec. The SERVICE
//! protocol (what the frames mean) stays the author's concern.
//!
//! A stream that numbers its items (`StreamListen::place`) keeps its
//! place on the signal's row (its `kind_state`, [`Kept`]): the numbering
//! and the number of the last item handed on. Each item fires once,
//! named by the two, and the row is written once per batch of new
//! items, after their fires. The row is read at every connect, so a
//! task starting again, or one whose last write got no answer, asks from
//! what the row says: an item fired and not yet written down is offered
//! again under the same name. A registration again carries the place
//! over when it reads the same stream ([`KindHandler::source`]).

use std::collections::BTreeMap;

use anyhow::Result;
use async_trait::async_trait;
use base64::Engine as _;
use futures_util::FutureExt;
use serde_json::Value;
use tokio::task::JoinHandle;
use weft_core::access::spec::Template;
use weft_core::outside::services::{for_owner, Outside};
use weft_core::primitive::{SignalAuth, SignalRouting, SignalSpec, SignalSurface};
use weft_core::signal::stream_listen::{PLACE_AFTER, PLACE_FROM};
use weft_core::signal::{Signal, SocketFrame, StreamListen};

use crate::event_context::{FireContext, FireOutcome};
use crate::registry::RegisteredSignal;
use crate::socket_engine::PrepareError;
use crate::stream_engine::{self, PlaceEnd, PlanPlace, PlanReply, PlanStep, StreamPlan};

use weft_core::signal::socket_listen::interpolate_frame;
use super::{BetweenFires, KindHandler, LiveCtx, SpawnCtx};
use weft_core::live::{LiveFeed, LiveItem};

pub struct StreamListenHandler;

#[async_trait]
impl KindHandler for StreamListenHandler {
    fn tag(&self) -> &'static str {
        StreamListen::TAG
    }

    fn between_fires(&self, _spec: &SignalSpec, _kind_state: &Value) -> Result<BetweenFires> {
        Ok(BetweenFires::Holds)
    }

    fn compute_routing(&self, _spec: &SignalSpec) -> Result<SignalRouting> {
        Ok(SignalRouting {
            surface: SignalSurface::Internal,
            auth: SignalAuth::None,
            auth_config: Value::Null,
        })
    }

    /// The stream a place is kept in: where it dials, as whom, and how
    /// it reads and asks for its numbered items. A stream without a place
    /// has none to keep.
    fn source(&self, spec: &SignalSpec) -> Result<Option<Value>> {
        let cfg: StreamListen = serde_json::from_value(spec.config.clone())
            .map_err(|e| anyhow::anyhow!("malformed stream_listen spec: {e}"))?;
        Ok(cfg.place.as_ref().map(|place| {
            serde_json::json!({
                "address": cfg.address,
                "tls": cfg.tls,
                "script": cfg.script,
                "place": place,
                "connection": spec.access.as_ref().map(|access| &access.id),
            })
        }))
    }

    /// The place, as it was. One that cannot be read is not carried:
    /// registered again, the stream starts from where it stands then.
    fn carry(&self, _spec: &SignalSpec, prior: &Value) -> Result<Value> {
        Ok(carried(prior))
    }

    async fn spawn_task(
        &self,
        spec: &SignalSpec,
        stored: super::RowState,
        ctx: SpawnCtx,
    ) -> Result<Option<JoinHandle<()>>> {
        let cfg: StreamListen = serde_json::from_value(spec.config.clone())
            .map_err(|e| anyhow::anyhow!("malformed stream_listen spec: {e}"))?;
        let keeper = cfg
            .place
            .is_some()
            .then(|| Box::new(Keeper { fire: ctx.fire.clone(), seq: stored.seq, kept: None }) as Box<dyn stream_engine::Place>);
        let spec = spec.clone();
        let fire = ctx.fire.clone();
        let prepare_ctx = ctx.clone();
        // Whether the credentials of the plan last prepared can differ
        // from the ones a new preparation brings: they were the ones kept
        // from an earlier connect, so fetching again may bring others.
        let kept_ones = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (prepared, refused_ctx) = (kept_ones.clone(), ctx.clone());
        let on_refused = Box::new(move |why: String| {
            let (ctx, kept_ones) = (refused_ctx.clone(), kept_ones.clone());
            async move {
                // What a held kind does with refused credentials, the
                // same for every one (`sse_subscribe`): the ones kept are
                // fetched again, and fresh ones refused stop the trigger,
                // since the same would be sent for ever.
                if kept_ones.load(std::sync::atomic::Ordering::SeqCst) {
                    crate::listener_access::refused(&ctx);
                    return std::ops::ControlFlow::Continue(());
                }
                ctx.fire.give_up(&why).await;
                std::ops::ControlFlow::Break(())
            }
            .boxed()
        });
        let prepare = Box::new(move || {
            let cfg = cfg.clone();
            let spec = spec.clone();
            let ctx = prepare_ctx.clone();
            let prepared = prepared.clone();
            async move {
                let plan = prepare_cycle(&cfg, &spec, &ctx, &prepared).await;
                if let Err(PrepareError::Fatal(e)) = &plan {
                    ctx.fire.give_up(&format!("{e:#}")).await;
                }
                plan
            }
            .boxed()
        });
        let on_event = Box::new(move |payload: Value| {
            let fire = fire.clone();
            async move {
                // A stream event has no replay cursor; the delivery
                // outcome is already logged by the fire path.
                let _ = fire.fire(payload, "stream_listen").await;
            }
            .boxed()
        });
        Ok(Some(stream_engine::spawn(prepare, on_event, keeper, on_refused, "stream_listen", super::serving_sink(&ctx), ctx.room.clone())))
    }

    /// Nothing calls in, so there is no address to show: the display
    /// is what this signal is listening to and whether the loop
    /// holding it is healthy right now.
    fn live(&self, ctx: &LiveCtx<'_>) -> LiveFeed {
        let sig = ctx.sig;
        let cfg = match super::config_for_display::<StreamListen>(sig, "Listening to") {
            Ok(cfg) => cfg,
            Err(feed) => return feed,
        };
        // The address is masked (it can carry `user:pass@`); whether the
        // pipe is encrypted is not a credential, and it is what somebody
        // checks at a glance, so it gets its own plain line.
        let mut items: Vec<LiveItem> =
            super::configured_url_item("Listening to", &cfg.address).into_iter().collect();
        items.push(LiveItem::text("TLS", if cfg.tls { "on" } else { "off" }));
        items.extend(super::serving_item(sig));
        LiveFeed::new(items)
    }

    fn render(&self, _token: &str, _sig: &RegisteredSignal) -> Result<Option<Value>> {
        Ok(None)
    }
}

/// Build one connect cycle's plan: resolve the connection (when one
/// is set), interpolate the address and every frame, compile every
/// pattern. Pattern compilation failing here is fatal (validation
/// already vouched for them; a spec reaching here broken would spin).
async fn prepare_cycle(
    cfg: &StreamListen,
    spec: &SignalSpec,
    ctx: &SpawnCtx,
    kept_ones: &std::sync::atomic::AtomicBool,
) -> Result<StreamPlan, PrepareError> {
    kept_ones.store(false, std::sync::atomic::Ordering::SeqCst);
    let (values, outside): (BTreeMap<String, String>, Outside) = match &spec.access {
        None => (BTreeMap::new(), for_owner().clone()),
        Some(access) => {
            let resolved = crate::listener_access::resolve(access, ctx)
                .await
                .map_err(PrepareError::of_resolve)?;
            kept_ones.store(!resolved.fresh, std::sync::atomic::Ordering::SeqCst);
            let outside = crate::listener_access::outside_of(
                &resolved.source,
                &spec.written_hosts,
                Template::new(cfg.address.as_str()).written_host(),
            );
            let mut v = resolved.source.values;
            v.extend(resolved.source.recipe_values);
            (v, outside)
        }
    };

    let address = interpolate_frame(&cfg.address, &values)
        .map_err(|e| PrepareError::Fatal(anyhow::anyhow!(e)))?;
    let script = cfg
        .script
        .iter()
        .map(|step| {
            Ok(PlanStep {
                send: frame_bytes(&step.send, &values)?,
                until: compiled(&step.until)?,
            })
        })
        .collect::<Result<Vec<_>, PrepareError>>()?;
    let replies = cfg
        .replies
        .iter()
        .map(|reply| {
            Ok(PlanReply {
                when: compiled(&reply.when)?,
                frame: frame_bytes(&reply.frame, &values)?,
            })
        })
        .collect::<Result<Vec<_>, PrepareError>>()?;
    let heartbeat = cfg
        .heartbeat
        .as_ref()
        .map(|f| frame_bytes(f, &values))
        .transpose()?;

    let place = cfg
        .place
        .as_ref()
        .map(|place| {
            let (steps, values) = (place.ask.clone(), values.clone());
            Ok(PlanPlace {
                numbering: compiled(&place.numbering)?,
                next: compiled(&place.next)?,
                item: compiled(&place.item)?,
                ask_until: place.ask.iter().map(|step| compiled(&step.until)).collect::<Result<_, _>>()?,
                ask_fails: place.ask_fails.as_deref().map(compiled).transpose()?,
                ask: Box::new(move |after| {
                    let mut values = values.clone();
                    values.insert(PLACE_AFTER.to_string(), after.to_string());
                    values.insert(PLACE_FROM.to_string(), after.saturating_add(1).to_string());
                    steps
                        .iter()
                        .map(|step| frame_bytes(&step.send, &values).map_err(|e| match e {
                            PrepareError::Fatal(e) | PrepareError::Transient(e) => format!("{e:#}"),
                        }))
                        .collect()
                }),
            })
        })
        .transpose()?;
    // An ask naming a value nobody resolves fails here, where it stops
    // the trigger with why, and never mid-stream.
    if let Some(place) = &place {
        (place.ask)(0).map_err(|e| PrepareError::Fatal(anyhow::anyhow!(e)))?;
    }

    Ok(StreamPlan {
        address,
        outside,
        tls: cfg.tls,
        framing: cfg.framing.clone(),
        script,
        script_fails: cfg.script_fails.as_deref().map(compiled).transpose()?,
        credential_refused: cfg.credential_refused.as_deref().map(compiled).transpose()?,
        replies,
        heartbeat,
        heartbeat_secs: cfg.heartbeat_secs,
        fire: compiled(&cfg.fire)?,
        place,
    })
}

/// A numbered stream's place, as the signal's row keeps it
/// (`kind_state`): the numbering its numbers belong to, and the number
/// of the last item handed on. An empty state is a stream never
/// connected to: its first connection starts from where the stream
/// stands.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Kept {
    numbering: String,
    last: u64,
}

impl Kept {
    fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("a kept place serializes")
    }
}

/// What a trigger says it may have missed when its service numbers its
/// items afresh: the place it kept (`kept`, under the old numbering) no
/// longer says which items it handed on.
fn numbered_afresh(kept: &Kept, now: &str) -> String {
    format!(
        "the service numbers its items afresh (its numbering was '{}' and is now '{now}'), so the place this trigger kept \
         means nothing any more and what arrived since cannot be told from what was already handed on: it goes on from \
         what arrives from now, and what arrived since item {} of the old numbering was not handed on",
        kept.numbering, kept.last
    )
}

/// What a numbered stream's row keeps (`kind_state`).
#[derive(Debug, Clone, PartialEq)]
enum Stored {
    /// Never connected.
    Never,
    Place(Kept),
}

impl Stored {
    fn read(state: &Value) -> Result<Self> {
        let malformed = |e| anyhow::anyhow!("malformed stream_listen state on the signal's row: {e}");
        if state.is_null() || state.as_object().is_some_and(|keys| keys.is_empty()) {
            return Ok(Stored::Never);
        }
        serde_json::from_value(state.clone()).map(Stored::Place).map_err(malformed)
    }
}

/// What a registration again starts from (`KindHandler::carry`).
fn carried(prior: &Value) -> Value {
    let fresh = || Value::Object(serde_json::Map::new());
    let kept = Stored::read(prior).map(|stored| match stored {
        Stored::Place(kept) => kept.to_value(),
        Stored::Never => fresh(),
    });
    super::carried_or_fresh("stream_listen", kept, fresh())
}

/// What a stream whose kept place cannot be read says it may have missed.
fn unreadable(e: &anyhow::Error) -> String {
    super::lost_place("its stream", e)
}

fn item_name(numbering: &str, number: u64) -> String {
    format!("item:{numbering}:{number}")
}

/// What a numbered item's fire carries.
fn item_payload(numbering: &str, number: u64) -> Value {
    serde_json::json!({ "numbering": numbering, "number": number })
}

/// Keeps a numbered stream's place on the signal's row and fires its
/// items (`crate::stream_engine::Place`).
struct Keeper {
    fire: FireContext,
    /// The version of the row this task writes the next one from.
    seq: i64,
    kept: Option<Kept>,
}

impl Keeper {
    /// Write the place `state` one version on. A row that moved under
    /// the write is another's now; a write that got no answer is read
    /// back at the next connect.
    async fn write(&mut self, state: Value) -> Result<(), PlaceEnd> {
        match self.fire.claim_kind_state(state, self.seq).await {
            Ok(true) => {
                self.seq += 1;
                Ok(())
            }
            Ok(false) => Err(PlaceEnd::Stop("this stream was taken over (another holder took it, it was registered again, or it is gone)".into())),
            Err(e) => Err(PlaceEnd::Reconnect(format!("could not write the stream's place to the signal's row: {e:#}"))),
        }
    }

    /// Start from where the stream stands now (`next` is the number its
    /// next item gets, under `numbering`): nothing older is handed on.
    /// `missed` is what to say when a place was kept before and means
    /// nothing any more. It is said before the place is written, so a
    /// stop between the two says it again at the next connect, where the
    /// old place still stands, and never goes on without a word.
    async fn start_from_now(&mut self, numbering: &str, next: u64, missed: Option<String>) -> Result<u64, PlaceEnd> {
        if let Some(why) = &missed {
            self.fire.may_have_missed(why).await;
        }
        let kept = Kept { numbering: numbering.to_string(), last: next.saturating_sub(1) };
        self.write(kept.to_value()).await?;
        let last = kept.last;
        self.kept = Some(kept);
        Ok(last)
    }
}

impl stream_engine::Place for Keeper {
    fn connected<'a>(&'a mut self, numbering: &'a str, next: u64) -> futures_util::future::BoxFuture<'a, Result<u64, PlaceEnd>> {
        async move {
            let row = match self.fire.kind_state_now().await {
                Ok(Some(row)) => row,
                Ok(None) => return Err(PlaceEnd::Stop("the signal is gone".into())),
                Err(e) => return Err(PlaceEnd::Reconnect(format!("could not read the stream's place off the signal's row: {e:#}"))),
            };
            self.seq = row.seq;
            self.kept = None;
            // A place that means nothing any more never stops the
            // trigger: it goes on from where the stream stands now, and
            // says what it may have missed.
            match Stored::read(&row.state) {
                Ok(Stored::Place(kept)) if kept.numbering == numbering => {
                    let last = kept.last;
                    self.kept = Some(kept);
                    Ok(last)
                }
                // Numbered afresh. A service that does so at every
                // connection says it at every connection.
                Ok(Stored::Place(kept)) => self.start_from_now(numbering, next, Some(numbered_afresh(&kept, numbering))).await,
                // Never connected.
                Ok(Stored::Never) => self.start_from_now(numbering, next, None).await,
                Err(e) => self.start_from_now(numbering, next, Some(unreadable(&e))).await,
            }
        }
        .boxed()
    }

    fn found<'a>(&'a mut self, numbers: Vec<u64>) -> futures_util::future::BoxFuture<'a, Result<stream_engine::Found, PlaceEnd>> {
        async move {
            let Some(mut kept) = self.kept.clone() else {
                return Err(PlaceEnd::Reconnect("items were found before the stream said where it stands".into()));
            };
            let before = kept.last;
            let mut ended = None;
            let mut room = true;
            for number in numbers {
                let name = item_name(&kept.numbering, number);
                match self.fire.fire_as(item_payload(&kept.numbering, number), "stream_listen", &name).await {
                    FireOutcome::Fired | FireOutcome::Filtered => kept.last = number,
                    // Not taken: the place stays before it, on this
                    // connection, and it is asked for again.
                    FireOutcome::NoRoom => {
                        tracing::warn!(
                            target: "weft_listener::stream_listen", token = %self.fire.token(), number,
                            "an item found no room in its trigger's queue; the stream's place stays before it and it is asked for again"
                        );
                        room = false;
                        break;
                    }
                    // Not handed over: asked for again after a reconnect,
                    // from the last one that was.
                    FireOutcome::EnqueueFailed => {
                        ended = Some(PlaceEnd::Reconnect(format!("item {number} could not be handed over; asking for it again")));
                        break;
                    }
                    FireOutcome::NotHeld | FireOutcome::UnknownSignal => {
                        ended = Some(PlaceEnd::Stop("this stream is held elsewhere, or its signal is gone".into()));
                        break;
                    }
                }
            }
            // Written after this lot's fires, and before a reconnect: a
            // stop in between offers them again, under the same names.
            // Never once the stream is another's.
            if kept.last != before && !matches!(ended, Some(PlaceEnd::Stop(_))) {
                self.write(kept.to_value()).await?;
                self.kept = Some(kept.clone());
            }
            match ended {
                Some(end) => Err(end),
                None => Ok(stream_engine::Found { after: kept.last, room }),
            }
        }
        .boxed()
    }
}

fn compiled(pattern: &str) -> Result<regex::bytes::Regex, PrepareError> {
    regex::bytes::Regex::new(pattern)
        .map_err(|e| PrepareError::Fatal(anyhow::anyhow!("pattern does not compile: {e}")))
}

/// A spec frame as raw bytes: text interpolates the resolved values
/// (a login line carries a fresh credential every cycle), binary
/// carries base64 verbatim.
fn frame_bytes(
    frame: &SocketFrame,
    values: &BTreeMap<String, String>,
) -> Result<Vec<u8>, PrepareError> {
    Ok(match frame {
        SocketFrame::Text { body } => interpolate_frame(body, values)
            .map_err(|e| PrepareError::Fatal(anyhow::anyhow!(e)))?
            .into_bytes(),
        SocketFrame::Binary { base64 } => base64::engine::general_purpose::STANDARD
            .decode(base64)
            .map_err(|e| {
                PrepareError::Fatal(anyhow::anyhow!(
                    "stream_listen binary frame is not valid base64: {e}"
                ))
            })?,
    })
}

inventory::submit!(&StreamListenHandler as &dyn KindHandler);

#[cfg(test)]
mod tests {
    use super::*;

    /// An item's event is named by its numbering and number, so the
    /// same item offered again is the same event, and the same number
    /// under another numbering is not.
    #[test]
    fn an_item_is_named_by_its_numbering_and_number() {
        assert_eq!(item_name("385", 41), item_name("385", 41));
        assert_ne!(item_name("385", 41), item_name("385", 42));
        assert_ne!(item_name("385", 41), item_name("386", 41));
        assert_eq!(item_payload("385", 41), serde_json::json!({ "numbering": "385", "number": 41 }));
    }

    /// The kept place reads back as written, an empty state is a stream
    /// never connected to, and anything else is refused.
    /// A place that cannot be read is not carried: registering again is
    /// the way out, so it must start afresh and never fail on it.
    #[test]
    fn an_unreadable_place_is_not_carried() {
        assert_eq!(carried(&serde_json::json!({ "last": "x" })), serde_json::json!({}));
        assert_eq!(carried(&serde_json::json!({ "numbering": "385", "last": 41 })), serde_json::json!({ "numbering": "385", "last": 41 }));
        assert!(unreadable(&anyhow::anyhow!("no")).contains("it goes on from what arrives from now"));
    }

    #[test]
    fn the_kept_place_reads_back() {
        let kept = Kept { numbering: "385".into(), last: 41 };
        assert_eq!(Stored::read(&kept.to_value()).unwrap(), Stored::Place(kept));
        assert_eq!(Stored::read(&serde_json::json!({})).unwrap(), Stored::Never);
        assert!(Stored::read(&serde_json::json!({ "last": "x" })).is_err());
    }

    #[test]
    fn frames_interpolate_and_addresses_too() {
        let values = BTreeMap::from([
            ("user".to_string(), "q@acme.com".to_string()),
            ("password".to_string(), "s3cret".to_string()),
        ]);
        let Ok(bytes) = frame_bytes(
            &SocketFrame::Text { body: "a1 LOGIN {user} {password}\r\n".into() },
            &values,
        ) else {
            panic!("a fully-resolved frame interpolates")
        };
        assert_eq!(bytes, b"a1 LOGIN q@acme.com s3cret\r\n");

        // A frame naming a value nobody resolved is fatal, never a
        // silent literal-brace login.
        assert!(matches!(
            frame_bytes(&SocketFrame::Text { body: "{missing}".into() }, &BTreeMap::new()),
            Err(PrepareError::Fatal(_))
        ));
    }
}
